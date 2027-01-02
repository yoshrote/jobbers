"""
Files for the ``csv`` app: one fsspec filesystem, confined to the directory ``storage_url`` names.

:class:`FileStore` turns a task's ``path`` (a relative key) into a file under that root, and
refuses any key that could mean something else. :class:`PendingFile` is a file being written:
nothing appears under its final name until :meth:`PendingFile.commit`.

Only some protocols are accepted, because that promise rests on behaviour fsspec does not
define. Elsewhere a rename may fail, or quietly do nothing, when the target exists (SMB,
WebHDFS), and a cached connection may be dead (SFTP).

All but :func:`cleaning_up` is synchronous, as fsspec's file API is: call it through ``asyncio.to_thread``.
"""

from __future__ import annotations

import asyncio
import contextlib
import csv
import io
import logging
import os
import secrets
import threading
from importlib.metadata import version
from typing import TYPE_CHECKING, Any

from packaging.version import Version

try:
    import fsspec
    from fsspec.implementations.local import LocalFileSystem
except ImportError as exc:  # pragma: no cover - exercised only without the extra
    raise ImportError('The csv app needs fsspec: pip install "jobbers[csv]"') from exc

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Callable, Iterable, Iterator

__all__ = ["FileStore", "InvalidPathError", "PendingFile", "check_key", "check_storage_url", "cleaning_up"]

logger = logging.getLogger(__name__)

#: Object stores whose upload becomes visible only when the file is closed, and leaves the
#: existing object alone until then, so a file can be written under its final name.
_UPLOAD_ON_CLOSE = frozenset({"s3", "s3a", "gs", "gcs", "az", "abfs", "abfss"})

#: Where a file is written beside its final name and renamed over it.
_RENAMED = frozenset({"file", "memory"})

#: Before this, adlfs deleted the existing blob as soon as an upload started.
_MIN_ADLFS = "2024.12.0"

#: Never in a key: ``:`` starts a protocol, a Windows drive or an NTFS stream, ``\`` is a
#: separator on Windows only, and fsspec expands the glob characters when it moves a file.
_FORBIDDEN = frozenset(':\\*?[]"<>|')


class InvalidPathError(ValueError):
    """A task's ``path`` is not a plain relative key under ``storage_url``."""


def check_storage_url(url: str) -> str:
    """Return *url* if a :class:`FileStore` can use it, importing its protocol's package; else raise ValueError."""
    protocol, separator, rest = url.partition("://")
    if not separator or "::" in url:
        raise ValueError(f"{url!r} must be one fsspec URL, such as file:///data/csv or s3://bucket/exports")
    if not rest.strip("/") and protocol != "memory":
        raise ValueError(f"{url!r} must name a directory or bucket, not the root of everything")
    if protocol not in _UPLOAD_ON_CLOSE | _RENAMED:
        supported = ", ".join(sorted(_UPLOAD_ON_CLOSE | _RENAMED))
        raise ValueError(f"{protocol}:// is not supported; storage_url must be one of: {supported}")
    try:
        fsspec.get_filesystem_class(protocol)
    except ImportError as exc:
        # fsspec names the package, as in "Install s3fs to access S3".
        raise ValueError(f"{protocol}:// needs a package that is not installed: {exc}") from exc
    if protocol in ("az", "abfs", "abfss") and Version(version("adlfs")) < Version(_MIN_ADLFS):
        raise ValueError(f"{protocol}:// needs adlfs {_MIN_ADLFS} or later, not {version('adlfs')}")
    return url


def check_key(key: str) -> str:
    """Return *key* if it is a plain relative path; raise :class:`InvalidPathError` if not."""
    if not isinstance(key, str) or not key:
        raise InvalidPathError("path must be a non-empty string")
    if bad := sorted({c for c in key if c in _FORBIDDEN or not c.isprintable()}):
        raise InvalidPathError(f"path {key!r} must be relative to storage_url; it may not contain {bad}")
    for segment in key.split("/"):
        # Empty: an absolute path, '//' or a trailing '/'. The rest covers '.' and '..', and
        # names Windows would trim into something else ('.. ', 'a.').
        if not segment or segment != segment.strip() or segment.endswith("."):
            raise InvalidPathError(f"path {key!r} must be a relative path with no empty, '.' or '..' segment")
    return key


class FileStore:
    """The files under one ``storage_url``, addressed by relative key."""

    def __init__(self, storage_url: str, storage_options: dict[str, Any] | None = None) -> None:
        self._url = check_storage_url(storage_url).rstrip("/")
        self._protocol = storage_url.partition("://")[0]
        self._fs, root = fsspec.core.url_to_fs(storage_url, **(storage_options or {}))
        self._root: str = root.rstrip("/")

    def resolve(self, key: str) -> str:
        """Return the filesystem path for *key*, which is always inside the root."""
        path: str = self._fs._strip_protocol(f"{self._root}/{check_key(key)}")
        if not path.startswith(f"{self._root}/"):
            raise InvalidPathError(f"path {key!r} is outside storage_url")
        if isinstance(self._fs, LocalFileSystem):
            root, real = os.path.realpath(self._root), os.path.realpath(path)
            if os.path.commonpath([root, real]) != root:
                raise InvalidPathError(f"path {key!r} follows a link out of storage_url")
        return path

    def url(self, key: str) -> str:
        """Return the full URL of *key*, which fsspec opens with the same ``storage_options``."""
        self.resolve(key)
        return f"{self._url}/{key}"

    def open_read(self, key: str) -> Any:
        """Open *key* for reading, as a binary file."""
        return self._fs.open(self.resolve(key), "rb")

    def open_write(self, key: str, *, tag: str) -> PendingFile:
        """
        Return a file to write *key* through; nothing is created until its first ``write``.

        *tag* (the task id) names the temporary file, where one is used.
        """
        path = self.resolve(key)
        if self._protocol in _UPLOAD_ON_CLOSE:
            return PendingFile(self._fs, path, temp=None)
        # The random part keeps two attempts of one task apart: one the Cleaner gave up on
        # may still be writing when the next starts.
        return PendingFile(self._fs, path, temp=f"{path}.tmp-{tag}-{secrets.token_hex(4)}")


class PendingFile:
    """
    A file that appears under its final name only when committed.

    With *temp* it is written there and renamed into place. Without, it is an object-store
    upload under its final name, which the store publishes when it is closed.

    Every method takes one lock, because cancelling a task does not stop the thread its
    last ``write`` is running in: ``abort`` waits for it, and a later ``write`` is refused.
    """

    def __init__(self, fs: Any, path: str, *, temp: str | None) -> None:
        self._fs = fs
        self._path = path
        self._temp = temp
        self._file: Any = None
        self._done = False
        self._failed = False
        self._lock = threading.Lock()

    @contextlib.contextmanager
    def _step(self) -> Iterator[None]:
        """
        Hold the lock for one step; once one has failed, refuse any other.

        What a failed write left is unknown, and fsspec calls a file closed even if its last
        upload failed, so going on would publish part of a file, or nothing, as if it were whole.
        """
        with self._lock:
            if self._done:
                raise ValueError("the file is already committed or aborted")
            if self._failed:
                raise ValueError("an earlier write or commit of the file failed")
            self._failed = True
            yield
            self._failed = False

    def write(self, data: bytes) -> None:
        """Append *data*, creating the file on the first call."""
        with self._step():
            self._write(data)

    def write_rows(self, rows: Iterable[Iterable[str]]) -> None:
        """Append *rows* of cells as UTF-8 CSV."""
        with self._step():
            buffer = io.StringIO(newline="")
            csv.writer(buffer).writerows(rows)
            self._write(buffer.getvalue().encode("utf-8"))

    def _write(self, data: bytes) -> None:
        if self._file is None:
            if self._temp is not None:
                self._fs.makedirs(self._fs._parent(self._temp), exist_ok=True)
            self._file = self._fs.open(self._temp or self._path, "wb")
        self._file.write(data)

    def commit(self) -> None:
        """Publish the file under its final name, replacing any file already there."""
        with self._step():
            if self._file is None:
                raise ValueError("nothing to commit")
            self._file.close()
            if self._temp is not None:
                if isinstance(self._fs, LocalFileSystem):
                    # Not fs.mv: where the target exists, Windows makes that a copy.
                    os.replace(self._temp, self._path)
                else:
                    self._fs.mv(self._temp, self._path)
            self._done = True

    def abort(self) -> None:
        """Discard what was written, leaving any existing file as it was; does nothing after a commit."""
        with self._lock:
            if self._done:
                return
            self._done = True
            if self._file is None:
                return
            if self._temp is not None:
                with contextlib.suppress(Exception):
                    self._file.close()
                self._fs.rm_file(self._temp)
            else:
                # Closing an upload publishes it, and fsspec closes one that is garbage
                # collected, so mark it closed without closing it, then drop its parts
                # (also those of an upload whose close failed in commit).
                self._file.closed = True
                self._file.discard()


@contextlib.asynccontextmanager
async def cleaning_up(path: str, *steps: Callable[[], None]) -> AsyncGenerator[None, None]:
    """Run each of *steps* after the body; one that fails must not replace the error that got us there."""
    try:
        yield
    finally:
        for step in steps:
            try:
                await asyncio.to_thread(step)
            except Exception:
                logger.warning("Could not clean up after %s", path, exc_info=True)
