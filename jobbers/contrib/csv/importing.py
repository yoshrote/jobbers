"""
How ``csv.import`` reads a file and writes its rows.

:class:`ImportRun` carries out an :class:`ImportRequest`. :class:`Source` reads the file,
:class:`RowParser` turns cells into column values, :class:`RowWriter` writes them, and
:class:`Rejects` keeps the rows either of those could not use.
"""

from __future__ import annotations

import asyncio
import csv
import io
import logging
import threading
from contextlib import aclosing, asynccontextmanager
from dataclasses import dataclass
from itertools import islice
from typing import TYPE_CHECKING, Any, Literal

from pydantic import ValidationError
from sqlalchemy import String, delete, insert
from sqlalchemy.dialects import postgresql, sqlite
from sqlalchemy.exc import DBAPIError

from jobbers.contrib.csv.codecs import codec_for
from jobbers.contrib.csv.errors import InterruptedImportError, is_row_fault, reason
from jobbers.contrib.csv.files import check_key
from jobbers.contrib.csv.mapping import mapping_for
from jobbers.contrib.csv.references import in_order
from jobbers.contrib.csv.tables import (
    check_keys,
    check_no_side_effects,
    check_upsertable,
    column_named,
    deferrable_constraints,
    reflect,
)

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, AsyncIterator, Callable, Mapping, Sequence

    from pydantic import BaseModel
    from sqlalchemy import Column, Table
    from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

    from jobbers.contrib.csv.codecs import Codec
    from jobbers.contrib.csv.files import FileStore, PendingFile
    from jobbers.contrib.csv.tables import Deferrable

__all__ = ["REASON_COLUMN", "ImportRequest", "ImportRun", "Mode", "RowWriter", "Source", "open_import"]

logger = logging.getLogger(__name__)

Mode = Literal["insert", "upsert", "replace"]

#: The column a rejects file has after the imported file's own.
REASON_COLUMN = "reject_reason"


@dataclass(frozen=True)
class RawRow:
    """One row as it is in the file; *line* is the line it ends on."""

    line: int
    cells: list[str]


@dataclass(frozen=True)
class ParsedRow:
    """A row ready to write."""

    raw: RawRow
    values: dict[str, Any]


@dataclass(frozen=True)
class Rejected:
    """A row that was not imported, and why."""

    raw: RawRow
    reason: str

    def cells(self, width: int) -> list[str]:
        """Return the row for a rejects file whose own columns number *width*."""
        kept = (self.raw.cells + [""] * width)[:width]
        return [*kept, f"line {self.raw.line}: {self.reason}"]


@dataclass(frozen=True)
class ImportRequest:
    """What ``csv.import`` was asked to do."""

    table: str
    path: str
    mode: Mode
    key_columns: Sequence[str]
    column_map: Mapping[str, str | None] | None
    atomic: bool
    null_value: str

    def __post_init__(self) -> None:
        if self.mode not in ("insert", "upsert", "replace"):
            raise ValueError(f"mode must be insert, upsert or replace, not {self.mode!r}")
        if (self.mode == "upsert") != bool(self.key_columns):
            raise ValueError("key_columns is required for mode 'upsert', and only used there")
        check_key(self.path)

    @property
    def rejects_path(self) -> str:
        return f"{self.path}.rejects.csv"

    @property
    def one_transaction(self) -> bool:
        return self.atomic or self.mode == "replace"  # a failed replace must not leave the table emptied


class Source:
    """
    A CSV file being read, a batch at a time; synchronous, so call it through ``asyncio.to_thread``.

    One lock covers reading and closing: cancelling a task does not stop the thread its last
    read is running in, so ``close`` waits for it.
    """

    def __init__(self, store: FileStore, path: str) -> None:
        self._lock = threading.Lock()
        # utf-8-sig: Excel starts a UTF-8 file with a byte order mark.
        self._file = io.TextIOWrapper(store.open_read(path), encoding="utf-8-sig", newline="")
        try:
            self._reader = csv.reader(self._file, strict=True)
            self.header = next(self._reader, [])
            if not self.header:
                raise ValueError(f"{path!r} has no header row")
        except BaseException:
            self._file.close()
            raise

    def read(self, count: int) -> list[RawRow]:
        """Return up to *count* more rows, skipping blank lines; empty at the end of the file."""
        with self._lock:
            filled = (row for row in self._reader if row)
            return [RawRow(self._reader.line_num, row) for row in islice(filled, count)]

    def close(self) -> None:
        with self._lock:
            self._file.close()


class RowParser:
    """Turns a file's rows into values for the columns its header names."""

    def __init__(
        self,
        table: Table,
        header: Sequence[str],
        request: ImportRequest,
        *,
        dialect: str,
        model: type[BaseModel] | None = None,
    ) -> None:
        self._columns = self._writable(table, header, request.column_map or {})
        self.names = [c.name for _, c in self._columns]
        if not self.names or len(set(self.names)) != len(self.names):
            raise ValueError("the file's header must name at least one column that can be written, each once")
        if absent := [k for k in request.key_columns if k not in self.names]:
            raise ValueError(
                f"the file has no column for key_columns {', '.join(absent)}, or the database generates it"
            )
        if model is not None and (unknown := [n for n in self.names if n not in model.model_fields]):
            raise ValueError(
                f"{model.__qualname__}, the model for this table, has no field {', '.join(unknown)}"
            )
        self._model = model
        self._width = len(header)
        self._keys = frozenset(request.key_columns)
        self._null_value = request.null_value
        self.codecs = {c.name: codec_for(c, dialect) for _, c in self._columns}

    @staticmethod
    def _writable(
        table: Table, header: Sequence[str], column_map: Mapping[str, str | None]
    ) -> list[tuple[int, Column[Any]]]:
        """
        Return the columns to write, each with its position in the row.

        A header mapped to None is ignored. So is a generated column, which an export includes
        and only the database may write.
        """
        if missing := sorted(set(column_map) - set(header)):
            raise ValueError(f"column_map names header(s) the file does not have: {', '.join(missing)}")
        targets = [(i, column_map.get(name, name)) for i, name in enumerate(header)]
        named = [(i, column_named(table, target)) for i, target in targets if target is not None]
        columns = [(i, column) for i, column in named if column.computed is None]
        for _, column in columns:
            if column.identity is not None and column.identity.always:
                raise ValueError(
                    f"the database gives column {column.name!r} its values itself (GENERATED ALWAYS AS "
                    "IDENTITY); map its header to null in column_map, or make it GENERATED BY DEFAULT"
                )
        return columns

    def parse(self, rows: list[RawRow]) -> tuple[list[ParsedRow], list[Rejected]]:
        """Split *rows* into those with a value for every column and those without."""
        good: list[ParsedRow] = []
        bad: list[Rejected] = []
        for raw in rows:
            try:
                good.append(ParsedRow(raw, self._values(raw)))
            except ValueError as exc:
                bad.append(Rejected(raw, str(exc)))
        return good, bad

    def _values(self, raw: RawRow) -> dict[str, Any]:
        if len(raw.cells) != self._width:
            extra = f", extra: {raw.cells[self._width :]}" if len(raw.cells) > self._width else ""
            raise ValueError(f"has {len(raw.cells)} cells, the header has {self._width}{extra}")
        values = {c.name: self._value(c, raw.cells[i]) for i, c in self._columns}
        if self._model is None:
            return values
        try:
            row = self._model.model_validate(values, by_name=True, by_alias=False)
        except ValidationError as exc:
            problems = (": ".join([*map(str, e["loc"]), e["msg"]]) for e in exc.errors())
            raise ValueError("; ".join(problems)) from exc
        except ArithmeticError as exc:  # pydantic lets a validator's through: a date past 9999, say
            raise ValueError(f"{self._model.__qualname__}: {exc}") from exc
        # Only the file's own columns: a default the model filled in must not overwrite a row.
        # Read from the model, not from model_dump, which its aliases and serializers change.
        return {c.name: self._from_model(c, getattr(row, c.name)) for _, c in self._columns}

    def _from_model(self, column: Column[Any], value: Any) -> Any:
        if value is None:
            self._check_nullable(column)
            return None
        return self._named(column.name, self.codecs[column.name].from_model, value)

    @staticmethod
    def _named(name: str, convert: Callable[[Any], Any], value: Any) -> Any:
        """Return ``convert(value)``, naming the column in any ValueError."""
        try:
            return convert(value)
        except ValueError as exc:
            raise ValueError(f"{name}: {exc}") from exc

    def _value(self, column: Column[Any], cell: str) -> Any:
        if cell == self._null_value:
            text = isinstance(column.type, String)
            if text and not cell and not column.nullable and column.name not in self._keys:
                return ""
            if self._model is None:  # else what the model makes of it is checked
                self._check_nullable(column)
            return None
        codec = self.codecs[column.name]
        return self._named(column.name, codec.convert if self._model is None else codec.for_model, cell)

    def _check_nullable(self, column: Column[Any]) -> None:
        if column.name in self._keys:
            # NULLs never conflict, so the row would be added again on every run.
            raise ValueError(f"{column.name}: a key column may not be NULL")
        if not column.nullable:
            raise ValueError(f"{column.name}: may not be NULL")


class RowWriter:
    """Writes parsed rows to a table."""

    def __init__(
        self,
        table: Table,
        codecs: Mapping[str, Codec],
        request: ImportRequest,
        *,
        dialect: str,
        deferrable: Deferrable,
    ) -> None:
        statement: Any = insert(table)
        if request.mode == "upsert":
            statement = self._upsert(table, list(codecs), request.key_columns, dialect)
        self._deferrable = deferrable
        self._key_columns = request.key_columns
        # In one transaction a row may refer to one in a later batch, so the commit checks that.
        self._check_itself = bool(deferrable.to_itself) and not request.one_transaction
        # Parameters by position, since a column's name may not be one SQL can use for them; and
        # not like any column's, which SQLAlchemy would take for a value of that column.
        prefix = "v"
        while any(name.startswith(prefix) for name in table.columns.keys()):
            prefix += "_"
        self._parameters = {name: f"{prefix}{i}" for i, name in enumerate(codecs)}
        self._statement = statement.values(
            {name: codec.parameter(self._parameters[name]) for name, codec in codecs.items()}
        ).inline()  # or SQLAlchemy reads back the key of a row written alone, which may not be readable

    @staticmethod
    def _upsert(table: Table, names: Sequence[str], key_columns: Sequence[str], dialect: str) -> Any:
        statement: Any
        if dialect == "postgresql":
            statement = postgresql.insert(table)
        elif dialect == "sqlite":
            statement = sqlite.insert(table)
        else:
            raise ValueError(f"mode 'upsert' works on PostgreSQL and SQLite, not {dialect}")
        updated = {n: statement.excluded[n] for n in names if n not in key_columns}
        if not updated:
            return statement.on_conflict_do_nothing(index_elements=list(key_columns))
        return statement.on_conflict_do_update(index_elements=list(key_columns), set_=updated)

    async def write(self, conn: AsyncConnection, rows: list[ParsedRow]) -> list[Rejected]:
        """
        Write *rows* inside *conn*'s transaction; return those the database refused.

        They go as one batch. If the database refuses it, they go again one at a time, so a
        duplicate or a broken constraint costs only its own row.
        """
        if not rows or await self._try(conn, rows) is None:
            return []
        if not self._check_itself:
            refused = await self._one_by_one(conn, rows)
        else:
            refused = await self._with_later_rows(conn, rows)
        return [Rejected(row.raw, why) for row, why in refused]

    async def _one_by_one(
        self, conn: AsyncConnection, rows: list[ParsedRow], *, check_itself: bool = True
    ) -> list[tuple[ParsedRow, str]]:
        """Write each of *rows* by itself; return those refused, and why."""
        refused = []
        for row in rows:
            if (why := await self._try(conn, [row], check_itself=check_itself)) is not None:
                refused.append((row, why))
        return refused

    async def _with_later_rows(
        self, conn: AsyncConnection, rows: list[ParsedRow]
    ) -> list[tuple[ParsedRow, str]]:
        """Write *rows* one by one where each may refer to a later one; return those refused, and why."""
        async with conn.begin_nested() as together:
            refused = await self._one_by_one(conn, rows, check_itself=False)
            if await self._try(conn, []) is None:
                return refused
            await together.rollback()
        # Some row refers to none there is, and the database doesn't say which. So write each after
        # the rows it refers to, and rows that refer to each other together.
        refused = []
        for group in in_order([row.values for row in rows], self._deferrable.references, self._key_columns):
            members = [rows[i] for i in group]
            if len(members) == 1 or await self._try(conn, members) is not None:
                refused += await self._one_by_one(conn, members)  # for a reason of each row's own
        return sorted(refused, key=lambda item: item[0].raw.line)

    async def _try(
        self, conn: AsyncConnection, rows: list[ParsedRow], *, check_itself: bool = True
    ) -> str | None:
        """Write *rows* in a savepoint; return why the database refused them, or None."""
        parameters = [{self._parameters[name]: v for name, v in row.values.items()} for row in rows]
        late, now = self._deferrable.to_itself, self._deferrable.others
        if check_itself and self._check_itself:
            late, now = (), (*late, *now)
        try:
            async with conn.begin_nested():
                if parameters:
                    await self._set_constraints(conn, (*late, *now), "DEFERRED")
                    await conn.execute(self._statement, parameters)
                await self._set_constraints(conn, now, "IMMEDIATE")  # not at the commit, which blames no row
        except (DBAPIError, OverflowError) as exc:
            if not is_row_fault(exc):
                raise  # no row is to blame: a lost connection, a deadlock, a full disk, no permission
            return reason(exc)
        return None

    async def _set_constraints(self, conn: AsyncConnection, names: Sequence[str], when: str) -> None:
        if names:
            await conn.exec_driver_sql(f"SET CONSTRAINTS {', '.join(names)} {when}")


class Rejects:
    """The rejects file of one import, and the rows waiting to be written to it."""

    def __init__(self, file: PendingFile, header: Sequence[str]) -> None:
        self._file = file
        self._header = header
        self._waiting: list[Rejected] = []
        self._written = 0
        self._published = False
        self._salvaged: str | None = None

    @property
    def count(self) -> int:
        return self._written + len(self._waiting)

    def note(self, rows: list[Rejected]) -> None:
        """Keep *rows* for the next ``flush``, as none may be written while SQLite is locked."""
        self._waiting += rows

    async def flush(self) -> None:
        """Write the waiting rows; the first start the file."""
        if not self._waiting:
            return
        lines = [r.cells(len(self._header)) for r in self._waiting]
        if not self._written:
            lines.insert(0, [*self._header, REASON_COLUMN])
        self._written += len(self._waiting)
        self._waiting = []
        await asyncio.to_thread(self._file.write_rows, lines)

    async def publish(self) -> None:
        """Make the file visible, if any row was rejected."""
        await self.flush()
        if self._written and not self._published:
            await asyncio.to_thread(self._file.commit)
            self._published = True

    async def salvage(self) -> str:
        """Publish the rows rejected before the import stopped; return what became of them."""
        count = self.count
        if not count:
            return "none had been rejected"
        if self._salvaged is None:
            try:
                await self.publish()
                self._salvaged = f"the {count} rejected so far are in the rejects file"
            except Exception:
                logger.warning("Could not publish the rows rejected by an import", exc_info=True)
                self._salvaged = f"the {count} rejected so far could not be saved"
        return self._salvaged


@asynccontextmanager
async def open_import(
    store: FileStore, request: ImportRequest, *, tag: str
) -> AsyncGenerator[tuple[Source, Rejects], None]:
    """Open *request*'s file and its rejects file; close the one, and discard the other if not published."""
    file = await asyncio.to_thread(store.open_write, request.rejects_path, tag=tag)
    source = await asyncio.to_thread(Source, store, request.path)
    try:
        yield source, Rejects(file, source.header)
    finally:
        for clean_up in (source.close, file.abort):  # after a commit, abort does nothing
            try:
                await asyncio.to_thread(clean_up)
            except Exception:
                logger.warning("Could not clean up after importing %s", request.path, exc_info=True)


class ImportRun:
    """One run of ``csv.import``."""

    def __init__(self, request: ImportRequest, source: Source, rejects: Rejects, batch_size: int) -> None:
        self._request = request
        self._source = source
        self._rejects = rejects
        self._batch_size = batch_size
        self._read = 0
        self._written = 0
        # Set before the first commit, not after: one that fails may still have been applied.
        self._may_have_written = False

    async def run(self, engine: AsyncEngine) -> dict[str, Any]:
        """Import the file; return the task's results."""
        try:
            async with engine.connect() as conn:
                target, parser, writer = await self._prepare(conn)
                async with aclosing(self._batches(parser)) as batches:
                    if self._request.one_transaction:
                        await self._write_at_once(conn, target, writer, batches)
                    else:
                        await self._write_by_batch(conn, writer, batches)
            await self._rejects.publish()
            if self._nothing_usable:
                raise ValueError(f"all {self._read} rows were rejected; the rejects file says why")
        except Exception as exc:
            if self._request.mode == "insert" and self._may_have_written:
                # Whatever it was: the worker retries some errors, such as a timeout, by itself.
                raise InterruptedImportError(await self._interrupted(exc)) from exc
            raise
        finally:
            if self._may_have_written:
                # The batches these came from are in the table, so nothing else will tell.
                await self._rejects.salvage()
        rejected = self._rejects.count
        return {
            "rows_read": self._read,
            "rows_written": self._written,
            "rows_rejected": rejected,
            "rejects_path": self._request.rejects_path if rejected else None,
        }

    async def _prepare(self, conn: AsyncConnection) -> tuple[Table, RowParser, RowWriter]:
        """Make everything the import needs, refusing what cannot work before anything is written."""
        request, dialect = self._request, conn.dialect.name
        target = await conn.run_sync(reflect, request.table)
        mapping = mapping_for(
            request.table, default_schema=conn.dialect.default_schema_name, any_case=dialect == "sqlite"
        )
        parser = RowParser(
            target, self._source.header, request, dialect=dialect, model=mapping.model if mapping else None
        )
        updated: set[str] = set()
        if request.mode == "upsert":
            await conn.run_sync(check_keys, target, request.key_columns)
            check_upsertable(target, parser.names, dialect)
            updated = set(parser.names) - set(request.key_columns)
        await conn.run_sync(check_no_side_effects, target, replace=request.mode == "replace", updated=updated)
        deferrable = await conn.run_sync(deferrable_constraints, target)
        await conn.rollback()
        return (
            target,
            parser,
            RowWriter(target, parser.codecs, request, dialect=dialect, deferrable=deferrable),
        )

    # On SQLite a transaction locks out every other writer, so no storage is read or written
    # inside one: rejected rows wait until it ends.

    async def _write_at_once(
        self, conn: AsyncConnection, target: Table, writer: RowWriter, batches: AsyncIterator[list[ParsedRow]]
    ) -> None:
        if conn.dialect.name == "sqlite":
            batches = _replay([b async for b in batches])
        async with conn.begin() as transaction:
            if self._request.mode == "replace":
                await conn.execute(delete(target))
            async for batch in batches:
                self._written += await self._write(conn, writer, batch)
            if self._nothing_usable:
                await transaction.rollback()
            else:
                self._may_have_written = True

    async def _write_by_batch(
        self, conn: AsyncConnection, writer: RowWriter, batches: AsyncIterator[list[ParsedRow]]
    ) -> None:
        async for batch in batches:
            async with conn.begin():
                written = await self._write(conn, writer, batch)
                self._may_have_written = self._may_have_written or written > 0
            self._written += written
            await self._rejects.flush()

    async def _write(self, conn: AsyncConnection, writer: RowWriter, batch: list[ParsedRow]) -> int:
        refused = await writer.write(conn, batch)
        self._rejects.note(refused)
        return len(batch) - len(refused)

    async def _batches(self, parser: RowParser) -> AsyncGenerator[list[ParsedRow], None]:
        """Yield the file's usable rows a batch at a time."""
        while rows := await asyncio.to_thread(self._source.read, self._batch_size):
            self._read += len(rows)
            good, bad = await asyncio.to_thread(parser.parse, rows)
            self._rejects.note(bad)
            await self._rejects.flush()
            yield good

    @property
    def _nothing_usable(self) -> bool:
        """Whether there were rows and every one was rejected."""
        return 0 < self._read == self._rejects.count

    async def _interrupted(self, exc: Exception) -> str:
        rows = f"{self._written} rows"
        wrote = f"all {rows} or none" if self._request.atomic else f"{rows}, perhaps one batch more,"
        return (
            f"stopped with {wrote} written to {self._request.table!r}, and not retried, because that could "
            f"write them twice. Of the other rows, {await self._rejects.salvage()}. "
            f"{type(exc).__name__}: {exc}"
        )


async def _replay(batches: list[list[ParsedRow]]) -> AsyncGenerator[list[ParsedRow], None]:
    for batch in batches:
        yield batch
