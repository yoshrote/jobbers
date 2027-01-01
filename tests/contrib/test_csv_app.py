"""The ``csv`` reference app's export, on a real database and fsspec filesystems."""

from __future__ import annotations

import asyncio
import contextlib
import csv
import datetime as dt
import gc
import io
import os
import sqlite3
import threading
import time
from decimal import Decimal
from typing import TYPE_CHECKING, Any

import fsspec
import pytest
import pytest_asyncio
from fsspec.implementations.memory import MemoryFileSystem
from fsspec.registry import _registry
from fsspec.spec import AbstractBufferedFile, AbstractFileSystem
from sqlalchemy import Boolean, Column, DateTime, ForeignKey, Integer, MetaData, Numeric, String, Table, text
from sqlalchemy.exc import DBAPIError, OperationalError
from ulid import ULID

from jobbers.apps import AppSettingsError
from jobbers.apps.loader import load_apps
from jobbers.context import _current_task
from jobbers.contrib import csv as csv_app
from jobbers.contrib.csv import CsvSettings, TransientCsvError, app, files
from jobbers.contrib.csv import export as _export
from jobbers.contrib.csv.files import FileStore, InvalidPathError, PendingFile
from jobbers.contrib.csv.tables import is_transient, reflect
from jobbers.models.task import Task
from jobbers.models.task_config import DeadLetterPolicy
from jobbers.models.task_shutdown_policy import TaskShutdownPolicy
from jobbers.models.task_status import TaskStatus
from jobbers.registry import get_task_config, reset_registry
from jobbers.task_processor import TaskProcessor

if TYPE_CHECKING:
    from pathlib import Path

_META = MetaData()
_OWNERS = Table("csv_owners", _META, Column("id", Integer, primary_key=True))
_WIDGETS = Table(
    "csv_widgets",
    _META,
    Column("id", Integer, primary_key=True),
    Column("sku", String(50)),
    Column("price", Numeric(10, 2)),
    Column("active", Boolean),
    Column("created_at", DateTime),
    Column("owner_id", ForeignKey("csv_owners.id")),
)
_CREATED = dt.datetime(2027, 1, 1, 12, 30)
_ROWS = [
    {"id": 1, "sku": "100", "price": Decimal("1.50"), "active": True, "created_at": _CREATED, "owner_id": 7},
    {
        "id": 2,
        "sku": 'say "hi",\nbye',
        "price": None,
        "active": False,
        "created_at": dt.datetime(2027, 1, 2),
        "owner_id": None,
    },
    {"id": 3, "sku": "é", "price": Decimal("200.00"), "active": True, "created_at": _CREATED, "owner_id": 7},
]


@pytest.fixture(autouse=True)
def _clean_registry():
    reset_registry()
    yield
    reset_registry()


@pytest.fixture(autouse=True)
def memory_store():
    """Empty the process-wide store behind ``memory://``; return it as path to file."""
    MemoryFileSystem.store.clear()
    MemoryFileSystem.pseudo_dirs[:] = [""]
    yield MemoryFileSystem.store
    MemoryFileSystem.store.clear()


@pytest_asyncio.fixture
async def database(session_factory):
    """URL of the suite's SQL database, holding three widgets."""
    engine = session_factory.kw["bind"]
    async with engine.begin() as conn:
        await conn.run_sync(_META.drop_all)
        await conn.run_sync(_META.create_all)
        await conn.execute(_OWNERS.insert(), [{"id": 7}])
        await conn.execute(_WIDGETS.insert(), _ROWS)
    yield engine.url.render_as_string(hide_password=False)
    async with engine.begin() as conn:
        await conn.run_sync(_META.drop_all)


def _settings(database_url: str, **kw: Any) -> CsvSettings:
    return CsvSettings(
        **{
            "database_url": database_url,
            "allowed_tables": ["csv_widgets"],
            "storage_url": "memory://exports",
            **kw,
        }
    )


class _Beats:
    """The part of a task state adapter that ``Task.heartbeat`` uses."""

    def __init__(self, error: BaseException | None = None) -> None:
        self.count = 0
        self.error = error

    async def refresh_task_heartbeat(self, task: Task) -> None:
        self.count += 1
        if self.error:
            raise self.error


async def _run(settings: CsvSettings, beats: _Beats | None = None, **params: Any) -> dict[str, Any]:
    task = Task(id=ULID(), name="csv.export", version=1, queue="csv")
    task._adapter = beats or _Beats()
    token = _current_task.set(task)
    try:
        return await _export(**{"table": "csv_widgets", "path": "w.csv", **params}, settings=settings)
    finally:
        _current_task.reset(token)


def _rows(data: bytes) -> list[list[str]]:
    return list(csv.reader(io.StringIO(data.decode("utf-8"), newline="")))


def _exported(store: dict[str, Any], path: str = "/exports/w.csv") -> list[list[str]]:
    assert list(store) == [path]  # and no temporary file beside it
    return _rows(store[path].getvalue())


# ── Exporting ─────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_exports_a_table_with_a_header(database, memory_store) -> None:
    result = await _run(_settings(database), order_by=["id"])
    header = ["id", "sku", "price", "active", "created_at", "owner_id"]
    assert result == {"url": "memory://exports/w.csv", "rows": 3, "columns": header}
    assert _exported(memory_store) == [
        header,
        ["1", "100", "1.50", "true", "2027-01-01T12:30:00", "7"],
        ["2", 'say "hi",\nbye', "", "false", "2027-01-02T00:00:00", ""],
        ["3", "é", "200.00", "true", "2027-01-01T12:30:00", "7"],
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("filters", "ids"),
    [
        ({"active": True}, ["1", "3"]),
        ({"active": True, "id": 3}, ["3"]),
        ({"price": None}, ["2"]),
        ({"price": "1.5"}, ["1"]),
        ({"created_at": "2027-01-02T00:00:00"}, ["2"]),
        ({"sku": 100}, ["1"]),  # a mermaid label's sku=100 arrives as a number
        ({"id": 99}, []),
    ],
    ids=["bool", "two", "null", "decimal", "datetime", "number-for-text", "no-match"],
)
async def test_filters_match_equal_values(database, memory_store, filters, ids) -> None:
    result = await _run(_settings(database), columns=["id"], filters=filters, order_by=["id"])
    assert result["rows"] == len(ids)
    assert _exported(memory_store) == [["id"], *[[i] for i in ids]]


@pytest.mark.asyncio
async def test_writes_in_batches(database, memory_store) -> None:
    await _run(_settings(database, batch_size=2), columns=["sku", "id"], order_by=["id"])
    assert [r[1] for r in _exported(memory_store)] == ["id", "1", "2", "3"]


@pytest.mark.asyncio
@pytest.mark.parametrize("error", [None, RuntimeError("store is down")], ids=["beats", "a-beat-fails"])
async def test_heartbeats_while_waiting_for_one_slow_step(database, memory_store, monkeypatch, error) -> None:
    commit = PendingFile.commit

    def _slow_commit(self: PendingFile) -> None:
        time.sleep(0.3)
        commit(self)

    monkeypatch.setattr(PendingFile, "commit", _slow_commit)
    monkeypatch.setattr(csv_app, "HEARTBEAT_INTERVAL", 0.02)
    beats = _Beats(error)
    await _run(_settings(database), beats)
    assert beats.count >= 2
    assert len(_exported(memory_store)) == 4
    stopped_at = beats.count
    await asyncio.sleep(0.06)
    assert beats.count == stopped_at


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("params", "match"),
    [
        ({"columns": ["id", "nope"]}, "no column 'nope'"),
        ({"columns": []}, "at least one column"),
        ({"columns": ["id", "id"]}, "each once"),
        ({"filters": {"1=1; --": 1}}, "no column '1=1; --'"),
        ({"filters": {"id": "x"}}, "does not fit the column"),
        ({"filters": {"id": [1, 2]}}, "does not fit the column"),
        ({"order_by": ["id DESC"]}, "no column 'id DESC'"),
        ({"path": "../w.csv"}, "relative path"),
    ],
)
async def test_a_bad_request_fails_and_writes_nothing(database, memory_store, params, match) -> None:
    with pytest.raises(ValueError, match=match):
        await _run(_settings(database), **params)
    assert memory_store == {}


@pytest.mark.asyncio
async def test_max_rows_fails_rather_than_truncating(database, memory_store) -> None:
    with pytest.raises(ValueError, match="more than max_rows=2"):
        await _run(_settings(database, max_rows=2, batch_size=1))
    assert memory_store == {}
    assert (await _run(_settings(database, max_rows=3)))["rows"] == 3


# ── Which tables ──────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_a_table_not_allowed_is_refused_before_the_database_is_touched(monkeypatch) -> None:
    def _no_engine(url: str | None) -> None:
        raise AssertionError("opened the database")

    monkeypatch.setattr(csv_app, "build_sql_engine", _no_engine)
    with pytest.raises(ValueError, match="'csv_owners' is not in"):
        await _run(_settings("sqlite+aiosqlite:///unused.db"), table="csv_owners")


@pytest.mark.asyncio
async def test_reflection_does_not_follow_foreign_keys(session_factory, database) -> None:
    async with session_factory.kw["bind"].connect() as conn:
        table = await conn.run_sync(reflect, "csv_widgets")
    assert list(table.metadata.tables) == ["csv_widgets"]


@pytest.mark.asyncio
async def test_an_allowed_table_that_does_not_exist_fails(database) -> None:
    with pytest.raises(ValueError, match="not in the database"):
        await _run(_settings(database, allowed_tables=["gone"]), table="gone")


# ── Failures part-way ─────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_a_failed_export_leaves_the_previous_file(database, memory_store, monkeypatch) -> None:
    await _run(_settings(database), columns=["id"], filters={"id": 1})
    write, calls = csv_app._write_rows, []

    def _fail_on_the_third(*args: Any) -> None:
        calls.append(args)
        if len(calls) == 3:
            raise RuntimeError("boom")
        write(*args)

    monkeypatch.setattr(csv_app, "_write_rows", _fail_on_the_third)
    with pytest.raises(RuntimeError, match="boom"):
        await _run(_settings(database, batch_size=1))
    assert _exported(memory_store) == [["id"], ["1"]]


@pytest.mark.asyncio
async def test_a_lost_database_is_retried(database, memory_store, monkeypatch) -> None:
    def _fail(*args: Any) -> None:
        raise OperationalError("SELECT", {}, Exception("server closed the connection"))

    monkeypatch.setattr(csv_app, "reflect", _fail)
    with pytest.raises(TransientCsvError, match="server closed"):
        await _run(_settings(database))


class _PostgresError(Exception):
    """Like an asyncpg error: none of SQLAlchemy's classes, but with a SQLSTATE."""

    def __init__(self, sqlstate: str | None) -> None:
        self.sqlstate = sqlstate


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (ConnectionResetError(), True),
        (_PostgresError("08003"), True),  # connection does not exist
        (_PostgresError("53300"), True),  # too many connections
        (_PostgresError("57P03"), True),  # cannot connect now: starting up
        (DBAPIError("SELECT", {}, _PostgresError("57P01")), True),  # shut down by an administrator
        (DBAPIError("SELECT", {}, _PostgresError("42501")), False),  # no permission
        (_PostgresError(None), False),
        (ValueError(), False),
        (FileNotFoundError(), False),
    ],
)
def test_which_errors_are_lost_connections(error, expected) -> None:
    assert is_transient(error) is expected


@pytest.mark.asyncio
async def test_a_connection_killed_while_streaming_is_retried(
    database, session_factory, memory_store, monkeypatch
) -> None:
    engine = session_factory.kw["bind"]
    if engine.dialect.name != "postgresql":
        pytest.skip("SQLite has no connection to kill")
    async with engine.begin() as conn:
        await conn.execute(
            text(
                "INSERT INTO csv_widgets (id, sku) SELECT g, repeat('x', 50) FROM generate_series(10, 5000) g"
            )
        )
    write, calls, loop = csv_app._write_rows, [], asyncio.get_running_loop()

    async def _kill() -> None:
        async with engine.connect() as conn:
            await conn.execute(
                text(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                    "WHERE datname = current_database() AND pid <> pg_backend_pid()"
                )
            )

    def _kill_after_the_first_batch(*args: Any) -> None:
        write(*args)
        calls.append(args)
        if len(calls) == 2:  # the header, then a batch
            asyncio.run_coroutine_threadsafe(_kill(), loop).result(timeout=10)

    monkeypatch.setattr(csv_app, "_write_rows", _kill_after_the_first_batch)
    with pytest.raises(TransientCsvError):
        await _run(_settings(database, batch_size=5))
    assert memory_store == {}


# ── What a database stores ────────────────────────────────────────────────────


@pytest.fixture
def sqlite_file(tmp_path):
    path = tmp_path / "data.db"
    with contextlib.closing(sqlite3.connect(path)) as conn:
        conn.execute("CREATE TABLE csv_widgets (id INTEGER PRIMARY KEY, n NUMERIC, price NUMERIC(10, 2))")
        conn.executemany(
            "INSERT INTO csv_widgets (n, price) VALUES (?, ?)",
            [(12345678901234567, 1.5), (1.2e-11, 2), (-1.5, 0.125), (None, None)],
        )
        conn.commit()
    return path


@pytest.mark.asyncio
async def test_sqlite_numbers_are_exported_as_stored(sqlite_file, memory_store) -> None:
    await _run(_settings(f"sqlite+aiosqlite:///{sqlite_file.as_posix()}"), columns=["n", "price"])
    assert _exported(memory_store)[1:] == [
        ["12345678901234567", "1.50"],
        ["0.000000000012", "2.00"],
        ["-1.5", "0.125"],  # more digits than the column declares, but they are there
        ["", ""],
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "filters", [{"n": 12345678901234567}, {"n": "12345678901234567"}, {"price": "1.50"}, {"price": 1.5}]
)
async def test_sqlite_numbers_are_matched_exactly(sqlite_file, memory_store, filters) -> None:
    url = f"sqlite+aiosqlite:///{sqlite_file.as_posix()}"
    await _run(_settings(url), columns=["id"], filters=filters)
    assert _exported(memory_store)[1:] == [["1"]]


@pytest.mark.asyncio
async def test_no_sqlite_lock_is_held_while_waiting_for_storage(
    sqlite_file, memory_store, monkeypatch
) -> None:
    write, calls = csv_app._write_rows, []

    def _write_while_another_writes(*args: Any) -> None:
        with contextlib.closing(sqlite3.connect(sqlite_file, timeout=0)) as conn:
            conn.execute("BEGIN IMMEDIATE")  # raises "database is locked" if the export holds it
        calls.append(args)
        write(*args)

    monkeypatch.setattr(csv_app, "_write_rows", _write_while_another_writes)
    await _run(_settings(f"sqlite+aiosqlite:///{sqlite_file.as_posix()}", batch_size=2))
    assert len(calls) == 3


@pytest.mark.asyncio
async def test_a_time_with_an_offset_is_refused_where_the_column_has_no_time_zone(database) -> None:
    with pytest.raises(ValueError, match="may not have a UTC offset"):
        await _run(_settings(database), filters={"created_at": "2027-01-02T05:00:00+05:00"})


@pytest.mark.asyncio
async def test_a_time_zone_column_needs_an_offset(database, session_factory, memory_store) -> None:
    engine = session_factory.kw["bind"]
    if engine.dialect.name != "postgresql":
        pytest.skip("SQLite has no time zone columns")
    async with engine.begin() as conn:
        await conn.execute(
            text(
                "ALTER TABLE csv_widgets ALTER created_at TYPE timestamptz USING created_at AT TIME ZONE 'UTC'"
            )
        )
    with pytest.raises(ValueError, match="needs a UTC offset"):
        await _run(_settings(database), filters={"created_at": "2027-01-02T00:00:00"})
    await _run(_settings(database), columns=["id"], filters={"created_at": "2027-01-02T05:00:00+05:00"})
    assert _exported(memory_store)[1:] == [["2"]]


def test_the_task_retries_lost_connections_and_keeps_failures() -> None:
    app.install()
    config = get_task_config("csv.export", 1)
    assert config is not None
    assert config.expected_exceptions is not None
    assert config.expected_exceptions == (TransientCsvError,)
    assert config.dead_letter_policy == DeadLetterPolicy.SAVE
    assert config.on_shutdown == TaskShutdownPolicy.RESUBMIT


@pytest.mark.asyncio
async def test_a_worker_exports_from_the_database_that_holds_its_own_tasks(
    database, state_manager_sql, memory_store
) -> None:
    # The default database_url.
    sm = state_manager_sql
    load_apps(
        "worker",
        ["csv"],
        environ={
            "JOBBERS_APP_CSV__DATABASE_URL": database,
            "JOBBERS_APP_CSV__ALLOWED_TABLES": '["csv_widgets"]',
            "JOBBERS_APP_CSV__STORAGE_URL": "memory://exports",
            "JOBBERS_APP_CSV__BATCH_SIZE": "1",
        },
    )
    task = Task(
        id=ULID(),
        name="csv.export",
        version=1,
        queue="default",
        parameters={"table": "csv_widgets", "path": "w.csv"},
    )
    await sm.submit_task(task)
    popped = await sm.task_submit.get_next_task(["default"])
    assert popped is not None
    await TaskProcessor(sm).run(popped)
    stored = await sm.task_state.get_task(task.id)
    assert stored is not None
    assert (stored.status, stored.errors) == (TaskStatus.COMPLETED, [])
    assert stored.results["rows"] == 3
    assert len(_exported(memory_store)) == 4


# ── FileStore ─────────────────────────────────────────────────────────────────

_ESCAPES = [
    "",
    "/etc/passwd",
    "..",
    "../w.csv",
    "a/../../w.csv",
    "a/./w.csv",
    "a//w.csv",
    "a/",
    "s3://bucket/w.csv",
    "file:///etc/passwd",
    "C:/w.csv",
    "..\\w.csv",
    "a/.. /w.csv",
    "w.csv:stream",
    "*.csv",
    "w\n.csv",
    "w\0.csv",
]


@pytest.mark.parametrize("key", _ESCAPES)
def test_a_path_that_is_not_a_plain_relative_key_is_refused(key, memory_store) -> None:
    store = FileStore("memory://exports")
    with pytest.raises(InvalidPathError):
        store.open_write(key, tag="t")
    with pytest.raises(InvalidPathError):
        store.open_read(key)


@pytest.mark.parametrize("key", ["w.csv", "2027/01/w.csv", "a b/w..x.csv", "~root/w.csv", ".hidden"])
def test_a_relative_key_stays_under_the_root(key, memory_store) -> None:
    store = FileStore("memory://exports/")
    pending = store.open_write(key, tag="t")
    pending.write(b"x")
    pending.commit()
    assert list(memory_store) == [f"/exports/{key}"]
    with store.open_read(key) as f:
        assert f.read() == b"x"


def test_a_local_file_is_written_aside_and_renamed(tmp_path: Path) -> None:
    store = FileStore((tmp_path / "root").as_uri())
    target = tmp_path / "root" / "sub" / "w.csv"
    target.parent.mkdir(parents=True)
    target.write_bytes(b"old")
    pending = store.open_write("sub/w.csv", tag="task1")
    pending.write(b"new")
    (temp,) = [p for p in target.parent.iterdir() if p != target]
    assert temp.name.startswith("w.csv.tmp-task1-")
    assert target.read_bytes() == b"old"
    pending.commit()
    assert [p.name for p in target.parent.iterdir()] == ["w.csv"]
    assert target.read_bytes() == b"new"


def test_an_aborted_local_file_is_removed(tmp_path: Path) -> None:
    pending = FileStore(tmp_path.as_uri()).open_write("w.csv", tag="t")
    pending.write(b"half")
    pending.abort()
    assert list(tmp_path.iterdir()) == []
    with pytest.raises(ValueError, match="already committed or aborted"):
        pending.write(b"more")  # the thread a cancelled task left behind
    assert list(tmp_path.iterdir()) == []


def test_a_link_out_of_the_root_is_refused(tmp_path: Path) -> None:
    (tmp_path / "root").mkdir()
    (tmp_path / "outside").mkdir()
    try:
        os.symlink(tmp_path / "outside", tmp_path / "root" / "link", target_is_directory=True)
    except OSError:
        pytest.skip("this account may not create symlinks")
    with pytest.raises(InvalidPathError, match="link"):
        FileStore((tmp_path / "root").as_uri()).resolve("link/w.csv")


def test_abort_waits_for_a_write_still_running(memory_store) -> None:
    pending = FileStore("memory://exports").open_write("w.csv", tag="t")
    pending.write(b"a")
    started, release = threading.Event(), threading.Event()

    class _Slow:
        def write(self, data: bytes) -> None:
            started.set()
            release.wait(5)

        def close(self) -> None: ...

    pending._file = _Slow()
    writer = threading.Thread(target=pending.write, args=(b"b",))
    writer.start()
    assert started.wait(5)
    aborter = threading.Thread(target=pending.abort)
    aborter.start()
    aborter.join(0.05)
    assert aborter.is_alive()
    release.set()
    writer.join(5)
    aborter.join(5)
    assert memory_store == {}


class _Upload(AbstractBufferedFile):
    """Like s3fs's file: parts are sent as they fill, and appear as an object on close."""

    def _initiate_upload(self) -> None:
        self.parts: list[bytes] = []

    def _upload_chunk(self, final: bool = False) -> bool:
        self.parts.append(self.buffer.getvalue())
        if final:
            _ObjectStore.objects[self.path] = b"".join(self.parts)
        return True

    def discard(self) -> None:
        _ObjectStore.discarded.append(self.path)


class _ObjectStore(AbstractFileSystem):
    protocol = "s3"
    cachable = False
    objects: dict[str, bytes] = {}
    discarded: list[str] = []

    def _open(self, path: str, mode: str = "rb", **kwargs: Any) -> _Upload:
        return _Upload(self, path, mode, block_size=4)


@pytest.fixture
def object_store(monkeypatch):
    monkeypatch.setitem(_registry, "s3", _ObjectStore)
    _ObjectStore.objects.clear()
    _ObjectStore.discarded.clear()
    return _ObjectStore


def test_an_upload_goes_straight_to_its_final_name(object_store) -> None:
    pending = FileStore("s3://bucket/exports").open_write("w.csv", tag="t")
    pending.write(b"first part")
    assert object_store.objects == {}
    pending.write(b", second")
    pending.commit()
    assert object_store.objects == {"bucket/exports/w.csv": b"first part, second"}


def test_the_url_is_under_the_storage_url(object_store) -> None:
    assert FileStore("s3://bucket/exports/").url("a/w.csv") == "s3://bucket/exports/a/w.csv"


@pytest.mark.parametrize(("installed", "ok"), [("2024.7.0", False), ("2024.12.0", True), ("2026.8.0", True)])
def test_an_adlfs_that_deletes_the_old_file_first_is_refused(monkeypatch, installed, ok) -> None:
    monkeypatch.setattr(fsspec, "get_filesystem_class", lambda protocol: None)
    monkeypatch.setattr(files, "version", lambda package: installed)
    with contextlib.nullcontext() if ok else pytest.raises(ValueError, match=r"needs adlfs 2024\.12\.0"):
        files.check_storage_url("abfs://container/exports")


def test_an_aborted_upload_is_never_published(object_store) -> None:
    pending = FileStore("s3://bucket/exports").open_write("w.csv", tag="t")
    pending.write(b"first part")
    pending.abort()
    del pending
    gc.collect()  # fsspec closes, and so publishes, a file left open
    assert object_store.objects == {}
    assert object_store.discarded == ["bucket/exports/w.csv"]


# ── Loading ───────────────────────────────────────────────────────────────────

_ENV = {"JOBBERS_APP_CSV__ALLOWED_TABLES": '["widgets"]', "JOBBERS_APP_CSV__STORAGE_URL": "memory://exports"}


def test_loads_by_name_and_hides_what_may_hold_credentials() -> None:
    load_apps(
        "manager",
        ["csv"],
        environ={
            **_ENV,
            "JOBBERS_APP_CSV__DATABASE_URL": "postgresql+asyncpg://u:hunter2@db/app",
            "JOBBERS_APP_CSV__STORAGE_OPTIONS": '{"secret": "hunter2"}',
        },
    )
    assert get_task_config("csv.export", 1) is not None
    described = app.describe_settings()
    assert described is not None
    assert "hunter2" not in repr(described)
    assert "hunter2" not in repr(app.settings)
    assert described["storage_options"]["deploy_only"]
    assert described["database_url"]["restart_required"]
    assert described["storage_url"]["restart_required"]


@pytest.mark.parametrize(
    ("env", "match"),
    [
        ({"JOBBERS_APP_CSV__ALLOWED_TABLES": "[]"}, "allowed_tables"),
        ({"JOBBERS_APP_CSV__STORAGE_URL": "/data/csv"}, "must be one fsspec URL"),
        ({"JOBBERS_APP_CSV__STORAGE_URL": "file:///"}, "must name a directory"),
        ({"JOBBERS_APP_CSV__STORAGE_URL": "simplecache::s3://bucket"}, "must be one fsspec URL"),
        ({"JOBBERS_APP_CSV__STORAGE_URL": "sftp://host/exports"}, "sftp:// is not supported"),
    ],
)
def test_refuses_to_load_with_bad_settings(env, match) -> None:
    with pytest.raises(AppSettingsError, match=match):
        load_apps("worker", ["csv"], environ={**_ENV, **env})


def test_requires_a_table_list_and_a_storage_url() -> None:
    with pytest.raises(AppSettingsError) as exc:
        load_apps("worker", ["csv"], environ={})
    assert "allowed_tables: required" in str(exc.value)
    assert "storage_url: required" in str(exc.value)


def test_a_missing_storage_package_stops_the_load(monkeypatch) -> None:
    def _missing(protocol: str) -> None:
        raise ImportError("Install s3fs to access S3")

    monkeypatch.setattr(fsspec, "get_filesystem_class", _missing)
    with pytest.raises(AppSettingsError, match="Install s3fs"):
        load_apps("worker", ["csv"], environ={**_ENV, "JOBBERS_APP_CSV__STORAGE_URL": "s3://bucket/x"})


def test_the_sample_dag_passes_submit_validation() -> None:
    from jobbers.task_routes import _validate_dag_against_registry
    from jobbers.utils.mermaid_dag import parse_mermaid_dag

    app.install()
    (sample,) = app.sample_dags
    _validate_dag_against_registry(parse_mermaid_dag(sample.diagram))


@pytest.mark.parametrize(
    ("value", "cell"),
    [
        (Decimal("1E+2"), "100"),
        (b"\x00\xff", "AP8="),
        ({"a": [1]}, '{"a": [1]}'),
        (dt.date(2027, 1, 1), "2027-01-01"),
    ],
)
def test_cells(value, cell) -> None:
    assert csv_app._cell(value) == cell
