"""The ``csv`` reference app, on a real database and fsspec filesystems."""

from __future__ import annotations

import asyncio
import contextlib
import csv
import datetime as dt
import errno
import gc
import io
import json
import os
import random
import re
import socket
import sqlite3
import threading
import time
from decimal import Decimal
from email import message_from_bytes
from pathlib import Path
from typing import Any

import fsspec
import pytest
import pytest_asyncio
from aiosmtpd.controller import Controller
from fsspec.implementations.memory import MemoryFileSystem
from fsspec.registry import _registry
from fsspec.spec import AbstractBufferedFile, AbstractFileSystem
from pydantic import BaseModel, ConfigDict, Field, Json, field_serializer, field_validator
from sqlalchemy import (
    JSON,
    Boolean,
    Column,
    Date,
    DateTime,
    Float,
    ForeignKey,
    Integer,
    LargeBinary,
    MetaData,
    Numeric,
    String,
    Table,
    inspect,
    select,
    text,
)
from sqlalchemy.exc import DBAPIError, IntegrityError, OperationalError
from sqlalchemy.ext.asyncio import create_async_engine
from ulid import ULID

from jobbers.apps import AppSettingsError
from jobbers.apps.loader import load_apps
from jobbers.apps.migrations import LEDGER_TABLE_NAME, AppMigrator
from jobbers.context import _current_task
from jobbers.contrib import csv as csv_app
from jobbers.contrib.csv import (
    CsvSettings,
    InterruptedImportError,
    TransientCsvError,
    app,
    exporting,
    files,
    importing,
)
from jobbers.contrib.csv import export as _export
from jobbers.contrib.csv import import_ as _import
from jobbers.contrib.csv import mapping as mapping_module
from jobbers.contrib.csv.constraints import check_keys
from jobbers.contrib.csv.errors import is_row_fault, is_transient
from jobbers.contrib.csv.example import example_widgets
from jobbers.contrib.csv.files import FileStore, InvalidPathError, PendingFile
from jobbers.contrib.csv.tables import reflect
from jobbers.contrib.csv.values import encode_value
from jobbers.models.dag import DagRunStatus
from jobbers.models.queue_config import QueueConfig
from jobbers.models.task import Task
from jobbers.models.task_config import DeadLetterPolicy
from jobbers.models.task_shutdown_policy import TaskShutdownPolicy
from jobbers.models.task_status import TaskStatus
from jobbers.registry import get_task_config, reset_registry
from jobbers.task_processor import TaskProcessor
from jobbers.utils.mermaid_dag import parse_mermaid_dag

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
def _clean_registry(monkeypatch):
    monkeypatch.setattr(app, "_resolved_settings", None)
    monkeypatch.setattr(mapping_module, "_mappings", {})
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
    write, calls = PendingFile.write_rows, []

    def _fail_on_the_third(*args: Any) -> None:
        calls.append(args)
        if len(calls) == 3:
            raise RuntimeError("boom")
        write(*args)

    monkeypatch.setattr(PendingFile, "write_rows", _fail_on_the_third)
    with pytest.raises(RuntimeError, match="boom"):
        await _run(_settings(database, batch_size=1))
    assert _exported(memory_store) == [["id"], ["1"]]


@pytest.mark.asyncio
async def test_a_lost_database_is_retried(database, memory_store, monkeypatch) -> None:
    def _fail(*args: Any) -> None:
        raise OperationalError("SELECT", {}, Exception("server closed the connection"))

    monkeypatch.setattr(exporting, "reflect", _fail)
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
        (DBAPIError("SELECT", {}, _PostgresError("40P01")), True),  # deadlock
        (OSError(errno.EHOSTUNREACH, "no route to host"), True),
        # What asyncio raises when a host has several addresses and none answers.
        (OSError("Multiple exceptions: [Errno 111] ..., [Errno 101] ..."), True),
        (OSError(errno.ENOSPC, "no space left"), False),
        (TimeoutError(), False),  # the worker retries this by itself
        (DBAPIError("SELECT", {}, _PostgresError("42501")), False),  # no permission
        (_PostgresError(None), False),
        (ValueError(), False),
        (FileNotFoundError(), False),
    ],
)
def test_which_errors_are_lost_connections(error, expected) -> None:
    assert is_transient(error) is expected


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (DBAPIError("INSERT", {}, _PostgresError("22001")), True),  # too long
        (DBAPIError("INSERT", {}, _PostgresError("23505")), True),  # duplicate
        (DBAPIError("INSERT", {}, _PostgresError("P0001")), True),  # refused by a trigger
        (IntegrityError("INSERT", {}, sqlite3.IntegrityError("UNIQUE constraint failed")), True),
        (OverflowError(), True),
        (DBAPIError("INSERT", {}, _PostgresError("57014")), False),  # statement timeout
        (DBAPIError("INSERT", {}, _PostgresError("40P01")), False),  # deadlock
        (DBAPIError("INSERT", {}, _PostgresError("53100")), False),  # disk full
        (OperationalError("INSERT", {}, sqlite3.OperationalError("database is locked")), False),
    ],
)
def test_which_errors_blame_the_row(error, expected) -> None:
    assert is_row_fault(error) is expected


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
    write, calls, loop = PendingFile.write_rows, [], asyncio.get_running_loop()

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

    monkeypatch.setattr(PendingFile, "write_rows", _kill_after_the_first_batch)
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
    write, calls = PendingFile.write_rows, []

    def _write_while_another_writes(*args: Any) -> None:
        with contextlib.closing(sqlite3.connect(sqlite_file, timeout=0)) as conn:
            conn.execute("BEGIN IMMEDIATE")  # raises "database is locked" if the export holds it
        calls.append(args)
        write(*args)

    monkeypatch.setattr(PendingFile, "write_rows", _write_while_another_writes)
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


# ── Importing ─────────────────────────────────────────────────────────────────

_HEADER = "id,sku,price,active,created_at,owner_id"


def _put(content: str, name: str = "w.csv") -> None:
    fsspec.filesystem("memory").pipe_file(f"/exports/{name}", content.encode("utf-8"))


async def _run_import(
    database_url: str, beats: _Beats | None = None, settings: dict[str, Any] | None = None, **params: Any
) -> dict[str, Any]:
    task = Task(id=ULID(), name="csv.import", version=1, queue="csv")
    task._adapter = beats or _Beats()
    token = _current_task.set(task)
    try:
        return await _import(
            **{"table": "csv_widgets", "path": "w.csv", **params},
            settings=_settings(database_url, **{"writable_tables": ["csv_widgets"], **(settings or {})}),
        )
    finally:
        _current_task.reset(token)


@pytest.fixture
def widgets(session_factory):
    """Return a function that reads one column of every widget, in id order."""

    async def _read(column: str = "id") -> list[Any]:
        async with session_factory() as session:
            return list(await session.scalars(select(_WIDGETS.c[column]).order_by(_WIDGETS.c.id)))

    return _read


@pytest.mark.asyncio
async def test_insert_adds_rows(database, widgets) -> None:
    _put(f'\ufeff{_HEADER}\r\n4,"a,\nb",2.5,true,2027-01-03T00:00:00,7\r\n\r\n5,,,false,,\r\n')
    result = await _run_import(database, settings={"batch_size": 1})
    assert result == {"rows_read": 2, "rows_written": 2, "rows_rejected": 0, "rejects_path": None}
    assert await widgets() == [1, 2, 3, 4, 5]
    assert (await widgets("sku"))[3:] == ["a,\nb", None]
    assert (await widgets("price"))[3:] == [Decimal("2.50"), None]
    assert (await widgets("created_at"))[3:] == [dt.datetime(2027, 1, 3), None]


@pytest.mark.asyncio
@pytest.mark.parametrize("atomic", [False, True])
async def test_bad_rows_go_to_a_rejects_file_and_good_ones_are_imported(
    database, widgets, memory_store, atomic
) -> None:
    _put("id,sku,owner_id\n4,ok,7\nx,bad id,7\n1,duplicate,7\n5,short\n6,long,7,more\n7,fine,\n")
    result = await _run_import(database, atomic=atomic)
    assert result == {
        "rows_read": 6,
        "rows_written": 2,
        "rows_rejected": 4,
        "rejects_path": "w.csv.rejects.csv",
    }
    assert await widgets() == [1, 2, 3, 4, 7]
    rejects = _rows(memory_store["/exports/w.csv.rejects.csv"].getvalue())
    assert rejects[0] == ["id", "sku", "owner_id", "reject_reason"]
    by_sku = {r[1]: r for r in rejects[1:]}
    assert by_sku["bad id"][:3] == ["x", "bad id", "7"]
    assert by_sku["bad id"][3].startswith("line 3: id: Input should be a valid integer")
    assert by_sku["short"] == ["5", "short", "", "line 5: has 2 cells, the header has 3"]
    assert by_sku["long"][3] == "line 6: has 4 cells, the header has 3, extra: ['more']"
    assert by_sku["duplicate"][3].startswith("line 4: ")
    assert "unique" in by_sku["duplicate"][3].lower()


@pytest.mark.asyncio
@pytest.mark.parametrize("atomic", [False, True])
async def test_an_import_holds_no_sqlite_lock_while_using_storage(
    database, session_factory, memory_store, monkeypatch, atomic
) -> None:
    engine = session_factory.kw["bind"]
    if engine.dialect.name != "sqlite":
        pytest.skip("only SQLite has one lock for the whole database")
    _put("id\n4\n1\nx\n5\n3\n")  # 1 and 3 are refused by the database, x before it gets there
    used = []

    def _with_the_lock_free(func: Any) -> Any:
        def _call(*args: Any) -> Any:
            with contextlib.closing(sqlite3.connect(engine.url.database, timeout=0)) as conn:
                conn.execute("BEGIN IMMEDIATE")  # raises "database is locked" if the import holds it
            used.append(func)
            return func(*args)

        return _call

    monkeypatch.setattr(PendingFile, "write_rows", _with_the_lock_free(PendingFile.write_rows))
    monkeypatch.setattr(importing.Source, "read", _with_the_lock_free(importing.Source.read))
    monkeypatch.setattr(PendingFile, "commit", _with_the_lock_free(PendingFile.commit))
    result = await _run_import(database, settings={"batch_size": 2}, atomic=atomic)
    assert (result["rows_written"], result["rows_rejected"]) == (2, 3)
    assert len(set(used)) == 3


@pytest.mark.asyncio
async def test_a_time_with_an_offset_the_column_would_drop_is_rejected(database, memory_store) -> None:
    _put("id,created_at\n4,2027-01-01T05:00:00+05:00\n5,2027-01-01T00:00:00\n")
    result = await _run_import(database)
    assert (result["rows_written"], result["rows_rejected"]) == (1, 1)
    rejects = _rows(memory_store["/exports/w.csv.rejects.csv"].getvalue())
    assert "created_at: may not have a UTC offset" in rejects[1][2]


@pytest.mark.asyncio
async def test_upsert_updates_matches_adds_the_rest_and_can_run_again(database, widgets) -> None:
    _put("id,sku\n1,new\n4,four\n")
    for _ in range(2):
        result = await _run_import(database, mode="upsert", key_columns=["id"])
        assert result["rows_written"] == 2
        assert await widgets("sku") == ["new", _ROWS[1]["sku"], "é", "four"]
    assert (await widgets("price"))[0] == Decimal("1.50")  # a column not in the file is left alone


@pytest.mark.asyncio
async def test_upsert_of_key_columns_alone_keeps_existing_rows(database, widgets) -> None:
    _put("id\n1\n4\n")
    await _run_import(database, mode="upsert", key_columns=["id"])
    assert await widgets() == [1, 2, 3, 4]
    assert (await widgets("sku"))[0] == "100"


@pytest.mark.asyncio
async def test_replace_swaps_the_tables_rows(database, widgets) -> None:
    _put("id\n8\n9\n")
    await _run_import(database, settings={"batch_size": 1}, mode="replace")
    assert await widgets() == [8, 9]


@pytest.mark.asyncio
async def test_a_replace_with_no_usable_row_keeps_the_table(database, widgets, memory_store) -> None:
    _put("id\nx\ny\n")
    with pytest.raises(ValueError, match="all 2 rows were rejected"):
        await _run_import(database, mode="replace")
    assert await widgets() == [1, 2, 3]
    assert len(_rows(memory_store["/exports/w.csv.rejects.csv"].getvalue())) == 3


@pytest.mark.asyncio
async def test_column_map_renames_and_ignores_headers(database, widgets) -> None:
    _put("Number,Code,Notes\n4,four,whatever\n")
    await _run_import(database, column_map={"Number": "id", "Code": "sku", "Notes": None})
    assert (await widgets("sku"))[-1] == "four"


@pytest.mark.asyncio
async def test_a_null_value_keeps_empty_strings_apart_from_null(database, widgets, memory_store) -> None:
    _put("id,sku\n4,\n5,\\N\n")
    await _run_import(database, null_value="\\N")
    assert (await widgets("sku"))[3:] == ["", None]
    await _run(
        _settings(database), columns=["id", "sku"], filters={"price": None}, order_by=["id"], null_value="\\N"
    )
    assert _exported(memory_store)[2:] == [["4", ""], ["5", "\\N"]]


@pytest.mark.asyncio
@pytest.mark.parametrize("null_value", ["", "\\N"])
async def test_an_exported_table_imports_back_unchanged(database, session_factory, null_value) -> None:
    async def _everything() -> list[Any]:
        async with session_factory() as session:
            return list((await session.execute(select(_WIDGETS).order_by(_WIDGETS.c.id))).all())

    before = await _everything()
    await _run(_settings(database), null_value=null_value)
    await _run_import(database, mode="replace", null_value=null_value)
    assert await _everything() == before


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("content", "params", "match"),
    [
        ("id,nope\n4,x\n", {}, "no column 'nope'"),
        ("id,id\n4,4\n", {}, "each once"),
        ("", {}, "no header row"),
        ("id\n4\n", {"column_map": {"Code": "sku"}}, "the file does not have: Code"),
        ("id\n4\n", {"mode": "merge"}, "mode must be"),
        ("id\n4\n", {"mode": "upsert"}, "key_columns is required"),
        ("id\n4\n", {"key_columns": ["id"]}, "only used there"),
        ("sku\nx\n", {"mode": "upsert", "key_columns": ["id"]}, "no column for key_columns id"),
        ("id,sku\n4,x\n", {"mode": "upsert", "key_columns": ["sku"]}, "must be the primary key"),
        ("id\n4\n", {"path": "../w.csv"}, "relative path"),
    ],
)
async def test_a_bad_import_fails_and_changes_nothing(
    database, widgets, memory_store, content, params, match
) -> None:
    _put(content)
    with pytest.raises(ValueError, match=match):
        await _run_import(database, **params)
    assert await widgets() == [1, 2, 3]
    assert list(memory_store) == ["/exports/w.csv"]


@pytest.mark.asyncio
async def test_an_exportable_table_is_not_writable_unless_listed(database) -> None:
    _put("id\n4\n")
    with pytest.raises(ValueError, match="not in the csv app's writable_tables"):
        await _run_import(database, settings={"writable_tables": []})
    with pytest.raises(ValueError, match="which allowed_tables does not"):
        _settings(database, writable_tables=["csv_owners"])


_LOST = OperationalError("INSERT", {}, Exception("server closed the connection"))


def _fail_on_batch(monkeypatch, number: int, error: Exception = _LOST) -> None:
    write, calls = importing.RowWriter.write, 0

    async def _write(self, conn, rows):
        nonlocal calls
        calls += 1
        if calls == number:
            raise error
        return await write(self, conn, rows)

    monkeypatch.setattr(importing.RowWriter, "write", _write)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("params", "lost_on", "expected", "ids"),
    [
        ({}, 1, TransientCsvError, [1, 2, 3]),
        ({}, 2, InterruptedImportError, [1, 2, 3, 4]),
        ({"atomic": True}, 2, TransientCsvError, [1, 2, 3]),
        ({"mode": "upsert", "key_columns": ["id"]}, 2, TransientCsvError, [1, 2, 3, 4]),
        ({"mode": "replace"}, 2, TransientCsvError, [1, 2, 3]),
    ],
    ids=["insert-nothing-written", "insert-part-written", "insert-atomic", "upsert", "replace"],
)
async def test_a_lost_connection_is_retried_unless_rows_could_be_written_twice(
    database, widgets, monkeypatch, params, lost_on, expected, ids
) -> None:
    _put("id\n4\n5\n")
    _fail_on_batch(monkeypatch, lost_on)
    with pytest.raises(expected):
        await _run_import(database, settings={"batch_size": 1}, **params)
    assert await widgets() == ids


@pytest.mark.asyncio
@pytest.mark.parametrize("error", [TimeoutError("slow store"), RuntimeError("boom")])
async def test_an_insert_that_wrote_rows_is_never_retried_and_keeps_its_rejects(
    database, widgets, memory_store, monkeypatch, error
) -> None:
    # The worker retries a TimeoutError whatever a task's expected_exceptions are.
    _put("id\n4\nx\n5\n")
    _fail_on_batch(monkeypatch, 3, error)
    with pytest.raises(InterruptedImportError, match=str(error)):
        await _run_import(database, settings={"batch_size": 1})
    assert await widgets() == [1, 2, 3, 4]
    (_, rejected) = _rows(memory_store["/exports/w.csv.rejects.csv"].getvalue())
    assert rejected[0] == "x"


@pytest.mark.asyncio
async def test_an_import_that_wrote_nothing_leaves_no_rejects_file(
    database, widgets, memory_store, monkeypatch
) -> None:
    _put("id\nx\n4\n")
    _fail_on_batch(monkeypatch, 1, RuntimeError("boom"))
    with pytest.raises(RuntimeError, match="boom"):
        await _run_import(database)
    assert list(memory_store) == ["/exports/w.csv"]


@pytest.mark.asyncio
async def test_a_database_fault_does_not_reject_good_rows(
    database, session_factory, widgets, memory_store
) -> None:
    engine = session_factory.kw["bind"]
    if engine.dialect.name != "postgresql":
        pytest.skip("SQLite has no error codes to raise")
    async with engine.begin() as conn:
        await conn.execute(
            text(
                "CREATE OR REPLACE FUNCTION csv_time_out() RETURNS trigger LANGUAGE plpgsql AS "
                "$$ BEGIN RAISE EXCEPTION 'too slow' USING ERRCODE = 'query_canceled'; END $$"
            )
        )
        await conn.execute(
            text(
                "CREATE TRIGGER slow BEFORE INSERT ON csv_widgets FOR EACH ROW "
                "WHEN (NEW.id = 5) EXECUTE FUNCTION csv_time_out()"
            )
        )
    try:
        _put("id\n4\n5\n")
        with pytest.raises(DBAPIError, match="too slow"):
            await _run_import(database)
        assert await widgets() == [1, 2, 3]
        assert list(memory_store) == ["/exports/w.csv"]
    finally:
        async with engine.begin() as conn:
            await conn.execute(text("DROP FUNCTION csv_time_out() CASCADE"))


@pytest_asyncio.fixture
async def make_table(session_factory):
    """Create tables from DDL; drop them afterwards, the last first."""
    engine, made = session_factory.kw["bind"], []

    async def _make(name: str, columns: str, *statements: str) -> None:
        async with engine.begin() as conn:
            await conn.execute(text(f"DROP TABLE IF EXISTS {name}"))
            await conn.execute(text(f"CREATE TABLE {name} ({columns})"))
            made.insert(0, name)
            for statement in statements:
                await conn.exec_driver_sql(statement)

    yield _make
    async with engine.begin() as conn:
        for name in made:
            await conn.execute(text(f"DROP TABLE {name}"))


async def _query(session_factory, sql: str) -> list[tuple[Any, ...]]:
    async with session_factory() as session:
        return [tuple(r) for r in await session.execute(text(sql))]


def _for_table(name: str) -> dict[str, Any]:
    return {"allowed_tables": [name], "writable_tables": [name]}


@pytest.mark.asyncio
@pytest.mark.parametrize("action", ["CASCADE", "SET NULL", None])
@pytest.mark.parametrize("inline", [True, False])
async def test_a_replace_may_not_change_other_tables(
    database, session_factory, make_table, action, inline
) -> None:
    on_delete = f"ON DELETE {action}" if action else ""
    key = f"REFERENCES csv_parent (id) {on_delete}"
    await make_table("csv_parent", "id INTEGER PRIMARY KEY", "INSERT INTO csv_parent VALUES (1)")
    await make_table(
        "csv_child",
        f"parent INTEGER {key}" if inline else f"parent INTEGER, FOREIGN KEY (parent) {key}",
        *(["INSERT INTO csv_child VALUES (1)"] if action else []),
    )
    _put("id\n1\n2\n")
    replacing = _run_import(database, settings=_for_table("csv_parent"), table="csv_parent", mode="replace")
    if action is None:
        assert (await replacing)["rows_written"] == 2
        return
    with pytest.raises(ValueError, match="foreign keys of csv_child"):
        await replacing
    assert await _query(session_factory, "SELECT parent FROM csv_child") == [(1,)]


@pytest.mark.asyncio
async def test_an_upsert_needs_the_columns_a_new_row_would(database, session_factory, make_table) -> None:
    await make_table(
        "csv_needy",
        "id INTEGER PRIMARY KEY, name TEXT NOT NULL, kind TEXT NOT NULL DEFAULT 'a', n INTEGER",
        "INSERT INTO csv_needy (id, name) VALUES (1, 'one')",
    )
    how = {"settings": _for_table("csv_needy"), "table": "csv_needy", "mode": "upsert", "key_columns": ["id"]}
    _put("id,n\n1,5\n")
    with pytest.raises(ValueError, match="the file lacks name"):
        await _run_import(database, **how)
    _put("id,name,n\n1,one,5\n")
    await _run_import(database, **how)
    assert await _query(session_factory, "SELECT * FROM csv_needy") == [(1, "one", "a", 5)]


@pytest.mark.asyncio
@pytest.mark.parametrize("atomic", [False, True])
async def test_a_worker_imports_into_the_database_that_holds_its_own_tasks(
    database, state_manager_sql, widgets, atomic
) -> None:
    # On SQLite a heartbeat inside the import's transaction would wait for it, then fail.
    sm = state_manager_sql
    load_apps(
        "worker",
        ["csv"],
        environ={
            "JOBBERS_APP_CSV__DATABASE_URL": database,
            "JOBBERS_APP_CSV__ALLOWED_TABLES": '["csv_widgets"]',
            "JOBBERS_APP_CSV__WRITABLE_TABLES": '["csv_widgets"]',
            "JOBBERS_APP_CSV__STORAGE_URL": "memory://exports",
            "JOBBERS_APP_CSV__BATCH_SIZE": "1",
        },
    )
    _put("id\n4\n5\n")
    task = Task(
        id=ULID(),
        name="csv.import",
        version=1,
        queue="default",
        parameters={"table": "csv_widgets", "path": "w.csv", "atomic": atomic},
    )
    await sm.submit_task(task)
    popped = await sm.task_submit.get_next_task(["default"])
    assert popped is not None
    await TaskProcessor(sm).run(popped)
    stored = await sm.task_state.get_task(task.id)
    assert stored is not None
    assert (stored.status, stored.errors) == (TaskStatus.COMPLETED, [])
    assert await widgets() == [1, 2, 3, 4, 5]


def test_only_a_safe_import_is_retried_or_restarted_by_itself() -> None:
    app.install()
    config = get_task_config("csv.import", 1)
    assert config is not None
    assert config.expected_exceptions == (TransientCsvError,)
    assert config.on_shutdown == TaskShutdownPolicy.STOP
    assert config.dead_letter_policy == DeadLetterPolicy.SAVE


_TYPES = Table(
    "csv_types",
    MetaData(),
    Column("id", Integer, primary_key=True),
    Column("name", String(20), nullable=False, unique=True),
    Column("data", LargeBinary),
    Column("doc", JSON(none_as_null=True)),
    Column("day", Date),
    Column("ratio", Float),
)


@pytest_asyncio.fixture
async def types_table(session_factory):
    engine = session_factory.kw["bind"]
    async with engine.begin() as conn:
        await conn.run_sync(_TYPES.drop, checkfirst=True)
        await conn.run_sync(_TYPES.create)
    yield engine
    async with engine.begin() as conn:
        await conn.run_sync(_TYPES.drop)


@pytest.mark.asyncio
async def test_other_column_types_survive_a_round_trip(types_table) -> None:
    rows = [
        (1, "", b"\x00\xff", {"a": [1, None]}, dt.date(2027, 1, 1), 0.1),
        (2, "x", None, [1, 2], None, None),
        (3, "y", None, None, None, None),
    ]
    async with types_table.begin() as conn:
        await conn.execute(_TYPES.insert(), [dict(zip(_TYPES.columns.keys(), r, strict=True)) for r in rows])
    url = types_table.url.render_as_string(hide_password=False)
    tables = {"allowed_tables": ["csv_types"], "writable_tables": ["csv_types"]}
    await _run(_settings(url, **tables), table="csv_types")
    for how in ({"mode": "replace"}, {"mode": "upsert", "key_columns": ["id"]}):
        result = await _run_import(url, settings=tables, table="csv_types", **how)
        assert result["rows_written"] == 3
        async with types_table.connect() as conn:
            assert [tuple(r) for r in await conn.execute(select(_TYPES).order_by(_TYPES.c.id))] == rows
            # A NULL document is SQL's NULL, not JSON's.
            assert await conn.scalar(text("SELECT count(*) FROM csv_types WHERE doc IS NULL")) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("keys", [["name"], ["id"]])
async def test_any_unique_constraint_can_key_an_upsert(types_table, keys) -> None:
    async with types_table.connect() as conn:
        table = await conn.run_sync(reflect, "csv_types")
        await conn.run_sync(check_keys, table, keys)
        with pytest.raises(ValueError, match="must be the primary key"):
            await conn.run_sync(check_keys, table, ["id", "name"])


@pytest.mark.asyncio
async def test_any_json_value_survives_a_round_trip(types_table, session_factory) -> None:
    docs = ['"abc"', '"123"', "123", "null", "true", None]
    async with types_table.begin() as conn:
        for i, doc in enumerate(docs):
            value = "NULL" if doc is None else f"'{doc}'"
            await conn.exec_driver_sql(f"INSERT INTO csv_types (id, name, doc) VALUES ({i}, 'n{i}', {value})")
    url = types_table.url.render_as_string(hide_password=False)
    tables = _for_table("csv_types")
    await _run(_settings(url, **tables), table="csv_types")
    await _run_import(url, settings=tables, table="csv_types", mode="replace")
    stored = await _query(session_factory, "SELECT CAST(doc AS TEXT) FROM csv_types ORDER BY id")
    assert [doc for (doc,) in stored] == docs


@pytest.mark.asyncio
@pytest.mark.parametrize("cell", ["20270101", "0", "1.5", "86400.0"])
async def test_a_number_is_not_a_date(types_table, database, cell) -> None:
    url = types_table.url.render_as_string(hide_password=False)
    _put(f"id,name,day\n1,a,{cell}\n2,b,2027-01-01\n")
    result = await _run_import(url, settings=_for_table("csv_types"), table="csv_types")
    assert (result["rows_written"], result["rows_rejected"]) == (1, 1)
    with pytest.raises(ValueError, match="ISO 8601"):
        await _run(_settings(database), filters={"created_at": float(cell)})


@pytest.mark.asyncio
async def test_nan_is_kept_or_refused_but_never_changed(database, session_factory, make_table) -> None:
    await make_table("csv_nan", "id INTEGER PRIMARY KEY, n NUMERIC, f FLOAT")
    _put("id,n,f\n1,NaN,1\n2,1,nan\n3,1,inf\n")
    result = await _run_import(database, settings=_for_table("csv_nan"), table="csv_nan")
    if session_factory.kw["bind"].dialect.name == "sqlite":  # which would store NULL
        assert result["rows_rejected"] == 2
    else:
        sql = "SELECT CAST(n AS TEXT), CAST(f AS TEXT) FROM csv_nan ORDER BY id"
        assert await _query(session_factory, sql) == [("NaN", "1"), ("1", "NaN"), ("1", "Infinity")]


_PG_TYPES = {
    "dates": ("date[]", "'{2027-01-01,NULL}'"),
    "blobs": ("bytea[]", r"""'{"\\x00ff"}'"""),
    "grid": ("int[]", "'{{1,2},{3,4}}'"),
    "words": ("text[]", """'{"a,b","say \\"hi\\"",NULL,"NULL"}'"""),
    "bits": ("bit(3)", "'101'"),
    "varbits": ("varbit", "'10101'"),
    "spot": ("point", "'(1,2)'"),
    "span": ("int4range", "'[1,5)'"),
    "address": ("inet", "'10.0.0.1/24'"),
    "gap": ("interval", "'1 month -2 days 03:00'"),
    "words_found": ("tsvector", "'a b'"),
    "doc": ("jsonb", """'{"a": [1, null]}'"""),
    "short": ("char(3)", "'ab'"),
}


@pytest.fixture
def postgres_only(session_factory):
    if session_factory.kw["bind"].dialect.name != "postgresql":
        pytest.skip("PostgreSQL's own types")


@pytest.mark.asyncio
async def test_postgres_types_survive_a_round_trip(
    postgres_only, database, session_factory, make_table
) -> None:
    columns = ", ".join(f"{name} {kind}" for name, (kind, _) in _PG_TYPES.items())
    values = ", ".join(value for _, value in _PG_TYPES.values())
    await make_table(
        "csv_pg",
        f"id INTEGER PRIMARY KEY, {columns}",
        f"INSERT INTO csv_pg VALUES (1, {values})",
        "INSERT INTO csv_pg VALUES (2)",
    )
    sql = "SELECT CAST(t AS TEXT) FROM csv_pg AS t ORDER BY id"
    before = await _query(session_factory, sql)
    await _run(_settings(database, **_for_table("csv_pg")), table="csv_pg")
    for how in ({"mode": "replace"}, {"mode": "upsert", "key_columns": ["id"]}):
        result = await _run_import(database, settings=_for_table("csv_pg"), table="csv_pg", **how)
        assert result["rows_written"] == 2
        assert await _query(session_factory, sql) == before


@pytest.mark.asyncio
async def test_a_value_too_long_for_a_postgres_type_is_rejected_not_cut(
    postgres_only, database, session_factory, make_table
) -> None:
    await make_table("csv_pg", "id INTEGER PRIMARY KEY, bits bit(3), tags varchar(2)[]")
    _put("id,bits,tags\n1,10111,{a}\n2,101,{abc}\n3,101,{ab}\n4,1x1,{a}\n")
    result = await _run_import(database, settings=_for_table("csv_pg"), table="csv_pg")
    assert (result["rows_written"], result["rows_rejected"]) == (1, 3)
    assert await _query(session_factory, "SELECT id FROM csv_pg") == [(3,)]


class _PgRow(BaseModel):
    id: int
    gap: dt.timedelta
    words: list[str | None]
    at: dt.datetime

    @field_validator("words", mode="before")
    @classmethod
    def _split(cls, value: str) -> list[str | None]:
        return [w or None for w in value.split("|")]


@pytest.mark.asyncio
async def test_a_mappings_python_values_reach_postgres(
    postgres_only, database, session_factory, make_table
) -> None:
    await make_table("csv_pg", "id INTEGER PRIMARY KEY, gap interval, words text[], at timestamptz")
    csv_app.add_mapping(csv_app.CsvMapping(table="csv_pg", model=_PgRow))
    _put('id,gap,words,at\n1,-PT22H,a"b||c\\d,2027-01-01T00:00:00Z\n2,PT1H,a,2027-01-01T00:00:00\n')
    result = await _run_import(database, settings=_for_table("csv_pg"), table="csv_pg")
    assert (result["rows_written"], result["rows_rejected"]) == (1, 1)  # the second's time has no offset
    stored = await _query(session_factory, "SELECT gap, words FROM csv_pg")
    assert stored == [(dt.timedelta(hours=-22), ['a"b', None, "c\\d"])]


# ── Typed rows and the example table ──────────────────────────────────────────


class _Loud(BaseModel):
    id: int
    sku: str | None = Field(default="DEFAULT", alias="code")
    price: Decimal | None = None
    label: str = "not a column"

    @field_validator("sku")
    @classmethod
    def _shout(cls, value: str | None) -> str | None:
        if value == "rude":
            raise ValueError("not in this table")
        return value.upper() if value else value


@pytest.mark.asyncio
async def test_a_mapping_checks_and_converts_rows(database, widgets, memory_store) -> None:
    csv_app.add_mapping(csv_app.CsvMapping(table="csv_widgets", model=_Loud))
    _put("id,sku\n4,four\n5,rude\n6,\n")
    result = await _run_import(database)
    assert (result["rows_written"], result["rows_rejected"]) == (2, 1)
    assert (await widgets("sku"))[3:] == ["FOUR", None]
    (_, rejected) = _rows(memory_store["/exports/w.csv.rejects.csv"].getvalue())
    assert rejected == ["5", "rude", "line 3: sku: Value error, not in this table"]


class _Timed(BaseModel):
    id: int
    created_at: dt.datetime


@pytest.mark.asyncio
async def test_a_mappings_time_may_not_lose_an_offset(database, widgets) -> None:
    csv_app.add_mapping(csv_app.CsvMapping(table="csv_widgets", model=_Timed))
    _put("id,created_at\n4,2027-01-01T02:00:00+02:00\n5,2027-01-01T02:00:00\n")
    result = await _run_import(database)
    assert (result["rows_written"], result["rows_rejected"]) == (1, 1)
    assert await widgets() == [1, 2, 3, 5]


@pytest.mark.asyncio
async def test_a_models_defaults_do_not_overwrite_columns_the_file_lacks(database, widgets) -> None:
    csv_app.add_mapping(csv_app.CsvMapping(table="csv_widgets", model=_Loud))
    _put("id,price\n1,9\n")
    await _run_import(database, mode="upsert", key_columns=["id"])
    assert (await widgets("price"))[0] == Decimal("9.00")
    assert (await widgets("sku"))[0] == "100"


@pytest.mark.asyncio
async def test_a_mapped_table_takes_only_its_models_columns(database) -> None:
    csv_app.add_mapping(csv_app.CsvMapping(table="csv_widgets", model=_Loud))
    _put("id,active\n4,true\n")
    with pytest.raises(ValueError, match="_Loud, the model for this table, has no field active"):
        await _run_import(database)


def test_a_table_has_one_mapping() -> None:
    class Other(BaseModel):
        id: int

    for _ in range(2):  # the same one again is fine: a startup hook may run twice
        csv_app.add_mapping(csv_app.CsvMapping(table="t", model=_Loud))
    with pytest.raises(ValueError, match="already has a CsvMapping, to _Loud"):
        csv_app.add_mapping(csv_app.CsvMapping(table="t", model=Other))


@pytest_asyncio.fixture
async def example_url(session_factory):
    """URL of the suite's SQL database, without the example table or any app's ledger."""
    engine = session_factory.kw["bind"]

    async def _clear() -> None:
        async with engine.begin() as conn:
            await conn.run_sync(example_widgets.drop, checkfirst=True)
            await conn.execute(text(f"DROP TABLE IF EXISTS {LEDGER_TABLE_NAME}"))

    await _clear()
    yield engine.url.render_as_string(hide_password=False)
    await _clear()


async def _load_example(url: str, *apps: str, **env: str) -> AppMigrator:
    """Load the apps as a worker with the example table on, and apply the migrations."""
    runtime = load_apps(
        "worker",
        ["csv", *apps],
        environ={
            "JOBBERS_APP_CSV__DATABASE_URL": url,
            "JOBBERS_APP_CSV__INSTALL_EXAMPLE_MODEL": "true",
            "JOBBERS_APP_CSV__ALLOWED_TABLES": '["example_widgets"]',
            "JOBBERS_APP_CSV__WRITABLE_TABLES": '["example_widgets"]',
            "JOBBERS_APP_CSV__STORAGE_URL": "memory://exports",
            **env,
        },
    )
    migrator = AppMigrator()
    try:
        await migrator.apply(app)
        await runtime.startup(migrator=migrator)
    finally:
        await migrator.close()
    return migrator


_EXAMPLE_TABLES = {"allowed_tables": ["example_widgets"], "writable_tables": ["example_widgets"]}
_EXAMPLE_ROWS = [
    {
        "id": 1,
        "sku": "W-1",
        "name": 'Left-handed "sprocket"',
        "price": Decimal("19.90"),
        "quantity": 3,
        "active": True,
        "created_at": dt.datetime(2027, 1, 1, 9, 30, tzinfo=dt.UTC),
    },
    {
        "id": 2,
        "sku": "W-2",
        "name": "Cog, small",
        "price": Decimal("0.00"),
        "quantity": 0,
        "active": False,
        "created_at": dt.datetime(2027, 1, 2, 0, 0, 0, 5, tzinfo=dt.UTC),
    },
]


@pytest.mark.asyncio
async def test_the_example_table_exists_only_if_opted_in(example_url, session_factory) -> None:
    async def _exists() -> bool:
        async with session_factory.kw["bind"].connect() as conn:
            return await conn.run_sync(lambda c: inspect(c).has_table("example_widgets"))

    load_apps("migrate", ["csv"], environ={**_ENV, "JOBBERS_APP_CSV__DATABASE_URL": example_url})
    migrator = AppMigrator()
    assert app.migrations == []  # so a deployment without it need not run jobbers_migrate
    await migrator.apply(app)
    await migrator.close()
    assert not await _exists()
    assert mapping_module.mapping_for("example_widgets") is None

    await _load_example(example_url)
    assert await _exists()
    assert mapping_module.mapping_for("example_widgets") is not None


@pytest.mark.asyncio
@pytest.mark.parametrize("how", [{"mode": "replace"}, {"mode": "upsert", "key_columns": ["sku"]}])
async def test_the_example_table_exports_and_imports_back_unchanged(
    example_url, session_factory, how
) -> None:
    async def _everything() -> list[Any]:
        async with session_factory() as session:
            return list((await session.execute(select(example_widgets).order_by(example_widgets.c.id))).all())

    await _load_example(example_url)
    async with session_factory.begin() as session:
        await session.execute(example_widgets.insert(), _EXAMPLE_ROWS)
    before = await _everything()
    params = {"table": "example_widgets", "path": "widgets.csv"}
    await _run(app.settings, **params)
    result = await _run_import(example_url, settings=_EXAMPLE_TABLES, **params, **how)
    assert (result["rows_written"], result["rows_rejected"]) == (2, 0)
    assert await _everything() == before


@pytest.mark.asyncio
async def test_the_example_model_rejects_what_the_columns_would_take(example_url, session_factory) -> None:
    await _load_example(example_url)
    _put(
        "id,sku,name,price,quantity,active,created_at\n"
        "1,W-1,ok,1.50,1,true,2027-01-01T02:00:00+02:00\n"
        "2,w 2,bad sku,1.50,1,true,2027-01-01\n"
        "3,W-3,owed,-1,1,true,2027-01-01\n"
    )
    result = await _run_import(example_url, settings=_EXAMPLE_TABLES, table="example_widgets")
    assert (result["rows_written"], result["rows_rejected"]) == (1, 2)
    async with session_factory() as session:
        created = await session.scalar(select(example_widgets.c.created_at))
    assert created.replace(tzinfo=dt.UTC) == dt.datetime(2027, 1, 1, tzinfo=dt.UTC)


# ── One way into and out of a column ──────────────────────────────────────────


async def _import_into(database: str, table: str, content: str, **params: Any) -> dict[str, Any]:
    _put(content)
    return await _run_import(database, settings=_for_table(table), table=table, **params)


def _is_sqlite(session_factory) -> bool:
    return session_factory.kw["bind"].dialect.name == "sqlite"


@pytest.mark.asyncio
async def test_a_row_refused_without_a_message_is_still_rejected(
    database, session_factory, make_table, memory_store
) -> None:
    await make_table("csv_t", "id INTEGER PRIMARY KEY")
    async with session_factory.kw["bind"].begin() as conn:
        if _is_sqlite(session_factory):
            await conn.exec_driver_sql(
                "CREATE TRIGGER csv_no BEFORE INSERT ON csv_t WHEN NEW.id = 2 "
                "BEGIN SELECT RAISE(ABORT, ''); END"
            )
        else:
            await conn.exec_driver_sql(
                "CREATE OR REPLACE FUNCTION csv_no() RETURNS trigger LANGUAGE plpgsql AS "
                "$$ BEGIN RAISE EXCEPTION ''; END $$"
            )
            await conn.exec_driver_sql(
                "CREATE TRIGGER csv_no BEFORE INSERT ON csv_t FOR EACH ROW "
                "WHEN (NEW.id = 2) EXECUTE FUNCTION csv_no()"
            )
    try:
        result = await _import_into(database, "csv_t", "id\n1\n2\n")
    finally:
        if not _is_sqlite(session_factory):
            async with session_factory.kw["bind"].begin() as conn:
                await conn.exec_driver_sql("DROP FUNCTION csv_no() CASCADE")
    assert (result["rows_written"], result["rows_rejected"]) == (1, 1)
    (_, rejected) = _rows(memory_store["/exports/w.csv.rejects.csv"].getvalue())
    assert rejected[0] == "2"
    assert not rejected[1].endswith(": ")


@pytest.mark.asyncio
async def test_every_exported_cell_works_as_a_filter(
    database, session_factory, make_table, memory_store
) -> None:
    sqlite_, blob = _is_sqlite(session_factory), "x'616263'"
    columns = {
        "data": ("BLOB", blob) if sqlite_ else ("bytea", "'abc'"),
        "at": ("TIMESTAMP", "'2027-01-01 19:41:03'"),
        "fine": ("TIMESTAMP", "'2027-01-01 19:41:03.25'"),
        "clock": ("TIME", "'12:30:00'"),
        "day": ("DATE", "'2027-01-01'"),
        "price": ("NUMERIC(10, 2)", "1.24"),
        "ratio": ("REAL", "0.1"),
        "ok": ("BOOLEAN", "TRUE"),
        "name": ("VARCHAR(5)", "'a b'"),
        **({} if sqlite_ else {"code": ("CHAR(4)", "'ab'"), "gap": ("interval", "'1 month'")}),
    }
    await make_table(
        "csv_t",
        "id INTEGER PRIMARY KEY, " + ", ".join(f"{n} {kind}" for n, (kind, _) in columns.items()),
        f"INSERT INTO csv_t VALUES (1, {', '.join(v for _, v in columns.values())})",
        "INSERT INTO csv_t (id) VALUES (2)",
    )
    settings = _settings(database, **_for_table("csv_t"))
    await _run(settings, table="csv_t", order_by=["id"])
    header, row, _ = _exported(memory_store)
    for name, cell in zip(header, row, strict=True):
        result = await _run(settings, table="csv_t", filters={name: cell})
        assert (name, result["rows"]) == (name, 1)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("column", "stored", "asked"),
    [
        ("NUMERIC(10, 2)", "1.24", 1.239),
        ("TIMESTAMP(0)", "'2027-01-01 12:00:00'", "2027-01-01T12:00:00.4"),
        ("TIMESTAMP", "'2027-01-01 12:00:00.000001'", "2027-01-01T12:00:00"),
        ("VARCHAR(2)", "'ab'", "abc"),
    ],
)
async def test_a_filter_does_not_match_a_value_that_is_only_close(
    database, make_table, column, stored, asked
) -> None:
    await make_table(
        "csv_t", f"id INTEGER PRIMARY KEY, v {column}", f"INSERT INTO csv_t VALUES (1, {stored})"
    )
    result = await _run(_settings(database, **_for_table("csv_t")), table="csv_t", filters={"v": asked})
    assert result["rows"] == 0


@pytest.mark.asyncio
async def test_a_database_url_that_cannot_be_used_leaves_no_heartbeat_running(monkeypatch) -> None:
    def _no_driver(url: str) -> None:
        raise ModuleNotFoundError("No module named 'asyncpg'")

    monkeypatch.setattr(csv_app, "build_sql_engine", _no_driver)
    before = asyncio.all_tasks()
    with pytest.raises(ModuleNotFoundError):
        await _run(_settings("sqlite+aiosqlite:///unused.db"))
    assert asyncio.all_tasks() == before


@pytest.mark.asyncio
async def test_a_number_sqlite_cannot_hold_exactly_is_rejected(database, session_factory, make_table) -> None:
    await make_table("csv_t", "id INTEGER PRIMARY KEY, n NUMERIC(25, 5)")
    content = "id,n\n1,0.1\n2,123456789012345.12345\n3,9223372036854775807\n4,9223372036854775809\n5,1.50\n"
    result = await _import_into(database, "csv_t", content)
    if _is_sqlite(session_factory):
        assert (result["rows_written"], result["rows_rejected"]) == (3, 2)
        assert await _query(session_factory, "SELECT id FROM csv_t ORDER BY id") == [(1,), (3,), (5,)]
    else:
        assert result["rows_written"] == 5


class _Blank(BaseModel):
    id: int
    sku: str | None

    @field_validator("sku")
    @classmethod
    def _not_applicable(cls, value: str | None) -> str | None:
        return None if value == "N/A" else value


@pytest.mark.asyncio
async def test_a_model_may_not_make_a_key_null(database, session_factory, make_table) -> None:
    await make_table("csv_t", "id INTEGER, sku VARCHAR(10) UNIQUE")
    csv_app.add_mapping(csv_app.CsvMapping(table="csv_t", model=_Blank))
    how = {"mode": "upsert", "key_columns": ["sku"]}
    result = await _import_into(database, "csv_t", "id,sku\n1,a\n2,N/A\n", **how)
    assert (result["rows_written"], result["rows_rejected"]) == (1, 1)
    assert await _query(session_factory, "SELECT id FROM csv_t") == [(1,)]


class _Documents(BaseModel):
    model_config = ConfigDict(serialize_by_alias=True)

    id: int
    data: bytes | None = Field(alias="Data")
    doc: str = Field(alias="Doc")


@pytest.mark.asyncio
async def test_a_model_sees_and_returns_what_a_column_holds(database, session_factory, make_table) -> None:
    blob, value = ("BLOB", "x'616263'") if _is_sqlite(session_factory) else ("bytea", "'abc'")
    await make_table(
        "csv_t",
        f"id INTEGER PRIMARY KEY, data {blob}, doc JSON",
        f"""INSERT INTO csv_t VALUES (1, {value}, '{{"a": [1, "b"]}}')""",
        """INSERT INTO csv_t VALUES (2, NULL, '"text"')""",
    )
    csv_app.add_mapping(csv_app.CsvMapping(table="csv_t", model=_Documents))
    sql = "SELECT id, data, CAST(doc AS TEXT) FROM csv_t ORDER BY id"
    before = await _query(session_factory, sql)
    await _run(_settings(database, **_for_table("csv_t")), table="csv_t")
    result = await _run_import(database, settings=_for_table("csv_t"), table="csv_t", mode="replace")
    assert result["rows_written"] == 2
    assert await _query(session_factory, sql) == before


class _OnlyText(BaseModel):
    id: int
    doc: str


class _Size(BaseModel):
    width: Decimal
    note: str = "none"


class _Parsed(BaseModel):
    id: int
    doc: Json[_Size] | None = Field(alias="Doc")


class _Unserialized(BaseModel):
    id: int
    doc: Any

    @field_validator("doc")
    @classmethod
    def _parse(cls, value: str) -> Any:
        return json.loads(value)


class _Serialized(_Unserialized):
    @field_serializer("doc")
    def _dump(self, value: Any) -> str:
        return json.dumps(value, sort_keys=True)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("model", "stored"),
    [
        (_Parsed, [(1, {"width": "1.50", "note": "none"}), (3, None)]),
        (_Serialized, [(1, {"width": "1.50"}), (2, {"height": 2})]),
        (_Unserialized, None),
    ],
)
async def test_a_model_may_parse_and_serialize_a_json_column(
    database, session_factory, make_table, model, stored
) -> None:
    await make_table("csv_t", "id INTEGER PRIMARY KEY, doc JSON")
    csv_app.add_mapping(csv_app.CsvMapping(table="csv_t", model=model))
    content = 'id,doc\n1,"{""width"": ""1.50""}"\n2,"{""height"": 2}"\n'
    if stored is None:
        with pytest.raises(ValueError, match="all 2 rows were rejected"):
            await _import_into(database, "csv_t", content)
        return
    await _import_into(database, "csv_t", content + ("3,\n" if model is _Parsed else ""))
    rows = await _query(session_factory, "SELECT id, CAST(doc AS TEXT) FROM csv_t ORDER BY id")
    assert [(i, doc and json.loads(doc)) for i, doc in rows] == stored


@pytest.mark.asyncio
@pytest.mark.parametrize("model", [None, _OnlyText])
async def test_a_json_cell_is_stored_to_the_letter(database, session_factory, make_table, model) -> None:
    doc = '{"x":0.12345678901234567890123,  "x": [1.0, 1e400]}'
    await make_table("csv_t", "id INTEGER PRIMARY KEY, doc JSON")
    out = io.StringIO()
    csv.writer(out).writerows([["id", "doc"], [1, doc]])
    if model:
        csv_app.add_mapping(csv_app.CsvMapping(table="csv_t", model=model))
    await _import_into(database, "csv_t", out.getvalue())
    assert await _query(session_factory, "SELECT CAST(doc AS TEXT) FROM csv_t") == [(doc,)]


@pytest.mark.asyncio
@pytest.mark.parametrize("how", [{"mode": "replace"}, {"mode": "upsert", "key_columns": ["id"]}])
async def test_a_table_with_a_generated_column_imports_its_own_export(
    database, session_factory, make_table, how
) -> None:
    await make_table(
        "csv_t",
        "id INTEGER PRIMARY KEY, n INTEGER, twice INTEGER GENERATED ALWAYS AS (n * 2) STORED",
        "INSERT INTO csv_t (id, n) VALUES (1, 5)",
    )
    exported = await _run(_settings(database, **_for_table("csv_t")), table="csv_t")
    assert exported["columns"] == ["id", "n", "twice"]
    result = await _run_import(database, settings=_for_table("csv_t"), table="csv_t", **how)
    assert result["rows_written"] == 1
    assert await _query(session_factory, "SELECT * FROM csv_t") == [(1, 5, 10)]


@pytest.mark.asyncio
async def test_an_identity_the_database_insists_on_giving_is_refused(
    postgres_only, database, session_factory, make_table
) -> None:
    await make_table("csv_t", "id INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY, n INTEGER")
    with pytest.raises(ValueError, match="gives column 'id' its values"):
        await _import_into(database, "csv_t", "id,n\n7,1\n")
    await _import_into(database, "csv_t", "id,n\n7,1\n", column_map={"id": None})
    assert await _query(session_factory, "SELECT * FROM csv_t") == [(1, 1)]


@pytest.mark.asyncio
async def test_only_a_sqlite_error_that_may_pass_is_retried(sqlite_errors) -> None:
    missing, locked = sqlite_errors
    assert (is_transient(missing), is_transient(locked)) == (False, True)


@pytest_asyncio.fixture
async def sqlite_errors(tmp_path):
    """SQLAlchemy's errors for a table that is not there, and for a locked file."""
    engine = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'e.db').as_posix()}", connect_args={"timeout": 0}
    )
    with contextlib.closing(sqlite3.connect(tmp_path / "e.db")) as other:
        other.execute("CREATE TABLE t (id INTEGER)")
        other.execute("BEGIN IMMEDIATE")
        errors = []
        for sql in ("INSERT INTO nope VALUES (1)", "INSERT INTO t VALUES (1)"):
            async with engine.connect() as conn:
                with pytest.raises(OperationalError) as caught:
                    await conn.exec_driver_sql(sql)
                errors.append(caught.value)
    await engine.dispose()
    return errors


# ── Values a driver or a declared type would change ──────────────────────────


@pytest.mark.asyncio
async def test_the_ends_of_time_survive_a_round_trip(
    postgres_only, database, session_factory, make_table, memory_store
) -> None:
    # asyncpg reads and writes Python's last and first dates as infinity and -infinity.
    await make_table(
        "csv_t",
        "id INTEGER PRIMARY KEY, d date, t timestamp, z timestamptz",
        "INSERT INTO csv_t VALUES (1, 'infinity', '-infinity', 'infinity')",
        "INSERT INTO csv_t VALUES (2, '9999-12-31', '9999-12-31 23:59:59.999999', '9999-12-31 23:59:59.999999+00')",
        "INSERT INTO csv_t VALUES (3, '0001-01-01', '0001-01-01', '0001-01-01 00:00+00')",
    )
    sql = "SELECT CAST(t AS TEXT) FROM csv_t AS t ORDER BY id"
    before = await _query(session_factory, sql)
    settings = _settings(database, **_for_table("csv_t"))
    await _run(settings, table="csv_t", order_by=["id"])
    header, first, second, _ = _exported(memory_store)
    assert (first[1:], second[1]) == (["infinity", "-infinity", "infinity"], "9999-12-31")
    result = await _run_import(database, settings=_for_table("csv_t"), table="csv_t", mode="replace")
    assert result["rows_written"] == 3
    assert await _query(session_factory, sql) == before
    for row in (first, second):
        for name, cell in zip(header[1:], row[1:], strict=True):
            assert (await _run(settings, table="csv_t", filters={name: cell}))["rows"] == 1


@pytest_asyncio.fixture
async def domains(postgres_only, session_factory):
    engine = session_factory.kw["bind"]
    drop = text("DROP DOMAIN IF EXISTS csv_inner, csv_outer, csv_moment CASCADE")
    async with engine.begin() as conn:
        await conn.execute(drop)
        await conn.execute(text("CREATE DOMAIN csv_inner AS varchar(5)"))
        await conn.execute(text("CREATE DOMAIN csv_outer AS csv_inner CHECK (VALUE <> 'no')"))
        await conn.execute(text("CREATE DOMAIN csv_moment AS timestamptz"))
    yield
    async with engine.begin() as conn:
        await conn.execute(drop)


@pytest.mark.asyncio
async def test_a_domain_is_as_strict_as_the_type_under_it(
    domains, database, session_factory, make_table
) -> None:
    await make_table("csv_t", "id INTEGER PRIMARY KEY, code csv_outer, codes csv_inner[], at csv_moment")
    content = (
        "id,code,codes,at\n1,abcdefgh,,\n2,no,,\n3,,{abcdefgh},\n4,,,2027-01-01T00:00:00\n"
        "5,abcde,{abcde},2027-01-01T00:00:00Z\n"
    )
    result = await _import_into(database, "csv_t", content)
    assert (result["rows_written"], result["rows_rejected"]) == (1, 4)
    assert await _query(session_factory, "SELECT id FROM csv_t") == [(5,)]
    settings = _settings(database, **_for_table("csv_t"))
    assert (await _run(settings, table="csv_t", filters={"code": "abcdefgh"}))["rows"] == 0
    assert (await _run(settings, table="csv_t", filters={"code": "abcde"}))["rows"] == 1


@pytest.mark.asyncio
async def test_a_replace_may_not_empty_tables_that_inherit(
    postgres_only, database, session_factory, make_table
) -> None:
    await make_table("csv_t", "id INTEGER")
    async with session_factory.kw["bind"].begin() as conn:
        await conn.execute(text("CREATE TABLE csv_heir () INHERITS (csv_t)"))
        await conn.execute(text("INSERT INTO csv_heir VALUES (1)"))
    try:
        with pytest.raises(ValueError, match="csv_heir"):
            await _import_into(database, "csv_t", "id\n2\n", mode="replace")
        assert await _query(session_factory, "SELECT id FROM csv_heir") == [(1,)]
    finally:
        async with session_factory.kw["bind"].begin() as conn:
            await conn.execute(text("DROP TABLE csv_heir"))


@pytest.mark.asyncio
async def test_a_replace_of_a_partitioned_table_is_allowed(
    postgres_only, database, session_factory, make_table
) -> None:
    await make_table("csv_t", "id INTEGER")
    async with session_factory.kw["bind"].begin() as conn:
        await conn.execute(text("DROP TABLE csv_t"))
        await conn.execute(text("CREATE TABLE csv_t (id INTEGER) PARTITION BY RANGE (id)"))
        await conn.execute(text("CREATE TABLE csv_part PARTITION OF csv_t DEFAULT"))
        await conn.execute(text("INSERT INTO csv_t VALUES (1)"))
    await _import_into(database, "csv_t", "id\n2\n", mode="replace")
    assert await _query(session_factory, "SELECT id FROM csv_t") == [(2,)]


class _Counted(BaseModel):
    id: int
    quantity: int

    @field_validator("quantity", mode="before")
    @classmethod
    def _none_is_zero(cls, value: str | None) -> Any:
        return 0 if value is None else value


@pytest.mark.asyncio
async def test_a_model_may_fill_in_an_empty_cell(database, session_factory, make_table) -> None:
    await make_table("csv_t", "id INTEGER PRIMARY KEY, quantity INTEGER NOT NULL")
    csv_app.add_mapping(csv_app.CsvMapping(table="csv_t", model=_Counted))
    result = await _import_into(database, "csv_t", "id,quantity\n4,\n")
    assert result["rows_written"] == 1
    assert await _query(session_factory, "SELECT * FROM csv_t") == [(4, 0)]


@pytest.mark.asyncio
@pytest.mark.parametrize("how", [{}, {"mode": "upsert", "key_columns": ["id"]}])
async def test_any_column_name_can_be_imported(database, session_factory, make_table, how) -> None:
    await make_table(
        "csv_t", 'id INTEGER PRIMARY KEY, v0 INTEGER, v1 INTEGER, v_0 INTEGER, "a b:(%s)" INTEGER'
    )
    await _import_into(database, "csv_t", "id,v1,a b:(%s)\n1,2,3\n", **how)
    assert await _query(session_factory, "SELECT * FROM csv_t") == [(1, None, 2, None, 3)]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("kind", "value"), [("BLOB", "'abcd'"), ("BLOB", "5"), ("TEXT", "x'616263'")], ids=["text", "int", "blob"]
)
async def test_a_sqlite_value_an_import_would_misread_is_not_exported(
    database, session_factory, make_table, memory_store, kind, value
) -> None:
    if not _is_sqlite(session_factory):
        pytest.skip("only SQLite lets a column hold another type")
    await make_table("csv_t", f"id INTEGER PRIMARY KEY, v {kind}", f"INSERT INTO csv_t VALUES (1, {value})")
    with pytest.raises(ValueError, match="'v'"):
        await _run(_settings(database, **_for_table("csv_t")), table="csv_t")
    assert memory_store == {}


@pytest.mark.asyncio
async def test_json_filters(database, session_factory, make_table) -> None:
    docs = ['{"a":1, "b": "\u00e9"}', '"text"', '"5"', "5", "null", "[1,  2]"]
    await make_table(
        "csv_t",
        "id INTEGER PRIMARY KEY, doc JSON",
        *(f"INSERT INTO csv_t VALUES ({i}, '{doc}')" for i, doc in enumerate(docs)),
    )
    settings = _settings(database, **_for_table("csv_t"))

    async def _count(value: Any) -> int:
        return (await _run(settings, table="csv_t", filters={"doc": value}))["rows"]

    for doc in docs:
        assert (doc, await _count(doc)) == (doc, 1)
    assert await _count('{"a": 1, "b": "\u00e9"}') == 0  # another text, if the same document
    for value in (5, {"a": 1}):
        with pytest.raises(ValueError, match="needs the text of a JSON document"):
            await _count(value)


@pytest.mark.asyncio
@pytest.mark.parametrize(("kind", "good", "bad"), [("tsvector", "a", "'abc"), ("jsonpath", "$.a", "$.")])
async def test_a_value_with_a_syntax_of_its_own_costs_only_its_row(
    postgres_only, database, make_table, kind, good, bad
) -> None:
    await make_table("csv_t", f"id INTEGER PRIMARY KEY, v {kind}")
    result = await _import_into(database, "csv_t", f"id,v\n1,{good}\n2,{bad}\n")
    assert (result["rows_written"], result["rows_rejected"]) == (1, 1)


@pytest.mark.asyncio
async def test_a_time_off_the_calendar_costs_only_its_row(example_url) -> None:
    await _load_example(example_url)
    _put(
        "id,sku,name,price,quantity,active,created_at\n"
        "1,W-1,ok,1.50,1,true,2027-01-01T00:00:00Z\n"
        "2,W-2,late,1.50,1,true,9999-12-31T23:59:59-05:00\n"
    )
    result = await _run_import(example_url, settings=_EXAMPLE_TABLES, table="example_widgets")
    assert (result["rows_written"], result["rows_rejected"]) == (1, 1)


@pytest.mark.asyncio
async def test_a_stopped_insert_does_not_name_a_rejects_file_it_lacks(
    database, widgets, memory_store, monkeypatch
) -> None:
    _put("id\n4\n5\n")
    _fail_on_batch(monkeypatch, 2)
    with pytest.raises(InterruptedImportError, match="stopped with 1 rows.* none had been rejected"):
        await _run_import(database, settings={"batch_size": 1})
    assert list(memory_store) == ["/exports/w.csv"]


@pytest.mark.asyncio
async def test_a_rejects_file_that_cannot_be_published_is_discarded_and_reported(
    database, widgets, object_store, monkeypatch, caplog
) -> None:
    object_store.objects["bucket/x/w.csv"] = b"id\n4\nx\n"
    attempts = []

    def _fail(self: PendingFile) -> None:
        attempts.append(self)
        raise OSError("the bucket is gone")

    monkeypatch.setattr(_Upload, "_upload_chunk", lambda self, final=False: _fail(self) if final else True)
    with pytest.raises(InterruptedImportError, match="1 rejected so far could not be saved"):
        await _run_import(database, settings={"storage_url": "s3://bucket/x"})
    assert await widgets() == [1, 2, 3, 4]
    assert object_store.discarded == ["bucket/x/w.csv.rejects.csv"]
    assert "Could not publish the rows rejected" in caplog.text


# ── Text PostgreSQL reads better than Python, and rows that fail late ─────────


@pytest.mark.asyncio
async def test_every_postgres_time_survives_a_round_trip(
    postgres_only, database, session_factory, make_table, memory_store
) -> None:
    await make_table(
        "csv_t",
        "id INTEGER PRIMARY KEY, c time, cz timetz, d date, t timestamp, z timestamptz",
        "INSERT INTO csv_t VALUES (1, '24:00', '12:30+00', '20000-01-31', '20000-01-31 00:00', '20000-01-31 00:00+00')",
        "INSERT INTO csv_t VALUES (2, '00:00', '12:30:01.5-05:30', '0044-03-15 BC', '0044-03-15 12:00 BC', "
        "'0044-03-15 12:00+00 BC')",
    )
    sql = "SELECT CAST(t AS TEXT) FROM csv_t AS t ORDER BY id"
    before = await _query(session_factory, sql)
    settings = _settings(database, **_for_table("csv_t"))
    await _run(settings, table="csv_t", order_by=["id"])
    header, *rows = _exported(memory_store)
    assert rows[0][2] == "12:30:00+00:00"
    result = await _run_import(database, settings=_for_table("csv_t"), table="csv_t", mode="replace")
    assert result["rows_written"] == 2
    assert await _query(session_factory, sql) == before
    for row in rows:
        for name, cell in zip(header[1:], row[1:], strict=True):
            found = await _run(settings, table="csv_t", filters={name: cell})
            assert (name, cell, found["rows"]) == (name, cell, 1)


@pytest.mark.asyncio
@pytest.mark.parametrize("cell", ["now", "tomorrow", "01/02/2027", "Jan 2 2027", "2027-02-30", "20270102"])
async def test_only_iso_dates_are_dates(types_table, cell) -> None:
    # PostgreSQL would read most of these, some of them by its DateStyle.
    url = types_table.url.render_as_string(hide_password=False)
    _put(f"id,name,day\n1,a,{cell}\n2,b,2027-01-01\n")
    result = await _run_import(url, settings=_for_table("csv_types"), table="csv_types")
    assert (result["rows_written"], result["rows_rejected"]) == (1, 1)


@pytest.mark.asyncio
async def test_rejected_rows_are_not_called_saved_after_a_failed_write(
    database, widgets, memory_store, monkeypatch
) -> None:
    file_type, writes = type(MemoryFileSystem().open("/scratch", "wb")), []
    memory_store.clear()
    write = file_type.write

    def _full(self: Any, data: bytes) -> int:
        writes.append(data)
        if len(writes) == 2:
            raise OSError("no space left")
        return write(self, data)

    _put("id\n4\nx\ny\n")
    monkeypatch.setattr(file_type, "write", _full)
    with pytest.raises(InterruptedImportError, match="the 2 rejected so far could not be saved"):
        await _run_import(database, settings={"batch_size": 1})
    assert await widgets() == [1, 2, 3, 4]
    assert list(memory_store) == ["/exports/w.csv"]


@pytest.mark.asyncio
@pytest.mark.parametrize("how", [{}, {"atomic": True}, {"mode": "replace"}])
async def test_a_deferred_constraint_costs_only_its_row(
    postgres_only, database, session_factory, make_table, memory_store, how
) -> None:
    await make_table("csv_parent", "id INTEGER PRIMARY KEY", "INSERT INTO csv_parent VALUES (1)")
    await make_table(
        "csv_t", "id INTEGER, p INTEGER REFERENCES csv_parent (id) DEFERRABLE INITIALLY DEFERRED"
    )
    result = await _import_into(database, "csv_t", "id,p\n1,1\n2,9\n3,1\n", **how)
    assert (result["rows_written"], result["rows_rejected"]) == (2, 1)
    assert await _query(session_factory, "SELECT id FROM csv_t ORDER BY id") == [(1,), (3,)]


@pytest.mark.asyncio
@pytest.mark.parametrize(("how", "size"), [({}, 10), ({"atomic": True}, 1), ({"mode": "replace"}, 1)])
async def test_rows_may_still_refer_to_later_rows(postgres_only, database, make_table, how, size) -> None:
    await make_table(
        "csv_t", "id INTEGER PRIMARY KEY, p INTEGER REFERENCES csv_t DEFERRABLE INITIALLY DEFERRED"
    )
    _put("id,p\n1,2\n2,\n")
    settings = {**_for_table("csv_t"), "batch_size": size}
    result = await _run_import(database, settings=settings, table="csv_t", **how)
    assert result["rows_written"] == 2


@pytest.mark.asyncio
async def test_a_replace_may_restore_rows_others_refer_to(postgres_only, database, make_table) -> None:
    await make_table("csv_t", "id INTEGER PRIMARY KEY", "INSERT INTO csv_t VALUES (1), (2)")
    await make_table(
        "csv_child",
        "p INTEGER REFERENCES csv_t DEFERRABLE INITIALLY DEFERRED",
        "INSERT INTO csv_child VALUES (2)",
    )
    _put("id\n1\n2\n")
    settings = {**_for_table("csv_t"), "batch_size": 1}
    assert (await _run_import(database, settings=settings, table="csv_t", mode="replace"))[
        "rows_written"
    ] == 2


@pytest.mark.asyncio
async def test_a_number_outside_a_floats_range_is_rejected(types_table, session_factory) -> None:
    url = types_table.url.render_as_string(hide_password=False)
    _put("id,name,ratio\n1,a,1e400\n2,b,-1e-400\n3,c,0e5\n4,d,-inf\n5,e,1e-5\n")
    result = await _run_import(url, settings=_for_table("csv_types"), table="csv_types")
    assert result["rows_rejected"] == 2
    assert await _query(session_factory, "SELECT id FROM csv_types ORDER BY id") == [(3,), (4,), (5,)]


@pytest.mark.asyncio
async def test_a_document_postgres_finds_nested_too_deeply_costs_only_its_row(
    postgres_only, database, make_table
) -> None:
    await make_table("csv_t", "id INTEGER PRIMARY KEY, doc JSON")
    result = await _import_into(database, "csv_t", f"id,doc\n1,{'[' * 50_000}{']' * 50_000}\n2,[]\n")
    assert (result["rows_written"], result["rows_rejected"]) == (1, 1)


@pytest.mark.asyncio
@pytest.mark.parametrize("qualify", ["mapping", "task"])
async def test_a_mapping_applies_however_its_table_is_spelled(
    database, session_factory, widgets, qualify
) -> None:
    bare = "csv_widgets"
    full = f"{'main' if _is_sqlite(session_factory) else 'public'}.{bare}"
    mapped, asked = (full, bare) if qualify == "mapping" else (bare, full)
    csv_app.add_mapping(csv_app.CsvMapping(table=mapped, model=_Loud))
    result = await _import_into(database, asked, "id,sku\n4,rude\n5,a\n")
    assert (result["rows_written"], result["rows_rejected"]) == (1, 1)


@pytest.mark.asyncio
async def test_two_mappings_for_one_table_are_refused(database, session_factory, widgets) -> None:
    schema = "main" if _is_sqlite(session_factory) else "public"
    csv_app.add_mapping(csv_app.CsvMapping(table="csv_widgets", model=_Loud))
    csv_app.add_mapping(csv_app.CsvMapping(table=f"{schema}.csv_widgets", model=_Timed))
    with pytest.raises(ValueError, match="more than one CsvMapping"):
        await _import_into(database, "csv_widgets", "id\n4\n")


# ── What a write depends on and what else it changes ─────────────────────────


@pytest.mark.asyncio
@pytest.mark.parametrize("cell", ["20270101", "0", "1.5"])
async def test_a_number_is_not_a_date_for_a_model_either(example_url, cell) -> None:
    await _load_example(example_url)
    _put(
        "id,sku,name,price,quantity,active,created_at\n"
        f"1,W-1,ok,1.50,1,true,{cell}\n2,W-2,ok,1.50,1,true,2027-01-01T00:00:00Z\n"
    )
    result = await _run_import(example_url, settings=_EXAMPLE_TABLES, table="example_widgets")
    assert (result["rows_written"], result["rows_rejected"]) == (1, 1)


class _Ratio(BaseModel):
    id: int
    ratio: float


@pytest.mark.asyncio
async def test_a_model_does_not_hide_a_number_out_of_range(database, make_table) -> None:
    await make_table("csv_t", "id INTEGER PRIMARY KEY, ratio FLOAT")
    csv_app.add_mapping(csv_app.CsvMapping(table="csv_t", model=_Ratio))
    result = await _import_into(database, "csv_t", "id,ratio\n1,1e400\n2,1e5\n3,inf\n")
    assert (result["rows_written"], result["rows_rejected"]) == (2, 1)


_SELF = "id INTEGER PRIMARY KEY, p INTEGER REFERENCES csv_t DEFERRABLE INITIALLY {}"


@pytest.mark.asyncio
@pytest.mark.parametrize("initially", ["IMMEDIATE", "DEFERRED"])
@pytest.mark.parametrize(
    ("how", "size"), [({}, 10), ({"atomic": True}, 10), ({"atomic": True}, 1), ({"mode": "replace"}, 1)]
)
@pytest.mark.parametrize(
    ("rows", "ids"),
    [
        ("1,2\n2,\n", [1, 2]),
        ("1,2\n2,\n2,\n", [1, 2]),  # the duplicate must not cost row 1 its place
        ("1,2\n2,1\n2,1\n", [1, 2]),  # nor a pair that refers to each other
    ],
    ids=["valid", "a-duplicate", "a-cycle"],
)
async def test_a_bad_row_does_not_cost_one_that_refers_to_a_later_row(
    postgres_only, database, session_factory, make_table, initially, how, size, rows, ids
) -> None:
    await make_table("csv_t", _SELF.format(initially))
    _put(f"id,p\n{rows}")
    settings = {**_for_table("csv_t"), "batch_size": size}
    result = await _run_import(database, settings=settings, table="csv_t", **how)
    assert result["rows_rejected"] == rows.count("\n") - len(ids)
    assert await _query(session_factory, "SELECT id FROM csv_t ORDER BY id") == [(i,) for i in ids]


@pytest.mark.asyncio
async def test_a_broken_reference_within_the_table_costs_only_the_rows_that_need_it(
    postgres_only, database, session_factory, make_table, memory_store
) -> None:
    await make_table("csv_t", _SELF.format("DEFERRED"))
    # 1 to 40 each refer to the next, 40 to a row that is not there; 41 to 80 likewise, but 80 is whole.
    lines = [f"{i},{i + 1 if i not in (40, 80) else ('99' if i == 40 else '')}" for i in range(1, 81)]
    result = await _import_into(database, "csv_t", "id,p\n" + "\n".join(lines) + "\n")
    assert (result["rows_written"], result["rows_rejected"]) == (40, 40)
    assert await _query(session_factory, "SELECT min(id), count(*) FROM csv_t") == [(41, 40)]
    rejected = _rows(memory_store["/exports/w.csv.rejects.csv"].getvalue())[1:]
    assert [int(row[0]) for row in rejected] == list(range(1, 41))


@pytest.mark.asyncio
async def test_a_lone_row_is_written_without_reading_its_key_back(
    postgres_only, database, session_factory, make_table
) -> None:
    # asyncpg cannot read this date, and a role may be allowed to insert but not to select.
    await make_table("csv_t", "day DATE PRIMARY KEY")
    await _import_into(database, "csv_t", "day\n10000-01-01\n")
    how = {"mode": "upsert", "key_columns": ["day"]}
    await _import_into(database, "csv_t", "day\n10000-01-02\n", **how)
    assert await _query(session_factory, "SELECT count(*) FROM csv_t") == [(2,)]


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["UUID", "STRING", "BITARRAY(8)", "TIMESTAMP WITH TIME ZONE"])
async def test_a_sqlite_column_of_an_unknown_type_is_refused_unless_left_out(
    database, session_factory, make_table, kind
) -> None:
    if not _is_sqlite(session_factory):
        pytest.skip("only SQLite takes any word for a type")
    await make_table("csv_t", f"id INTEGER PRIMARY KEY, v {kind}", "INSERT INTO csv_t VALUES (1, 'x')")
    settings = _settings(database, **_for_table("csv_t"))
    refusal = re.escape(f"column 'v' is declared {kind}")
    with pytest.raises(ValueError, match=refusal):
        await _run(settings, table="csv_t")
    with pytest.raises(ValueError, match=refusal):
        await _import_into(database, "csv_t", "id,v\n2,y\n")
    assert await _query(session_factory, "SELECT count(*) FROM csv_t") == [(1,)]
    assert (await _run(settings, table="csv_t", columns=["id"]))["rows"] == 1
    assert (await _import_into(database, "csv_t", "id\n2\n"))["rows_written"] == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["MONEY", "NUMBER(10, 2)"])
async def test_sqlite_names_for_a_decimal_survive_a_round_trip(
    database, session_factory, make_table, kind
) -> None:
    if not _is_sqlite(session_factory):
        pytest.skip("only SQLite takes any word for a type")
    await make_table("csv_t", f"id INTEGER PRIMARY KEY, v {kind}", "INSERT INTO csv_t VALUES (1, '1.5')")
    sql = "SELECT v, typeof(v) FROM csv_t"
    before = await _query(session_factory, sql)
    settings = _settings(database, **_for_table("csv_t"))
    assert (await _run(settings, table="csv_t", filters={"v": "1.5"}))["rows"] == 1
    result = await _run_import(database, settings=_for_table("csv_t"), table="csv_t", mode="replace")
    assert result["rows_written"] == 1
    assert await _query(session_factory, sql) == before


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("kind", "value"),
    [
        ("FLOAT(10,2)", 1.234e-12),
        ("DOUBLE(10,2)", 1.23456789012345),
        ("REAL(10,2)", 1.23456789012345),
        ("DATETIME(6)", "2027-01-01 10:00:00.500000"),
        ("TIMESTAMP(3)", "2027-01-01 10:00:00.500000"),
        ("TIME(6)", "10:00:00.500000"),
    ],
)
async def test_arguments_of_a_sqlite_type_change_nothing(
    database, session_factory, make_table, kind, value
) -> None:
    if not _is_sqlite(session_factory):
        pytest.skip("SQLite ignores the arguments, and SQLAlchemy misreads them")
    await make_table("csv_t", f"id INTEGER PRIMARY KEY, v {kind}", f"INSERT INTO csv_t VALUES (1, {value!r})")
    settings = _settings(database, **_for_table("csv_t"))
    await _run(settings, table="csv_t")
    cell = _rows(MemoryFileSystem.store["/exports/w.csv"].getvalue())[1][1]
    assert (await _run(settings, table="csv_t", filters={"v": cell}))["rows"] == 1
    result = await _run_import(database, settings=_for_table("csv_t"), table="csv_t", mode="replace")
    assert result["rows_written"] == 1
    assert await _query(session_factory, "SELECT v FROM csv_t") == [(value,)]


@pytest.mark.asyncio
async def test_a_number_sqlite_would_rewrite_in_a_json_column_is_rejected(
    database, session_factory, make_table
) -> None:
    await make_table("csv_t", "id INTEGER PRIMARY KEY, j JSON")
    good = ["7", "1.5", "1e+20", '"12345678901234567890"']
    bad = ["1.0", "12345678901234567890", "0.12345678901234567891", "1e400", "1e99999999999999999999"]
    if not _is_sqlite(session_factory):
        good, bad = good + bad, ["NaN"]
    out = io.StringIO()
    csv.writer(out).writerows([["id", "j"], *enumerate([*good, *bad])])
    result = await _import_into(database, "csv_t", out.getvalue())
    assert (result["rows_written"], result["rows_rejected"]) == (len(good), len(bad))
    settings = _settings(database, **_for_table("csv_t"))
    await _run(settings, table="csv_t", path="out.csv", order_by=["id"])
    cells = [row[1] for row in _rows(MemoryFileSystem.store["/exports/out.csv"].getvalue())[1:]]
    assert cells == good
    for cell in cells:
        assert (await _run(settings, table="csv_t", filters={"j": cell}))["rows"] == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("kind", "value", "cell"),
    [
        ("BOOLEAN", 0, "false"),
        ("BOOLEAN", 1, "true"),
        ("BOOLEAN", "f", "false"),
        ("BOOLEAN", "False", "false"),
        ("BOOLEAN", "yes", "true"),
        ("BOOLEAN", "maybe", None),
        ("BOOLEAN", 2, None),
        ("DATETIME", "2027-01-01 10:00:00.1234560", "2027-01-01T10:00:00.123456"),
        ("DATETIME", "2027-01-01 10:00:00.1234567", None),
        ("DATETIME", 5, None),
        ("TIME", "10:00:00.1234567", None),
        ("DATE", "2027-01-01 10:00:00", None),
    ],
)
async def test_a_sqlite_value_is_exported_as_it_is_or_refused(
    database, session_factory, make_table, memory_store, kind, value, cell
) -> None:
    if not _is_sqlite(session_factory):
        pytest.skip("only SQLite lets a column hold another type")
    await make_table("csv_t", f"v {kind}", f"INSERT INTO csv_t VALUES ({value!r})")
    settings = _settings(database, **_for_table("csv_t"))
    if cell is None:
        with pytest.raises(ValueError, match="column 'v'"):
            await _run(settings, table="csv_t")
    else:
        await _run(settings, table="csv_t")
        assert _exported(memory_store) == [["v"], [cell]]
        assert (await _run(settings, table="csv_t", filters={"v": cell}))["rows"] == 1


@pytest.mark.asyncio
async def test_the_words_for_a_boolean_are_stored_and_matched_as_booleans(
    database, session_factory, make_table
) -> None:
    from jobbers.contrib.csv.codecs import BooleanCodec

    words = [(w, truth) for truth, known in BooleanCodec.WORDS.items() for w in (*known, known[2].upper())]
    await make_table("csv_t", "id INTEGER PRIMARY KEY, b BOOLEAN")
    content = "id,b\n" + "".join(f"{i},{word}\n" for i, (word, _) in enumerate(words)) + "98,2\n99,maybe\n"
    result = await _import_into(database, "csv_t", content)
    assert (result["rows_written"], result["rows_rejected"]) == (len(words), 2)
    stored = await _query(session_factory, "SELECT b FROM csv_t ORDER BY id")
    assert stored == [(truth,) for _, truth in words]
    if _is_sqlite(session_factory):  # where others may have stored the words themselves
        async with session_factory.kw["bind"].begin() as conn:
            for i, (word, _) in enumerate(words):
                await conn.execute(text("UPDATE csv_t SET b = :word WHERE id = :i"), {"word": word, "i": i})
    settings = _settings(database, **_for_table("csv_t"))
    for asked in (False, True, 0, 1, "F", "yes"):
        rows = (await _run(settings, table="csv_t", filters={"b": asked}))["rows"]
        assert (asked, rows) == (asked, len(words) // 2)


class _At(BaseModel):
    at: dt.datetime | str


@pytest.mark.asyncio
@pytest.mark.parametrize("model", [None, _At])
async def test_a_time_finer_than_a_microsecond_is_refused(
    database, session_factory, make_table, model
) -> None:
    await make_table("csv_t", "at TIMESTAMP")
    if model:
        csv_app.add_mapping(csv_app.CsvMapping(table="csv_t", model=model))
    content = "at\n2027-01-01T10:00:00.1234569\n2027-01-01T10:00:00.1234560\n"
    result = await _import_into(database, "csv_t", content)
    assert (result["rows_written"], result["rows_rejected"]) == (1, 1)
    settings = _settings(database, **_for_table("csv_t"))
    with pytest.raises(ValueError, match="microsecond"):
        await _run(settings, table="csv_t", filters={"at": "2027-01-01T10:00:00.1234561"})


@pytest.mark.asyncio
async def test_a_model_may_take_an_infinite_time(
    postgres_only, database, session_factory, make_table
) -> None:
    await make_table("csv_t", "at TIMESTAMP")
    csv_app.add_mapping(csv_app.CsvMapping(table="csv_t", model=_At))
    await _import_into(database, "csv_t", "at\ninfinity\n-infinity\n")
    stored = await _query(session_factory, "SELECT CAST(at AS TEXT) FROM csv_t ORDER BY at")
    assert stored == [("-infinity",), ("infinity",)]


@pytest.mark.asyncio
@pytest.mark.parametrize("model", [False, True])
async def test_an_empty_text_key_is_a_key(database, session_factory, make_table, model) -> None:
    class _Row(BaseModel):
        a: str
        b: str

    await make_table(
        "csv_t", "a TEXT NOT NULL, b TEXT NOT NULL, PRIMARY KEY (a, b)", "INSERT INTO csv_t VALUES ('x', '')"
    )
    if model:
        csv_app.add_mapping(csv_app.CsvMapping(table="csv_t", model=_Row))
    await _run(_settings(database, **_for_table("csv_t")), table="csv_t")
    how = {"mode": "upsert", "key_columns": ["a", "b"]}
    result = await _run_import(database, settings=_for_table("csv_t"), table="csv_t", **how)
    assert (result["rows_written"], result["rows_rejected"]) == (1, 0)
    assert await _query(session_factory, "SELECT a, b FROM csv_t") == [("x", "")]


@pytest.mark.asyncio
async def test_a_view_may_be_exported_but_not_replaced(database, session_factory, make_table) -> None:
    await make_table("csv_b", "id INTEGER PRIMARY KEY", "INSERT INTO csv_b VALUES (1)")
    await make_table(
        "csv_k", "b INTEGER REFERENCES csv_b (id) ON DELETE CASCADE", "INSERT INTO csv_k VALUES (1)"
    )
    engine = session_factory.kw["bind"]
    async with engine.begin() as conn:
        await conn.exec_driver_sql("CREATE VIEW csv_v AS SELECT * FROM csv_b")
    try:
        assert (await _run(_settings(database, **_for_table("csv_v")), table="csv_v"))["rows"] == 1
        with pytest.raises(ValueError, match="is not a table"):
            await _run_import(database, settings=_for_table("csv_v"), table="csv_v", mode="replace")
        assert await _query(session_factory, "SELECT count(*) FROM csv_k") == [(1,)]
    finally:
        async with engine.begin() as conn:
            await conn.exec_driver_sql("DROP VIEW csv_v")


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["insert", "upsert"])
@pytest.mark.parametrize(
    ("lines", "stored", "rejected"),
    [
        # The newer line for a key is the one an upsert keeps, whatever the older one waits for.
        ("1,3,old 1,,new 3,,x 4,99,y", {"upsert": [(1, None, "new"), (3, None, "x")]}, 1),
        ("1,2,a 2,1,b 3,99,c", [(1, 2, "a"), (2, 1, "b")], 1),
        ("1,2,a 2,3,b 3,1,c 4,3,d 5,6,e 6,7,f 7,5,g 8,98,h 9,8,i", 7, 2),
        # Rows that need a refused one go with it; the one it needs does not.
        ("5,4,a 4,99,b 6,5,c 7,,d 8,7,e", [(7, None, "d"), (8, 7, "e")], 3),
        ("1,1,a 2,99,b", [(1, 1, "a")], 1),
    ],
)
async def test_only_rows_whose_reference_is_missing_are_rejected(
    postgres_only, database, session_factory, make_table, mode, lines, stored, rejected
) -> None:
    await make_table("csv_t", _SELF.format("IMMEDIATE") + ", v TEXT")
    if isinstance(stored, dict):
        if mode not in stored:
            pytest.skip("about rows an upsert updates")
        stored = stored[mode]
    how = {"mode": mode, **({"key_columns": ["id"]} if mode == "upsert" else {})}
    result = await _import_into(database, "csv_t", "id,p,v\n" + lines.replace(" ", "\n") + "\n", **how)
    rows = await _query(session_factory, "SELECT id, p, v FROM csv_t ORDER BY id")
    assert (len(rows) if isinstance(stored, int) else rows) == stored
    assert result["rows_rejected"] == rejected


def test_rows_are_grouped_only_with_those_that_need_each_other() -> None:
    from jobbers.contrib.csv.references import in_order

    chance = random.Random(1)
    for _ in range(300):
        size = chance.randint(1, 9)
        rows = [{"id": i, "p": chance.choice([None, *range(size + 1)])} for i in range(size)]
        reach = {i: {rows[i]["p"]} & set(range(size)) for i in range(size)}
        for _ in range(size):
            reach = {i: to.union(*(reach[j] for j in to)) for i, to in reach.items()}
        groups = in_order(rows, [(("p", "id"),)])
        place = {i: n for n, group in enumerate(groups) for i in group}
        assert sorted(place) == list(range(size)) == sorted(i for group in groups for i in group)
        for i in range(size):
            assert all(place[j] <= place[i] for j in reach[i])
            assert all(
                (place[i] == place[j]) == (j in reach[i] and i in reach[j]) for j in range(size) if j != i
            )


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ['"char"', "name", "name[]"])
async def test_a_postgres_type_that_cuts_its_text_is_refused(
    postgres_only, database, make_table, kind
) -> None:
    await make_table("csv_t", f"id INTEGER PRIMARY KEY, v {kind}")
    with pytest.raises(ValueError, match="column 'v'.* cuts"):
        await _import_into(database, "csv_t", "id,v\n1,abc\n")
    settings = _settings(database, **_for_table("csv_t"))
    with pytest.raises(ValueError, match="column 'v'.* cuts"):
        await _run(settings, table="csv_t", filters={"v": "abc"})


@pytest.mark.asyncio
@pytest.mark.parametrize("target", ["csv_t", "csv_t_1"])
async def test_a_partitioned_table_may_refer_to_itself(
    postgres_only, database, session_factory, make_table, target
) -> None:
    async with session_factory.kw["bind"].begin() as conn:
        await conn.exec_driver_sql("DROP TABLE IF EXISTS csv_t")
        await conn.exec_driver_sql(
            "CREATE TABLE csv_t (id INTEGER PRIMARY KEY, p INTEGER REFERENCES csv_t "
            "ON DELETE CASCADE ON UPDATE CASCADE DEFERRABLE) PARTITION BY RANGE (id)"
        )
        await conn.exec_driver_sql("CREATE TABLE csv_t_1 PARTITION OF csv_t FOR VALUES FROM (0) TO (100)")
    try:
        how = {"mode": "upsert", "key_columns": ["id"]}
        result = await _import_into(database, target, "id,p\n1,2\n2,\n3,99\n", **how)
        assert (result["rows_written"], result["rows_rejected"]) == (2, 1)
        if target == "csv_t":
            await _import_into(database, target, "id,p\n4,5\n5,\n", mode="replace")
            assert await _query(session_factory, "SELECT id FROM csv_t ORDER BY id") == [(4,), (5,)]
        else:  # the other partitions' rows are not its own
            with pytest.raises(ValueError, match="csv_t would delete or change"):
                await _import_into(database, target, "id,p\n4,5\n5,\n", mode="replace")
    finally:
        async with session_factory.kw["bind"].begin() as conn:
            await conn.exec_driver_sql("DROP TABLE csv_t")


@pytest.mark.asyncio
@pytest.mark.parametrize("action", ["CASCADE", "SET NULL", None])
@pytest.mark.parametrize("target", ["sku", "id"])
async def test_an_upsert_may_not_change_other_tables(
    database, session_factory, make_table, action, target
) -> None:
    kind, value, new = ("INTEGER", 1, 2) if target == "id" else ("VARCHAR(9)", "'A'", "B")
    await make_table(
        "csv_parent",
        "id INTEGER PRIMARY KEY, sku VARCHAR(9) UNIQUE",
        "INSERT INTO csv_parent VALUES (1, 'A')",
    )
    on_update = f"ON UPDATE {action}" if action else ""
    await make_table(
        "csv_child",
        f"r {kind} REFERENCES csv_parent ({target}) {on_update}",
        *([f"INSERT INTO csv_child VALUES ({value})"] if action else []),
    )
    key = "id" if target == "sku" else "sku"
    content = "id,sku\n1,B\n" if target == "sku" else "id,sku\n2,A\n"
    upsert = _import_into(database, "csv_parent", content, mode="upsert", key_columns=[key])
    if action is None:
        assert (await upsert)["rows_written"] == 1
        assert await _query(session_factory, f"SELECT {target} FROM csv_parent") == [(new,)]
        return
    with pytest.raises(ValueError, match="foreign keys of csv_child"):
        await upsert
    # The column they refer to may still be the key (id) or left out (sku).
    how = {"mode": "upsert", "key_columns": ["id"], "column_map": {"sku": None}}
    assert (await _import_into(database, "csv_parent", "id,sku\n1,A\n", **how))["rows_written"] == 1


# ── With the email app ────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_the_documented_dag_exports_then_emails(example_url, state_manager_sql, memory_store) -> None:
    received: list[Any] = []

    class _Inbox:
        async def handle_DATA(self, server, session, envelope):
            received.append(envelope)
            return "250 OK"

    doc = (Path(__file__).parents[2] / "docs" / "csv-app.md").read_text(encoding="utf-8")
    section = doc.split("## Exporting, then emailing\n")[1]
    diagram = section.split("```mermaid\n")[1].split("```")[0]
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    smtp = Controller(_Inbox(), hostname="127.0.0.1", port=port, server_hostname="smtp.test")
    smtp.start()
    try:
        await _load_example(
            example_url,
            "email",
            JOBBERS_APP_EMAIL__SMTP_HOST="127.0.0.1",
            JOBBERS_APP_EMAIL__SMTP_PORT=str(port),
            JOBBERS_APP_EMAIL__SECURITY="none",
            JOBBERS_APP_EMAIL__DEFAULT_FROM="jobs@example.com",
            JOBBERS_APP_EMAIL__LOCAL_HOSTNAME="client.test",
        )
        sm = state_manager_sql
        for queue in ("csv", "email"):
            await sm.save_queue_config(QueueConfig(name=queue))
        run_id, _ = await sm.submit_dag(*parse_mermaid_dag(diagram), name="export then email")
        ran = []
        while task := await sm.task_submit.get_next_task(["csv", "email"]):
            ran.append((task.name, task.queue))
            if task.name == "email.send":
                assert list(memory_store) == ["/exports/widgets.csv"]  # the file is there first
            await TaskProcessor(sm).run(task)
    finally:
        smtp.stop()
    assert ran == [("csv.export", "csv"), ("email.send", "email")]
    run = await sm.task_state.get_dag_run(run_id)
    assert run is not None
    assert run.status == DagRunStatus.COMPLETE
    (envelope,) = received
    assert envelope.rcpt_tos == ["ops@example.com"]
    assert message_from_bytes(envelope.original_content)["Subject"] == "Widget export ready"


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

    def _open(self, path: str, mode: str = "rb", **kwargs: Any) -> Any:
        if mode == "rb":
            return io.BytesIO(self.objects[path])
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
        (dt.date(2027, 1, 1), "2027-01-01"),
        (dt.timedelta(hours=-22), "-PT22H"),
    ],
)
def test_cells(value, cell) -> None:
    assert encode_value(value) == cell
