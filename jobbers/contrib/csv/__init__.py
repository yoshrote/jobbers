"""
The ``csv`` app: export database tables to CSV files, and import them, from a task.

Load it with ``--app csv`` (or ``JOBBERS_APPS=csv``) after ``pip install "jobbers[csv]"``. It
defines two tasks, ``csv.export`` and ``csv.import`` (version 1), and no queues: name one of
your own on the DAG edge into them or in ``submit(queue=...)``.

``allowed_tables`` and ``storage_url`` are required. They bound what a submitted task can
reach: only a listed table is ever looked at, and a task's ``path`` is always a relative key
under ``storage_url`` (see :mod:`jobbers.contrib.csv.files`). An import can only write to a
table that is in ``writable_tables`` too, which is empty by default.

An export is safe to run again: the file appears under its name only once it is complete,
replacing the previous one. So a lost database or storage connection is retried, and a worker
shutting down puts the task back in its queue.

An import is safe to run again unless its mode is ``insert``: see :func:`import_`.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import logging
from contextlib import aclosing, asynccontextmanager
from typing import TYPE_CHECKING, Annotated, Any

from pydantic import Field, field_validator, model_validator
from sqlalchemy import select

from jobbers.apps import AppSettings, JobbersApp, SampleDag, SampleQueue, SecretStr, setting
from jobbers.apps.migrations import SQLMigration, create_table
from jobbers.context import get_current_task
from jobbers.contrib.csv.codecs import codec_for
from jobbers.contrib.csv.errors import InterruptedImportError, TransientCsvError, is_transient
from jobbers.contrib.csv.example import EXAMPLE_MAPPING, example_widgets
from jobbers.contrib.csv.files import FileStore, InvalidPathError, check_key, check_storage_url
from jobbers.contrib.csv.importing import (
    ImportRequest,
    ImportRun,
    Mode,
    open_import,
)
from jobbers.contrib.csv.mapping import CsvMapping, add_mapping
from jobbers.contrib.csv.tables import column_named, reflect
from jobbers.db import build_sql_engine
from jobbers.models.task_config import BackoffStrategy, DeadLetterPolicy
from jobbers.models.task_shutdown_policy import TaskShutdownPolicy
from jobbers.utils.di import Depends
from jobbers.utils.sql_engine import jobbers_sql_path

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Iterable, Sequence

    from sqlalchemy import Select, Table
    from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

    from jobbers.contrib.csv.codecs import Codec
    from jobbers.contrib.csv.files import PendingFile

logger = logging.getLogger(__name__)

#: Seconds between a running task's heartbeats.
HEARTBEAT_INTERVAL = 60.0

__all__ = [
    "CsvMapping",
    "CsvSettings",
    "FileStore",
    "InterruptedImportError",
    "InvalidPathError",
    "TransientCsvError",
    "add_mapping",
    "app",
    "export",
    "import_",
]


class CsvSettings(AppSettings):
    """Which tables the app may read and write, and where its files go."""

    database_url: SecretStr = setting(
        default_factory=lambda: SecretStr(jobbers_sql_path()),
        restart_required=True,
        description="SQLAlchemy async URL of the database holding the tables; defaults to SQL_PATH.",
    )
    allowed_tables: Annotated[list[str], Field(min_length=1)] = setting(
        description="Tables a task may name, as 'table' or 'schema.table'. No other table is looked at."
    )
    writable_tables: list[str] = setting(
        default_factory=list,
        description="Tables csv.import may write to; each must be in allowed_tables too. Empty: none.",
    )
    storage_url: str = setting(
        restart_required=True,
        description="fsspec URL files go under, e.g. file:///data/csv or s3://bucket/exports.",
    )
    storage_options: dict[str, Any] = setting(
        default_factory=dict,
        deploy_only=True,
        repr=False,  # it often holds credentials, and settings may be logged
        description="Arguments for the fsspec filesystem, such as credentials or an endpoint URL.",
    )
    batch_size: int = setting(1000, ge=1, description="Rows read and written at a time.")
    max_rows: int | None = setting(
        None,
        ge=1,
        description="Fail an export of more rows than this, writing no file; unset means no limit.",
    )

    install_example_model: bool = setting(
        False,
        restart_required=True,
        description="Have jobbers_migrate create the example_widgets table, to try the app with.",
    )

    @field_validator("storage_url")
    @classmethod
    def _check_storage_url(cls, value: str) -> str:
        # Here, so that a missing s3fs stops the process at load and not the first task.
        return check_storage_url(value)

    @model_validator(mode="after")
    def _check_writable_tables(self) -> CsvSettings:
        if extra := sorted(set(self.writable_tables) - set(self.allowed_tables)):
            raise ValueError(f"writable_tables lists {', '.join(extra)}, which allowed_tables does not")
        return self


app = JobbersApp(
    name="csv",
    version="1.0.0",
    requires_jobbers=">=0.0.1",
    settings=CsvSettings,
    migrations=[
        SQLMigration(
            1, "create example_widgets", up=create_table(example_widgets), when="install_example_model"
        )
    ],
    migration_engine="database_url",
    description="Export database tables to CSV files, and import them.",
    sample_dags={
        "export_table": SampleDag(
            name="export_table",
            description=(
                "Export one table. Name a table listed in the app's allowed_tables, and follow the "
                "export with the task that uses the file: its url is in the export's results."
            ),
            queues={
                "csv": SampleQueue(
                    "Long reads. Keep them off the queue your short tasks use, and few at a time, "
                    "since each holds a database connection until it finishes.",
                    max_concurrent=2,
                )
            },
            diagram=(
                "flowchart TD\n"
                "    E[\"csv.export@1(table='widgets', path='widgets.csv')\"]\n"
                "    start((start)) -->|csv| E\n"
            ),
        ),
    },
)


async def _map_example_table() -> None:
    if app.settings.install_example_model:
        add_mapping(EXAMPLE_MAPPING)


app.on_startup(_map_example_table, processes={"worker"})


# ── Tables ────────────────────────────────────────────────────────────────────


def _build_query(
    codecs: Sequence[Codec],
    table: Table,
    filters: dict[str, Any] | None,
    order_by: list[str] | None,
    dialect: str,
) -> Select[Any]:
    """Build the export's ``SELECT`` of *codecs*' columns; every name must be a column of *table*."""
    query = select(*(codec.selected() for codec in codecs))
    for name, value in (filters or {}).items():
        column = column_named(table, name)
        try:
            query = query.where(
                column.is_(None) if value is None else codec_for(column, dialect).equals(value)
            )
        except ValueError as exc:
            raise ValueError(f"filter on {name!r}: {value!r} does not fit the column: {exc}") from exc
    return query.order_by(*[column_named(table, c) for c in order_by or []])


async def _read_batches(
    conn: AsyncConnection, query: Select[Any], batch_size: int
) -> AsyncGenerator[Sequence[Any], None]:
    """Yield *query*'s rows, *batch_size* at a time, all from one snapshot."""
    if conn.dialect.name == "sqlite":
        # An open read blocks every other writer to a SQLite file, and by default that file
        # is Jobbers' own. So read it all, let go of it, and only then hand out rows.
        rows = (await conn.execute(query)).all()
        await conn.rollback()
        for start in range(0, len(rows), batch_size):
            yield rows[start : start + batch_size]
        return
    async with conn.stream(query, execution_options={"yield_per": batch_size}) as result:
        async for batch in result.partitions():
            yield batch


def _write_values(
    pending: PendingFile, rows: Iterable[Iterable[Any]], codecs: Sequence[Codec], null_value: str
) -> None:
    """Write *rows* of selected values, each through its column's codec."""
    pending.write_rows(
        [null_value if v is None else codec.encode(v) for codec, v in zip(codecs, row, strict=True)]
        for row in rows
    )


# ── Running ───────────────────────────────────────────────────────────────────


async def _beat() -> None:
    """Heartbeat the current task until cancelled."""
    task = get_current_task()
    while True:
        await asyncio.sleep(HEARTBEAT_INTERVAL)
        try:
            await task.heartbeat()
        except Exception:
            # The next one may work, and the Cleaner allows for several missed.
            logger.warning("Task %s could not heartbeat", task.id, exc_info=True)


@asynccontextmanager
async def _running(settings: CsvSettings) -> AsyncGenerator[AsyncEngine, None]:
    """
    Run the body with an engine on the app's database; heartbeat throughout, and have passing faults retried.

    The heartbeat does not wait for a batch to be done, because the longest waits are
    elsewhere: a query sorting before its first row, or the last of an upload.
    """
    engine = build_sql_engine(settings.database_url.get_secret_value())
    beating = asyncio.create_task(_beat())  # last: nothing would stop it if a line between failed
    try:
        yield engine
    except Exception as exc:
        if is_transient(exc):
            raise TransientCsvError(str(exc)) from exc
        raise
    finally:
        beating.cancel()
        await asyncio.wait([beating])
        await engine.dispose()


# ── Tasks ─────────────────────────────────────────────────────────────────────


@app.task(
    name="export",
    version=1,
    max_retries=3,
    retry_delay=30,
    backoff_strategy=BackoffStrategy.EXPONENTIAL,
    expected_exceptions=(TransientCsvError,),
    dead_letter_policy=DeadLetterPolicy.SAVE,
    on_shutdown=TaskShutdownPolicy.RESUBMIT,
    max_heartbeat_interval=dt.timedelta(minutes=10),
)
async def export(
    table: str,
    path: str,
    columns: list[str] | None = None,
    filters: dict[str, Any] | None = None,
    order_by: list[str] | None = None,
    null_value: str = "",
    *,
    settings: Annotated[CsvSettings, Depends(app.settings_dependency)],
) -> dict[str, Any]:
    """
    Export *table* to a CSV file with a header row at *path*, relative to ``storage_url``.

    *filters* keeps the rows whose columns equal the given values (``None`` matches NULL).
    *null_value* is written for NULL; the default leaves the cell empty, as an empty string does.
    Returns the file's ``url``, the number of ``rows`` and the ``columns`` written.
    """
    if table not in settings.allowed_tables:
        raise ValueError(f"table {table!r} is not in the csv app's allowed_tables")
    check_key(path)
    async with _running(settings) as engine:
        store = await asyncio.to_thread(FileStore, settings.storage_url, settings.storage_options)
        pending = await asyncio.to_thread(store.open_write, path, tag=str(get_current_task().id))
        row_count = 0
        try:
            async with engine.connect() as conn:
                source = await conn.run_sync(reflect, table)
                # On SQLite a transaction locks out every other writer, so none may be open
                # while this waits for the storage.
                await conn.rollback()
                header = columns if columns is not None else source.columns.keys()
                if not header or len(set(header)) != len(header):
                    raise ValueError("columns must name at least one column, each once")
                codecs = [codec_for(column_named(source, c), conn.dialect.name) for c in header]
                query = _build_query(codecs, source, filters, order_by, conn.dialect.name)
                if settings.max_rows is not None:
                    query = query.limit(settings.max_rows + 1)
                await asyncio.to_thread(pending.write_rows, [header])
                async with aclosing(_read_batches(conn, query, settings.batch_size)) as batches:
                    async for batch in batches:
                        row_count += len(batch)
                        if settings.max_rows is not None and row_count > settings.max_rows:
                            raise ValueError(
                                f"table {table!r} has more than max_rows={settings.max_rows} rows"
                            )
                        await asyncio.to_thread(_write_values, pending, batch, codecs, null_value)
            await asyncio.to_thread(pending.commit)
        finally:
            # After a commit this does nothing. It must not replace the error that got us here.
            try:
                await asyncio.to_thread(pending.abort)
            except Exception:
                logger.warning("Could not remove the unfinished export of %s", path, exc_info=True)
        return {"url": await asyncio.to_thread(store.url, path), "rows": row_count, "columns": header}


@app.task(
    name="import",
    version=1,
    max_retries=3,
    retry_delay=30,
    backoff_strategy=BackoffStrategy.EXPONENTIAL,
    expected_exceptions=(TransientCsvError,),
    dead_letter_policy=DeadLetterPolicy.SAVE,
    # Not RESUBMIT: that would run an insert again by itself, whatever it had written.
    on_shutdown=TaskShutdownPolicy.STOP,
    max_heartbeat_interval=dt.timedelta(minutes=10),
)
async def import_(
    table: str,
    path: str,
    mode: Mode = "insert",
    key_columns: list[str] | None = None,
    column_map: dict[str, str | None] | None = None,
    atomic: bool = False,
    null_value: str = "",
    *,
    settings: Annotated[CsvSettings, Depends(app.settings_dependency)],
) -> dict[str, Any]:
    """
    Import the CSV file at *path*, relative to ``storage_url``, into *table*.

    *mode* ``insert`` adds rows, ``upsert`` updates those whose *key_columns* match and adds the
    rest, and ``replace`` deletes the table's rows first. Each batch is committed on its own,
    unless *atomic* or ``replace`` makes the import one transaction. *column_map* gives the
    column for a header that is not named after one, or ``None`` to ignore it.

    A row that does not fit the table goes to ``<path>.rejects.csv`` and the import carries on;
    it fails if every row does. A lost connection is retried. But an ``insert`` that may already
    have written rows raises :class:`InterruptedImportError`, whatever stopped it.

    Returns ``rows_read``, ``rows_written``, ``rows_rejected`` and ``rejects_path`` (``None`` if
    no row was rejected).
    """
    if table not in settings.writable_tables:
        raise ValueError(f"table {table!r} is not in the csv app's writable_tables")
    request = ImportRequest(table, path, mode, key_columns or [], column_map, atomic, null_value)
    async with _running(settings) as engine:
        store = await asyncio.to_thread(FileStore, settings.storage_url, settings.storage_options)
        async with open_import(store, request, tag=str(get_current_task().id)) as (source, rejects):
            return await ImportRun(request, source, rejects, settings.batch_size).run(engine)
