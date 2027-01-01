"""
The ``csv`` app: export database tables to CSV files from a task.

Load it with ``--app csv`` (or ``JOBBERS_APPS=csv``) after ``pip install "jobbers[csv]"``. It
defines one task, ``csv.export`` version 1, and no queues: name one of your own on the DAG
edge into it or in ``submit(queue=...)``.

``allowed_tables`` and ``storage_url`` are required. They bound what a submitted task can
reach: only a listed table is ever looked at, and a task's ``path`` is always a relative key
under ``storage_url`` (see :mod:`jobbers.contrib.csv.files`).

An export is safe to run again: the file appears under its name only once it is complete,
replacing the previous one. So a lost database or storage connection is retried, and a worker
shutting down puts the task back in its queue.
"""

from __future__ import annotations

import asyncio
import base64
import csv
import datetime as dt
import enum
import io
import json
import logging
from contextlib import aclosing, asynccontextmanager
from decimal import Decimal
from typing import TYPE_CHECKING, Annotated, Any

from pydantic import Field, field_validator
from sqlalchemy import select

from jobbers.apps import AppSettings, JobbersApp, SampleDag, SampleQueue, SecretStr, setting
from jobbers.context import get_current_task
from jobbers.contrib.csv.files import FileStore, InvalidPathError, check_key, check_storage_url
from jobbers.contrib.csv.tables import coerce, column_named, is_transient, reflect
from jobbers.db import build_sql_engine
from jobbers.models.task_config import BackoffStrategy, DeadLetterPolicy
from jobbers.models.task_shutdown_policy import TaskShutdownPolicy
from jobbers.utils.di import Depends

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Iterable, Sequence

    from sqlalchemy import Select, Table
    from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

    from jobbers.contrib.csv.files import PendingFile

logger = logging.getLogger(__name__)

#: Seconds between a running task's heartbeats.
HEARTBEAT_INTERVAL = 60.0

__all__ = ["CsvSettings", "FileStore", "InvalidPathError", "TransientCsvError", "app", "export"]


class CsvSettings(AppSettings):
    """Which tables the app may read, and where its files go."""

    database_url: SecretStr | None = setting(
        None,
        restart_required=True,
        description="SQLAlchemy async URL of the database holding the tables; defaults to SQL_PATH.",
    )
    allowed_tables: Annotated[list[str], Field(min_length=1)] = setting(
        description="Tables a task may name, as 'table' or 'schema.table'. No other table is looked at."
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

    @field_validator("storage_url")
    @classmethod
    def _check_storage_url(cls, value: str) -> str:
        # Here, so that a missing s3fs stops the process at load and not the first task.
        return check_storage_url(value)


class TransientCsvError(Exception):
    """A lost or refused connection to the database or the storage: the task retries it."""


app = JobbersApp(
    name="csv",
    version="1.0.0",
    requires_jobbers=">=0.0.1",
    settings=CsvSettings,
    description="Export database tables to CSV files.",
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


# ── Tables ────────────────────────────────────────────────────────────────────


def _build_query(
    table: Table,
    columns: list[str] | None,
    filters: dict[str, Any] | None,
    order_by: list[str] | None,
) -> Select[Any]:
    """Build the export's ``SELECT``; every name must be a column of *table*."""
    if columns is not None and (not columns or len(set(columns)) != len(columns)):
        raise ValueError("columns must name at least one column, each once")
    query = select(*([column_named(table, c) for c in columns] if columns is not None else table.columns))
    for name, value in (filters or {}).items():
        column = column_named(table, name)
        query = query.where(column.is_(None) if value is None else column == coerce(column, value))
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


# ── CSV ───────────────────────────────────────────────────────────────────────


def _cell(value: Any) -> Any:
    """Return *value* as it is written to a cell; ``csv`` itself writes ``None`` as an empty one."""
    match value:
        case None | str():
            return value
        case enum.Enum():
            return _cell(value.value)
        case bool():
            return "true" if value else "false"
        case Decimal():
            return format(value, "f")  # str() gives 1E+2 for some
        case dt.date() | dt.time():  # a datetime is a date
            return value.isoformat()
        case bytes() | memoryview():
            return base64.b64encode(value).decode("ascii")
        case dict() | list():
            return json.dumps(value, default=str)
        case _:
            return str(value)


def _encode(rows: Iterable[Iterable[Any]]) -> bytes:
    """Encode *rows* as UTF-8 CSV."""
    buffer = io.StringIO(newline="")
    writer = csv.writer(buffer)
    writer.writerows([_cell(v) for v in row] for row in rows)
    return buffer.getvalue().encode("utf-8")


def _write_rows(pending: PendingFile, rows: Iterable[Iterable[Any]]) -> None:
    pending.write(_encode(rows))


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
    Run the body with an engine on the app's database; heartbeat throughout, and retry lost connections.

    The heartbeat does not wait for a batch to be done, because the longest waits are
    elsewhere: a query sorting before its first row, or the last of an upload.
    """
    beating = asyncio.create_task(_beat())
    url = settings.database_url.get_secret_value() if settings.database_url is not None else None
    engine = build_sql_engine(url)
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
    *,
    settings: Annotated[CsvSettings, Depends(app.settings_dependency)],
) -> dict[str, Any]:
    """
    Export *table* to a CSV file with a header row at *path*, relative to ``storage_url``.

    *filters* keeps the rows whose columns equal the given values (``None`` matches NULL).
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
                query = _build_query(source, columns, filters, order_by)
                if settings.max_rows is not None:
                    query = query.limit(settings.max_rows + 1)
                header = [c.name for c in query.selected_columns]
                await asyncio.to_thread(_write_rows, pending, [header])
                async with aclosing(_read_batches(conn, query, settings.batch_size)) as batches:
                    async for batch in batches:
                        row_count += len(batch)
                        if settings.max_rows is not None and row_count > settings.max_rows:
                            raise ValueError(
                                f"table {table!r} has more than max_rows={settings.max_rows} rows"
                            )
                        await asyncio.to_thread(_write_rows, pending, batch)
            await asyncio.to_thread(pending.commit)
        finally:
            # After a commit this does nothing. It must not replace the error that got us here.
            try:
                await asyncio.to_thread(pending.abort)
            except Exception:
                logger.warning("Could not remove the unfinished export of %s", path, exc_info=True)
        return {"url": await asyncio.to_thread(store.url, path), "rows": row_count, "columns": header}
