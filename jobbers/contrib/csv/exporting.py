"""How ``csv.export`` reads a table and writes its file."""

from __future__ import annotations

import asyncio
from contextlib import aclosing
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from sqlalchemy import select

from jobbers.contrib.csv.codecs import codec_for
from jobbers.contrib.csv.tables import column_named, reflect

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Iterable, Mapping, Sequence

    from sqlalchemy import Select, Table
    from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

    from jobbers.contrib.csv.codecs import Codec
    from jobbers.contrib.csv.files import PendingFile

__all__ = ["ExportRequest", "write_table"]


@dataclass(frozen=True)
class ExportRequest:
    """What ``csv.export`` was asked to write."""

    table: str
    columns: Sequence[str] | None
    filters: Mapping[str, Any] | None
    order_by: Sequence[str] | None
    null_value: str


async def write_table(
    engine: AsyncEngine,
    pending: PendingFile,
    request: ExportRequest,
    *,
    batch_size: int,
    max_rows: int | None,
) -> tuple[list[str], int]:
    """Write what *request* asks for to *pending*; return its header and the number of rows."""
    count = 0
    async with engine.connect() as conn:
        source = await conn.run_sync(reflect, request.table)
        # On SQLite a transaction locks out every other writer, so none may be open
        # while this waits for the storage.
        await conn.rollback()
        header = list(request.columns if request.columns is not None else source.columns.keys())
        if not header or len(set(header)) != len(header):
            raise ValueError("columns must name at least one column, each once")
        codecs = [codec_for(column_named(source, name), conn.dialect.name) for name in header]
        query = _build_query(codecs, source, request, conn.dialect.name)
        if max_rows is not None:
            query = query.limit(max_rows + 1)
        await asyncio.to_thread(pending.write_rows, [header])
        async with aclosing(_read_batches(conn, query, batch_size)) as batches:
            async for batch in batches:
                count += len(batch)
                if max_rows is not None and count > max_rows:
                    raise ValueError(f"table {request.table!r} has more than max_rows={max_rows} rows")
                await asyncio.to_thread(_write_values, pending, batch, codecs, request.null_value)
    return header, count


def _build_query(codecs: Sequence[Codec], table: Table, request: ExportRequest, dialect: str) -> Select[Any]:
    """Build the export's ``SELECT`` of *codecs*' columns; every name must be a column of *table*."""
    query = select(*(codec.selected() for codec in codecs))
    for name, value in (request.filters or {}).items():
        column = column_named(table, name)
        try:
            query = query.where(
                column.is_(None) if value is None else codec_for(column, dialect).equals(value)
            )
        except ValueError as exc:
            raise ValueError(f"filter on {name!r}: {value!r} does not fit the column: {exc}") from exc
    return query.order_by(*[column_named(table, c) for c in request.order_by or []])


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
