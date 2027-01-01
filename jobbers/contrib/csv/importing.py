"""
How ``csv.import`` reads a file and writes its rows.

:class:`Source` reads the file, :class:`RowParser` turns cells into column values, and
:class:`RowWriter` writes them, each setting aside the rows it cannot use as :class:`Rejected`.
"""

from __future__ import annotations

import csv
import io
import threading
from dataclasses import dataclass
from itertools import islice
from typing import TYPE_CHECKING, Any, Literal

from pydantic import ValidationError
from sqlalchemy import String, insert
from sqlalchemy.dialects import postgresql, sqlite
from sqlalchemy.exc import DBAPIError

from jobbers.contrib.csv.codecs import codec_for
from jobbers.contrib.csv.errors import is_row_fault, reason
from jobbers.contrib.csv.tables import column_named

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping, Sequence

    from pydantic import BaseModel
    from sqlalchemy import Column, Table
    from sqlalchemy.ext.asyncio import AsyncConnection

    from jobbers.contrib.csv.codecs import Codec
    from jobbers.contrib.csv.files import FileStore

__all__ = ["REASON_COLUMN", "Mode", "ParsedRow", "Rejected", "RowParser", "RowWriter", "Source"]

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
        *,
        column_map: dict[str, str | None] | None,
        key_columns: Sequence[str],
        null_value: str,
        dialect: str,
        model: type[BaseModel] | None = None,
    ) -> None:
        column_map = column_map or {}
        if missing := sorted(set(column_map) - set(header)):
            raise ValueError(f"column_map names header(s) the file does not have: {', '.join(missing)}")
        # (position in the row, column); a header mapped to None is ignored.
        self._columns = [
            (i, column_named(table, target))
            for i, name in enumerate(header)
            if (target := column_map.get(name, name)) is not None
        ]
        self.names = [c.name for _, c in self._columns]
        if not self.names or len(set(self.names)) != len(self.names):
            raise ValueError("the file's header must name at least one column, each once")
        if absent := [k for k in key_columns if k not in self.names]:
            raise ValueError(f"the file has no column for key_columns {', '.join(absent)}")
        if model is not None and (unknown := [n for n in self.names if n not in model.model_fields]):
            raise ValueError(
                f"{model.__qualname__}, the model for this table, has no field {', '.join(unknown)}"
            )
        self._model = model
        self._width = len(header)
        self._keys = frozenset(key_columns)
        self._null_value = null_value
        self.codecs = {c.name: codec_for(c, dialect) for _, c in self._columns}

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
            row = self._model.model_validate(values, by_name=True, by_alias=False).model_dump()
        except ValidationError as exc:
            problems = (": ".join([*map(str, e["loc"]), e["msg"]]) for e in exc.errors())
            raise ValueError("; ".join(problems)) from exc
        # Only the file's own columns: a default the model filled in must not overwrite a row.
        return {
            name: None if row[name] is None else self._named(name, self.codecs[name].accept, row[name])
            for name in self.names
        }

    @staticmethod
    def _named(name: str, convert: Callable[[Any], Any], value: Any) -> Any:
        """Return ``convert(value)``, naming the column in any ValueError."""
        try:
            return convert(value)
        except ValueError as exc:
            raise ValueError(f"{name}: {exc}") from exc

    def _value(self, column: Column[Any], cell: str) -> Any:
        if cell == self._null_value:
            if column.name in self._keys:
                # NULLs never conflict, so the row would be added again on every run.
                raise ValueError(f"{column.name}: a key column may not be NULL")
            if column.nullable:
                return None
            if cell or not isinstance(column.type, String):
                raise ValueError(f"{column.name}: may not be NULL")
            return ""
        if self._model is not None:
            return cell
        return self._named(column.name, self.codecs[column.name].decode, cell)


class RowWriter:
    """Writes parsed rows to a table."""

    def __init__(
        self,
        table: Table,
        codecs: Mapping[str, Codec],
        *,
        mode: Mode,
        key_columns: Sequence[str],
        dialect: str,
    ) -> None:
        statement: Any = insert(table)
        if mode == "upsert":
            statement = self._upsert(table, list(codecs), key_columns, dialect)
        # Parameters by position, since a column's name may not be one SQL can use for them.
        self._parameters = {name: f"v{i}" for i, name in enumerate(codecs)}
        self._statement = statement.values(
            {name: codec.parameter(self._parameters[name]) for name, codec in codecs.items()}
        )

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
        if not rows:
            return []
        if await self._try(conn, [r.values for r in rows]) is None:
            return []
        refused = []
        for row in rows:
            if why := await self._try(conn, [row.values]):
                refused.append(Rejected(row.raw, why))
        return refused

    async def _try(self, conn: AsyncConnection, values: list[dict[str, Any]]) -> str | None:
        """Write *values* in a savepoint; return why the database refused them, or None."""
        parameters = [{self._parameters[name]: v for name, v in row.items()} for row in values]
        try:
            async with conn.begin_nested():
                await conn.execute(self._statement, parameters)
        except (DBAPIError, OverflowError) as exc:
            if not is_row_fault(exc):
                raise  # no row is to blame: a lost connection, a deadlock, a full disk, no permission
            return reason(exc)
        return None
