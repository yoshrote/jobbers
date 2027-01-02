"""How ``csv.import`` writes rows, so that one the database refuses costs no other."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from sqlalchemy import insert
from sqlalchemy.dialects import postgresql, sqlite
from sqlalchemy.exc import DBAPIError

from jobbers.contrib.csv.errors import is_row_fault, reason
from jobbers.contrib.csv.references import in_order

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping, Sequence

    from sqlalchemy import Table
    from sqlalchemy.ext.asyncio import AsyncConnection

    from jobbers.contrib.csv.codecs import Codec
    from jobbers.contrib.csv.constraints import Deferrable

__all__ = ["RowWriter"]

#: The values of a row by column name, as ``Codec.convert`` returned them.
Row = dict[str, Any]


class RowWriter:
    """
    Writes rows to a table; with *key_columns*, as an upsert.

    *one_transaction* says that the whole import is one, in which a row may refer to one of a
    later batch. So foreign keys from the table to itself are then left to the commit.
    """

    def __init__(
        self,
        table: Table,
        codecs: Mapping[str, Codec],
        key_columns: Sequence[str],
        *,
        dialect: str,
        deferrable: Deferrable,
        one_transaction: bool,
    ) -> None:
        self._key_columns = key_columns
        self._deferrable = deferrable
        self._to_commit = deferrable.to_itself if one_transaction else ()
        # Parameters by position, since a column's name may not be one SQL can use for them; and
        # not like any column's, which SQLAlchemy would take for a value of that column.
        prefix = "v"
        while any(name.startswith(prefix) for name in table.columns.keys()):
            prefix += "_"
        self._parameters = {name: f"{prefix}{i}" for i, name in enumerate(codecs)}
        statement = self._upsert(table, list(codecs), key_columns, dialect) if key_columns else insert(table)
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

    async def write(self, conn: AsyncConnection, rows: Sequence[Row]) -> dict[int, str]:
        """
        Write *rows* inside *conn*'s transaction; return why the database refused any, by position.

        They go as one batch. If the database refuses it, they go again one at a time, so a
        duplicate or a broken constraint costs only its own row.
        """
        if not rows or await self._try(conn, rows, self._to_commit) is None:
            return {}
        each = [[i] for i in range(len(rows))]
        itself = self._deferrable.to_itself
        if itself == self._to_commit:
            return await self._write_groups(conn, rows, each, itself)
        # A row may refer to a later one, so look at those references once all rows are in.
        async with conn.begin_nested() as together:
            refused = await self._write_groups(conn, rows, each, itself)
            if await self._try(conn, [], ()) is None:
                return refused
            await together.rollback()
        # Some row refers to none there is, and the database doesn't say which. So write each after
        # the rows it refers to, and rows that refer to each other together.
        groups = in_order(rows, self._deferrable.references, self._key_columns)
        return await self._write_groups(conn, rows, groups, ())

    async def _write_groups(
        self,
        conn: AsyncConnection,
        rows: Sequence[Row],
        groups: Iterable[list[int]],
        unchecked: Sequence[str],
    ) -> dict[int, str]:
        """Write each of *groups*, positions in *rows*, or what it can of it; return as ``write`` does."""
        refused: dict[int, str] = {}
        for group in groups:
            why = await self._try(conn, [rows[i] for i in group], unchecked)
            if why is not None and len(group) == 1:
                refused[group[0]] = why
            elif why is not None:  # each alone, for a reason of its own
                refused |= await self._write_groups(conn, rows, [[i] for i in group], unchecked)
        return refused

    async def _try(self, conn: AsyncConnection, rows: Sequence[Row], unchecked: Sequence[str]) -> str | None:
        """
        Write *rows* in a savepoint; return why the database refused them, or None.

        Every deferrable constraint but those in *unchecked* is checked at its end, and not at the
        commit, which blames no row.
        """
        parameters = [{self._parameters[name]: value for name, value in row.items()} for row in rows]
        deferrable = (*self._deferrable.to_itself, *self._deferrable.others)
        try:
            async with conn.begin_nested():
                if parameters:
                    await self._set_constraints(conn, deferrable, "DEFERRED")
                    await conn.execute(self._statement, parameters)
                await self._set_constraints(conn, [c for c in deferrable if c not in unchecked], "IMMEDIATE")
        except (DBAPIError, OverflowError) as exc:
            if not is_row_fault(exc):
                raise  # no row is to blame: a lost connection, a deadlock, a full disk, no permission
            return reason(exc)
        return None

    @staticmethod
    async def _set_constraints(conn: AsyncConnection, names: Sequence[str], when: str) -> None:
        if names:
            await conn.exec_driver_sql(f"SET CONSTRAINTS {', '.join(names)} {when}")
