"""What the ``csv`` app asks a database about a table."""

from __future__ import annotations

import warnings
from typing import TYPE_CHECKING, Any

from sqlalchemy import Float, Integer, MetaData, Numeric, Table, inspect, text
from sqlalchemy.dialects.postgresql import DOMAIN
from sqlalchemy.exc import NoSuchTableError, SAWarning

from jobbers.contrib.csv.codecs import PG_TYPE
from jobbers.contrib.csv.values import SQLiteNumeric

if TYPE_CHECKING:
    from collections.abc import Collection, Sequence

    from sqlalchemy import Column, Connection

__all__ = [
    "check_keys",
    "check_replaceable",
    "check_upsertable",
    "column_named",
    "deferrable_constraints",
    "reflect",
]


def _quoted(conn: Connection, table: Table) -> str:
    return conn.dialect.identifier_preparer.format_table(table)


def reflect(conn: Connection, name: str) -> Table:
    """Load the definition of table *name*, and of no other."""
    schema, _, bare = name.rpartition(".")
    try:
        with warnings.catch_warnings():
            # For a type SQLAlchemy doesn't know, such as point: codecs go by PG_TYPE.
            warnings.filterwarnings("ignore", message="Did not recognize type", category=SAWarning)
            # resolve_fks=False: the default also loads every table a foreign key points at,
            # which allowed_tables may not list.
            table = Table(bare, MetaData(), schema=schema or None, autoload_with=conn, resolve_fks=False)
    except NoSuchTableError as exc:
        raise ValueError(f"table {name!r} is in allowed_tables but not in the database") from exc
    if conn.dialect.name == "sqlite":
        for column in table.columns:
            if isinstance(column.type, Numeric) and not isinstance(column.type, Float):
                column.type = SQLiteNumeric(column.type.scale)
    elif conn.dialect.name == "postgresql":
        _note_postgres_types(conn, table)
    return table


def _note_postgres_types(conn: Connection, table: Table) -> None:
    """Put PostgreSQL's name for each column's type under ``PG_TYPE``, a domain's being its base type's."""
    # -1: the type without its length, so that a value too long for the column is an
    # error when it is stored, and is not cut short by the cast. A cast to a domain would cut
    # it too, so a domain counts as the type under it.
    types = conn.execute(
        text(
            "WITH RECURSIVE types AS ("
            "SELECT attname, atttypid AS type FROM pg_attribute "
            "WHERE attrelid = CAST(CAST(:name AS text) AS regclass) AND attnum > 0 AND NOT attisdropped "
            "UNION ALL "
            "SELECT attname, typbasetype FROM types JOIN pg_type ON oid = type WHERE typtype = 'd') "
            "SELECT attname, format_type(type, -1) FROM types JOIN pg_type ON oid = type "
            "WHERE typtype <> 'd'"
        ),
        {"name": _quoted(conn, table)},
    )
    for column_name, pg_type in types:
        column = table.columns[column_name]
        column.info[PG_TYPE] = pg_type
        while isinstance(column.type, DOMAIN):
            column.type = column.type.data_type


def column_named(table: Table, name: str) -> Column[Any]:
    column = table.columns.get(name)
    if column is None:
        raise ValueError(f"table {table.fullname!r} has no column {name!r}")
    return column


def deferrable_constraints(conn: Connection, table: Table, *, to_itself: bool) -> list[str]:
    """
    Return the quoted names of *table*'s constraints that may be checked as late as the commit.

    *to_itself* says whether to include foreign keys to *table* itself. SQLite does not say which
    constraints are deferred, so for it the answer is none.
    """
    if conn.dialect.name != "postgresql":
        return []
    return list(
        conn.scalars(
            text(
                "SELECT format('%I.%I', nspname, conname) FROM pg_constraint "
                "JOIN pg_namespace ON pg_namespace.oid = connamespace "
                "WHERE condeferrable AND conrelid = CAST(CAST(:name AS text) AS regclass) "
                "AND (:to_itself OR conrelid <> confrelid)"
            ),
            {"name": _quoted(conn, table), "to_itself": to_itself},
        )
    )


def check_keys(conn: Connection, table: Table, key_columns: Sequence[str]) -> None:
    """Refuse *key_columns* unless the database keeps them unique together, as an upsert needs."""
    inspector = inspect(conn)
    unique = [set(table.primary_key.columns.keys())]
    unique += [
        set(u["column_names"]) for u in inspector.get_unique_constraints(table.name, schema=table.schema)
    ]
    # SQLAlchemy misses some of SQLite's constraints, but not the index SQLite makes for each.
    options = {"include_auto_indexes": True} if conn.dialect.name == "sqlite" else {}
    unique += [
        {c for c in index["column_names"] if c is not None}
        for index in inspector.get_indexes(table.name, schema=table.schema, **options)
        # A partial index or one on an expression does not match a plain ON CONFLICT.
        if index["unique"]
        and None not in index["column_names"]
        and not any(
            k.endswith("_where") and v is not None for k, v in index.get("dialect_options", {}).items()
        )
    ]
    if set(key_columns) not in unique:
        raise ValueError(
            f"key_columns {', '.join(key_columns)} must be the primary key or a unique constraint of "
            f"{table.fullname!r}"
        )


def check_upsertable(table: Table, names: Collection[str], dialect: str) -> None:
    """
    Refuse an upsert of only the columns *names* if the table requires another.

    The database checks the row as an insert before it looks for the one to update, so it would
    refuse every row, even those whose keys exist.
    """
    missing = [
        c.name
        for c in table.columns
        if c.name not in names
        and not c.nullable
        and c.server_default is None
        and c.identity is None
        and c.computed is None
        # SQLite fills in an INTEGER PRIMARY KEY by itself.
        and not (dialect == "sqlite" and c.primary_key and isinstance(c.type, Integer))
    ]
    if missing:
        raise ValueError(
            f"an upsert needs every column that may not be NULL and has no default; the file lacks "
            f"{', '.join(missing)}"
        )


def check_replaceable(conn: Connection, table: Table) -> None:
    """Refuse a replace whose delete would also delete or change rows of another table."""
    if conn.dialect.name == "postgresql":
        heirs = conn.scalars(
            text(
                "SELECT CAST(CAST(inhrelid AS regclass) AS text) FROM pg_inherits "
                "JOIN pg_class ON oid = inhparent "
                "WHERE inhparent = CAST(CAST(:name AS text) AS regclass) AND relkind <> 'p'"
            ),
            {"name": _quoted(conn, table)},
        )
        if names := ", ".join(sorted(heirs)):
            raise ValueError(
                f"mode 'replace' deletes the rows of {table.fullname!r} first, and with them those of "
                f"{names}, which inherit from it"
            )
        affected = list(
            conn.scalars(
                text(
                    "SELECT DISTINCT CAST(CAST(conrelid AS regclass) AS text) FROM pg_constraint "
                    "WHERE contype = 'f' AND confdeltype IN ('c', 'n', 'd') AND conrelid <> confrelid "
                    "AND confrelid = CAST(CAST(:name AS text) AS regclass)"
                ),
                {"name": _quoted(conn, table)},
            )
        )
    elif conn.dialect.name == "sqlite":
        # SQLAlchemy leaves out ON DELETE for a key declared on its column.
        master = f"{conn.dialect.identifier_preparer.quote(table.schema or 'main')}.sqlite_master"
        affected = list(
            conn.scalars(
                text(
                    f"SELECT DISTINCT m.name FROM {master} AS m, pragma_foreign_key_list(m.name, :schema) AS k "
                    "WHERE m.type = 'table' AND lower(k.\"table\") = lower(:name) "
                    "AND lower(m.name) <> lower(:name) "
                    "AND k.on_delete IN ('CASCADE', 'SET NULL', 'SET DEFAULT')"
                ),
                {"name": table.name, "schema": table.schema or "main"},
            )
        )
    else:
        target = (table.name.lower(), table.schema)
        affected = [
            name
            for (schema, name), keys in inspect(conn).get_multi_foreign_keys(schema=table.schema).items()
            if (name.lower(), schema) != target
            and any(
                (k["referred_table"].lower(), k["referred_schema"]) == target
                and (k["options"].get("ondelete") or "").upper() in ("CASCADE", "SET NULL", "SET DEFAULT")
                for k in keys
            )
        ]
    if affected:
        raise ValueError(
            f"mode 'replace' deletes the rows of {table.fullname!r} first, and the foreign keys of "
            f"{', '.join(sorted(affected))} would delete or change theirs with them; use 'upsert'"
        )
