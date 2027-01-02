"""A table's definition, as the ``csv`` app reads it from the database."""

from __future__ import annotations

import re
import warnings
from typing import TYPE_CHECKING, Any

from sqlalchemy import DateTime, Float, MetaData, Numeric, Table, Time, text
from sqlalchemy.dialects.postgresql import DOMAIN
from sqlalchemy.exc import NoSuchTableError, SAWarning

from jobbers.contrib.csv.codecs import PG_TYPE, UNKNOWN_TYPE
from jobbers.contrib.csv.values import SQLiteNumeric

if TYPE_CHECKING:
    from collections.abc import Sequence

    from sqlalchemy import Column, Connection, Row

__all__ = ["column_named", "postgres_catalog", "reflect"]


def postgres_catalog(conn: Connection, table: Table, query: str) -> Sequence[Row[Any]]:
    """Return the rows of *query* on PostgreSQL's catalog, in which ``:this`` means *table*."""
    this = "CAST(CAST(:name AS text) AS regclass)"
    name = conn.dialect.identifier_preparer.format_table(table)
    return conn.execute(text(query.replace(":this", this)), {"name": name}).all()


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
        _note_sqlite_types(conn, table)
    elif conn.dialect.name == "postgresql":
        _note_postgres_types(conn, table)
    return table


def _note_sqlite_types(conn: Connection, table: Table) -> None:
    """
    Put right what SQLAlchemy makes of the types *table* was declared with.

    SQLite takes any word for a type, and ignores the numbers after it. SQLAlchemy calls a word it
    doesn't know NUMERIC (``codec_for`` refuses those, by the ``UNKNOWN_TYPE`` noted here), and passes
    the numbers on, whatever they mean to its own type: DATETIME(6) gets a time zone.
    """
    declared = conn.execute(
        text("SELECT name, type FROM pragma_table_xinfo(:name, :schema)"),
        {"name": table.name, "schema": table.schema or "main"},
    )
    for name, kind in declared:
        column = table.columns.get(name)
        if column is None:
            continue
        match column.type:
            case Float():
                column.type = Float()
            case DateTime():
                column.type = DateTime()
            case Time():
                column.type = Time()
            case Numeric() if re.search("NUM|DEC|MONEY|CURR|FIXED", kind.upper()):
                column.type = SQLiteNumeric(column.type.scale)
            case Numeric():
                column.info[UNKNOWN_TYPE] = kind


def _note_postgres_types(conn: Connection, table: Table) -> None:
    """Put PostgreSQL's name for each column's type under ``PG_TYPE``, a domain's being its base type's."""
    # -1: the type without its length, so that a value too long for the column is an
    # error when it is stored, and is not cut short by the cast. A cast to a domain would cut
    # it too, so a domain counts as the type under it.
    types = postgres_catalog(
        conn,
        table,
        "WITH RECURSIVE types AS ("
        "SELECT attname, atttypid AS type FROM pg_attribute "
        "WHERE attrelid = :this AND attnum > 0 AND NOT attisdropped "
        "UNION ALL "
        "SELECT attname, typbasetype FROM types JOIN pg_type ON oid = type WHERE typtype = 'd') "
        "SELECT attname, format_type(type, -1) FROM types JOIN pg_type ON oid = type "
        "WHERE typtype <> 'd'",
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
