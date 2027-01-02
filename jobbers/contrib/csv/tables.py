"""What the ``csv`` app asks a database about a table."""

from __future__ import annotations

import re
import warnings
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Literal

from sqlalchemy import DateTime, Float, Integer, MetaData, Numeric, Table, Time, inspect, text
from sqlalchemy.dialects.postgresql import DOMAIN
from sqlalchemy.exc import NoSuchTableError, SAWarning

from jobbers.contrib.csv.codecs import PG_TYPE, UNKNOWN_TYPE
from jobbers.contrib.csv.values import SQLiteNumeric

if TYPE_CHECKING:
    from collections.abc import Collection, Sequence

    from sqlalchemy import Column, Connection

    from jobbers.contrib.csv.references import Reference

__all__ = [
    "Deferrable",
    "check_keys",
    "check_no_side_effects",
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


@dataclass(frozen=True)
class Deferrable:
    """The quoted names of a table's constraints that may be checked as late as the commit."""

    #: Foreign keys from the table to itself, whose rows may refer to later ones.
    to_itself: tuple[str, ...] = ()
    others: tuple[str, ...] = ()
    #: The columns of those in ``to_itself``.
    references: frozenset[Reference] = frozenset()


def deferrable_constraints(conn: Connection, table: Table) -> Deferrable:
    """Return *table*'s deferrable constraints; none on SQLite, which does not say which are."""
    if conn.dialect.name != "postgresql":
        return Deferrable()
    found = conn.execute(
        text(
            "WITH target AS (SELECT CAST(CAST(:name AS text) AS regclass) AS id) "
            "SELECT format('%I.%I', nspname, conname), "
            # A partitioned table and its partitions are one table to a foreign key.
            "confrelid = conrelid OR confrelid IN (SELECT relid FROM pg_partition_tree(pg_partition_root(id))), "
            "ARRAY(SELECT CAST(attname AS text) FROM unnest(conkey) WITH ORDINALITY AS k (num, place) "
            "JOIN pg_attribute ON attrelid = conrelid AND attnum = num ORDER BY place), "
            "ARRAY(SELECT CAST(attname AS text) FROM unnest(confkey) WITH ORDINALITY AS k (num, place) "
            "JOIN pg_attribute ON attrelid = confrelid AND attnum = num ORDER BY place) "
            "FROM target JOIN pg_constraint ON conrelid = id "
            "JOIN pg_namespace ON pg_namespace.oid = connamespace WHERE condeferrable ORDER BY 1"
        ),
        {"name": _quoted(conn, table)},
    ).all()
    return Deferrable(
        to_itself=tuple(name for name, to_itself, _, _ in found if to_itself),
        others=tuple(name for name, to_itself, _, _ in found if not to_itself),
        references=frozenset(
            tuple(zip(columns, referred, strict=True))
            for _, to_itself, columns, referred in found
            if to_itself
        ),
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


def check_no_side_effects(conn: Connection, table: Table, *, replace: bool, updated: Collection[str]) -> None:
    """
    Refuse an import that would change another table, which may not be writable.

    *replace* says that it deletes *table*'s rows first; *updated* names the columns it updates.
    """
    if replace:
        if heirs := ", ".join(sorted(_heirs(conn, table))):
            raise ValueError(
                f"mode 'replace' deletes the rows of {table.fullname!r} first, and with them those of "
                f"{heirs}, which inherit from it"
            )
        if affected := ", ".join(sorted({name for name, _ in _followers(conn, table, "delete")})):
            raise ValueError(
                f"mode 'replace' deletes the rows of {table.fullname!r} first, and the foreign keys of "
                f"{affected} would delete or change theirs with them; use 'upsert'"
            )
    if updated:
        # A generated column may follow from any other.
        names = {*updated, *(c.name for c in table.columns if c.computed is not None)}
        hit = {(name, column) for name, column in _followers(conn, table, "update") if column in names}
        if hit:
            raise ValueError(
                f"this upsert updates {', '.join(sorted({column for _, column in hit}))}, and the foreign "
                f"keys of {', '.join(sorted({name for name, _ in hit}))} would change theirs with it; leave "
                "it out with column_map, or make it the key"
            )


def _heirs(conn: Connection, table: Table) -> list[str]:
    """Return the tables that inherit from *table*, other than as its partitions."""
    if conn.dialect.name != "postgresql":
        return []
    return list(
        conn.scalars(
            text(
                "SELECT CAST(CAST(inhrelid AS regclass) AS text) FROM pg_inherits "
                "JOIN pg_class ON oid = inhparent "
                "WHERE inhparent = CAST(CAST(:name AS text) AS regclass) AND relkind <> 'p'"
            ),
            {"name": _quoted(conn, table)},
        )
    )


def _followers(conn: Connection, table: Table, event: Literal["delete", "update"]) -> list[tuple[str, str]]:
    """
    Return the tables whose rows change on *event* in *table*, each with a column of it they refer to.

    That is, those with a foreign key ON DELETE or ON UPDATE CASCADE, SET NULL or SET DEFAULT.
    """
    if conn.dialect.name == "postgresql":
        action = {"delete": "confdeltype", "update": "confupdtype"}[event]
        return [
            (name, column)
            for name, column in conn.execute(
                text(
                    "SELECT CAST(CAST(conrelid AS regclass) AS text), attname FROM pg_constraint "
                    "JOIN pg_attribute ON attrelid = confrelid AND attnum = ANY (confkey) "
                    f"WHERE contype = 'f' AND {action} IN ('c', 'n', 'd') AND conrelid <> confrelid "
                    "AND confrelid = CAST(CAST(:name AS text) AS regclass) "
                    # A foreign key of a partitioned table is recorded for each partition too.
                    "AND conrelid NOT IN (SELECT relid FROM pg_partition_tree(confrelid))"
                ),
                {"name": _quoted(conn, table)},
            )
        ]
    if conn.dialect.name == "sqlite":
        # SQLAlchemy leaves out the actions of a key declared on its column.
        master = f"{conn.dialect.identifier_preparer.quote(table.schema or 'main')}.sqlite_master"
        found = conn.execute(
            text(
                f'SELECT m.name, k.seq, k."to" FROM {master} AS m, '
                "pragma_foreign_key_list(m.name, :schema) AS k "
                "WHERE m.type = 'table' AND lower(k.\"table\") = lower(:name) "
                f"AND lower(m.name) <> lower(:name) AND k.on_{event} IN ('CASCADE', 'SET NULL', 'SET DEFAULT')"
            ),
            {"name": table.name, "schema": table.schema or "main"},
        )
        # A key that names no column refers to the primary key.
        key = table.primary_key.columns.keys()
        spelled = {name.lower(): name for name in table.columns.keys()}
        return [(name, spelled[to.lower()] if to else key[seq]) for name, seq, to in found]
    keys = inspect(conn).get_multi_foreign_keys(schema=table.schema)
    return [
        (name, column)
        for (schema, name), references in keys.items()
        for k in references
        if (name, schema) != (table.name, table.schema)
        and (k["referred_table"], k["referred_schema"]) == (table.name, table.schema)
        and (k["options"].get(f"on{event}") or "").upper() in ("CASCADE", "SET NULL", "SET DEFAULT")
        for column in k["referred_columns"]
    ]
