"""What a table's constraints, and other tables' foreign keys to it, allow an import to do."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal

from sqlalchemy import Integer, inspect, text

from jobbers.contrib.csv.tables import postgres_catalog

if TYPE_CHECKING:
    from collections.abc import Collection, Sequence

    from sqlalchemy import Connection, Table

    from jobbers.contrib.csv.references import Reference

__all__ = ["Deferrable", "check_keys", "check_no_side_effects", "check_upsertable", "deferrable_constraints"]

Event = Literal["delete", "update"]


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
    found = postgres_catalog(
        conn,
        table,
        "SELECT format('%I.%I', nspname, conname), "
        # A partitioned table and its partitions are one table to a foreign key.
        "confrelid = conrelid OR confrelid IN (SELECT relid FROM pg_partition_tree(pg_partition_root(:this))), "
        "ARRAY(SELECT CAST(attname AS text) FROM unnest(conkey) WITH ORDINALITY AS k (num, place) "
        "JOIN pg_attribute ON attrelid = conrelid AND attnum = num ORDER BY place), "
        "ARRAY(SELECT CAST(attname AS text) FROM unnest(confkey) WITH ORDINALITY AS k (num, place) "
        "JOIN pg_attribute ON attrelid = confrelid AND attnum = num ORDER BY place) "
        "FROM pg_constraint JOIN pg_namespace ON pg_namespace.oid = connamespace "
        "WHERE condeferrable AND conrelid = :this ORDER BY 1",
    )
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
    if (replace or updated) and not _is_table(conn, table):
        raise ValueError(
            f"{table.fullname!r} is not a table, so what replacing or updating its rows would change in "
            "others is unknown; import into the table under it, or use mode 'insert'"
        )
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


def _is_table(conn: Connection, table: Table) -> bool:
    """Whether *table* is one, partitioned or not, and no view or foreign table."""
    if conn.dialect.name == "postgresql":
        return bool(
            postgres_catalog(
                conn, table, "SELECT 1 FROM pg_class WHERE oid = :this AND relkind IN ('r', 'p')"
            )
        )
    return table.name.lower() not in map(str.lower, inspect(conn).get_view_names(schema=table.schema))


def _heirs(conn: Connection, table: Table) -> list[str]:
    """Return the tables that inherit from *table*, other than as its partitions."""
    if conn.dialect.name != "postgresql":
        return []
    found = postgres_catalog(
        conn,
        table,
        "SELECT CAST(CAST(inhrelid AS regclass) AS text) FROM pg_inherits "
        "JOIN pg_class ON oid = inhparent WHERE inhparent = :this AND relkind <> 'p'",
    )
    return [name for (name,) in found]


def _followers(conn: Connection, table: Table, event: Event) -> list[tuple[str, str]]:
    """
    Return the tables whose rows change on *event* in *table*, each with a column of it they refer to.

    That is, those with a foreign key ON DELETE or ON UPDATE CASCADE, SET NULL or SET DEFAULT.
    """
    ask = {"postgresql": _postgres_followers, "sqlite": _sqlite_followers}.get(
        conn.dialect.name, _other_followers
    )
    return ask(conn, table, event)


def _postgres_followers(conn: Connection, table: Table, event: Event) -> list[tuple[str, str]]:
    action = {"delete": "confdeltype", "update": "confupdtype"}[event]
    found = postgres_catalog(
        conn,
        table,
        "SELECT CAST(CAST(conrelid AS regclass) AS text), attname FROM pg_constraint "
        "JOIN pg_attribute ON attrelid = confrelid AND attnum = ANY (confkey) "
        f"WHERE contype = 'f' AND {action} IN ('c', 'n', 'd') AND confrelid = :this AND conrelid <> :this "
        # A foreign key of a partitioned table is recorded for each partition too.
        "AND conrelid NOT IN (SELECT relid FROM pg_partition_tree(:this))",
    )
    return [(name, column) for name, column in found]


def _sqlite_followers(conn: Connection, table: Table, event: Event) -> list[tuple[str, str]]:
    # Not through SQLAlchemy, which leaves out the actions of a key declared on its column.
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


def _other_followers(conn: Connection, table: Table, event: Event) -> list[tuple[str, str]]:
    this = (table.schema, table.name)
    return [
        (name, column)
        for (schema, name), keys in inspect(conn).get_multi_foreign_keys(schema=table.schema).items()
        for key in keys
        if (schema, name) != this
        and (key["referred_schema"], key["referred_table"]) == this
        and (key["options"].get(f"on{event}") or "").upper() in ("CASCADE", "SET NULL", "SET DEFAULT")
        for column in key["referred_columns"]
    ]
