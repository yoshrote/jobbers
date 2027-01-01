"""Database tables for the ``csv`` app: reflection, column values and connection errors."""

from __future__ import annotations

import socket
from typing import TYPE_CHECKING, Any

from pydantic import ConfigDict, TypeAdapter, ValidationError
from sqlalchemy import MetaData, Table
from sqlalchemy.exc import DBAPIError, NoSuchTableError, OperationalError

if TYPE_CHECKING:
    from sqlalchemy import Column, Connection

__all__ = ["CONNECTION_ERRORS", "coerce", "column_named", "is_transient", "reflect", "type_adapter"]

#: Raised as they are by the database driver or the storage backend when it can't be reached.
CONNECTION_ERRORS = (ConnectionError, socket.gaierror)


def reflect(conn: Connection, name: str) -> Table:
    """Load the definition of table *name*, and of no other."""
    schema, _, bare = name.rpartition(".")
    try:
        # resolve_fks=False: the default also loads every table a foreign key points at,
        # which allowed_tables may not list.
        return Table(bare, MetaData(), schema=schema or None, autoload_with=conn, resolve_fks=False)
    except NoSuchTableError as exc:
        raise ValueError(f"table {name!r} is in allowed_tables but not in the database") from exc


def column_named(table: Table, name: str) -> Column[Any]:
    column = table.columns.get(name)
    if column is None:
        raise ValueError(f"table {table.fullname!r} has no column {name!r}")
    return column


def type_adapter(column: Column[Any]) -> TypeAdapter[Any] | None:
    """Return what converts text and JSON values to *column*'s Python type, or None if it has none."""
    try:
        python_type = column.type.python_type
    except NotImplementedError:
        return None  # a type SQLAlchemy has no Python equivalent for: leave it to the driver
    return TypeAdapter(python_type, config=ConfigDict(coerce_numbers_to_str=True))


def coerce(column: Column[Any], value: Any) -> Any:
    """Convert a filter's JSON value to *column*'s Python type (``"2027-01-01"`` to a date, and so on)."""
    adapter = type_adapter(column)
    if adapter is None:
        return value
    try:
        return adapter.validate_python(value)
    except ValidationError as exc:
        reason = exc.errors()[0]["msg"]
        raise ValueError(f"filter on {column.name!r}: {value!r} does not fit the column: {reason}") from exc


def is_transient(exc: BaseException) -> bool:
    """Whether *exc* is a lost or refused connection, which may work if tried again."""
    if isinstance(exc, DBAPIError):
        return exc.connection_invalidated or isinstance(exc, OperationalError)
    return isinstance(exc, CONNECTION_ERRORS)
