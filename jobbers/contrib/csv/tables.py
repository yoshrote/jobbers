"""
Database tables for the ``csv`` app: their definitions, their values and lost connections.

Databases and drivers differ in all three, and a difference missed here writes a wrong file
without an error, so the tasks leave them to this module.
"""

from __future__ import annotations

import datetime as dt
import decimal
import socket
from decimal import Decimal
from typing import TYPE_CHECKING, Any

from pydantic import ConfigDict, TypeAdapter, ValidationError
from sqlalchemy import DateTime, Float, MetaData, Numeric, Table, Time
from sqlalchemy.exc import DBAPIError, NoSuchTableError, OperationalError
from sqlalchemy.types import UserDefinedType

if TYPE_CHECKING:
    from collections.abc import Callable

    from sqlalchemy import Column, Connection

__all__ = ["check_offset", "coerce", "column_named", "is_transient", "reflect", "type_adapter"]

#: SQLSTATEs of a server that refused a connection or dropped one, besides class 08:
#: too many connections, shut down, crashed, starting up.
_CONNECTION_SQLSTATES = frozenset({"53300", "57P01", "57P02", "57P03"})


def is_transient(exc: BaseException) -> bool:
    """
    Whether *exc* is a lost or refused connection, which may work if tried again.

    By SQLSTATE as well as by class: a driver's own exceptions can arrive unwrapped
    (SQLAlchemy does not translate what asyncpg raises on connecting or while streaming).
    """
    if isinstance(exc, (ConnectionError, socket.gaierror, OperationalError)):
        return True
    if isinstance(exc, DBAPIError):
        return exc.connection_invalidated or (exc.orig is not None and is_transient(exc.orig))
    state = str(getattr(exc, "sqlstate", None) or "")
    return state.startswith("08") or state in _CONNECTION_SQLSTATES


class _SQLiteNumeric(UserDefinedType[Decimal]):
    """
    A SQLite ``NUMERIC`` column, read exactly as stored.

    SQLite has no decimal type: it stores an integer or a float. SQLAlchemy formats either as a
    float with a fixed number of digits, which changes large integers and small fractions.
    """

    cache_ok = True

    def __init__(self, scale: int | None) -> None:
        self.scale = scale

    @property
    def python_type(self) -> type[Any]:
        return Decimal

    def bind_processor(self, dialect: Any) -> Callable[[Any], Any]:
        def _bind(value: Any) -> Any:
            if not isinstance(value, Decimal):
                return value
            # Only a 64-bit integer survives as one.
            whole = value.is_finite() and value == value.to_integral_value() and abs(value) < 2**63
            return int(value) if whole else float(value)

        return _bind

    def result_processor(self, dialect: Any, coltype: object) -> Callable[[Any], Any]:
        def _result(value: Any) -> Any:
            if not isinstance(value, (int, float)):
                return value  # NULL, or text SQLite let into the column
            number = Decimal(repr(value))
            if self.scale is None or not number.is_finite():
                return number
            # 1.5 in a NUMERIC(10, 2) is 1.50, as other databases give it, if nothing is lost.
            with decimal.localcontext(prec=400):
                scaled = number.quantize(Decimal(1).scaleb(-self.scale))
            return scaled if scaled == number else number

        return _result


def reflect(conn: Connection, name: str) -> Table:
    """Load the definition of table *name*, and of no other."""
    schema, _, bare = name.rpartition(".")
    try:
        # resolve_fks=False: the default also loads every table a foreign key points at,
        # which allowed_tables may not list.
        table = Table(bare, MetaData(), schema=schema or None, autoload_with=conn, resolve_fks=False)
    except NoSuchTableError as exc:
        raise ValueError(f"table {name!r} is in allowed_tables but not in the database") from exc
    if conn.dialect.name == "sqlite":
        for column in table.columns:
            if isinstance(column.type, Numeric) and not isinstance(column.type, Float):
                column.type = _SQLiteNumeric(column.type.scale)
    return table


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


def check_offset(column: Column[Any], value: Any) -> Any:
    """
    Return *value*, unless it is a time whose UTC offset *column* cannot take; then raise ValueError.

    Left alone, SQLite drops an offset, and asyncpg reads a time without one in the worker's
    own time zone. Both then mean a different moment from the one asked for.
    """
    if not isinstance(column.type, (DateTime, Time)) or not isinstance(value, (dt.datetime, dt.time)):
        return value
    if column.type.timezone and value.tzinfo is None:
        raise ValueError("needs a UTC offset, such as +00:00, as the column has a time zone")
    if not column.type.timezone and value.tzinfo is not None:
        raise ValueError("may not have a UTC offset, as the column has no time zone")
    return value


def coerce(column: Column[Any], value: Any) -> Any:
    """Convert a filter's JSON value to *column*'s Python type (``"2027-01-01"`` to a date, and so on)."""
    adapter = type_adapter(column)
    if adapter is None:
        return value
    try:
        return check_offset(column, adapter.validate_python(value))
    except ValueError as exc:
        reason = exc.errors()[0]["msg"] if isinstance(exc, ValidationError) else str(exc)
        raise ValueError(f"filter on {column.name!r}: {value!r} does not fit the column: {reason}") from exc
