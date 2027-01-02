"""Values and types as each database wants them: what :mod:`~jobbers.contrib.csv.codecs` is built from."""

from __future__ import annotations

import base64
import datetime as dt
import decimal
import enum
import re
import uuid
from decimal import Decimal
from ipaddress import IPv4Address, IPv4Interface, IPv4Network, IPv6Address, IPv6Interface, IPv6Network
from typing import TYPE_CHECKING, Any

from pydantic import TypeAdapter
from sqlalchemy import Text, and_, case, func, literal, type_coerce
from sqlalchemy.types import UserDefinedType

if TYPE_CHECKING:
    from collections.abc import Callable

    from sqlalchemy import Column, ColumnElement

__all__ = [
    "PostgresType",
    "SQLiteNumeric",
    "encode_value",
    "exact_sqlite_number",
    "postgres_text",
    "same_sqlite_time",
    "sqlite_text",
]


def encode_value(value: Any) -> str:
    """Return *value*, a basic type's and not None, as it is written to a cell."""
    match value:
        case enum.Enum():
            return encode_value(value.value)
        case str():
            return value
        case bool():
            return "true" if value else "false"
        case int() | float() | uuid.UUID():
            return str(value)
        case Decimal():
            return format(value, "f")  # str() gives 1E+2 for some
        case dt.date() | dt.time():  # a datetime is a date
            return value.isoformat()
        case dt.timedelta():  # str() of a negative one reads back as another value
            return str(TypeAdapter(dt.timedelta).dump_python(value, mode="json"))
        case bytes() | memoryview():
            return base64.b64encode(value).decode("ascii")
        case _:
            raise ValueError(f"cannot write a {type(value).__name__} to a cell")


def postgres_text(value: Any) -> str:
    """Return PostgreSQL's text for *value*, which a ``CsvMapping`` model or a filter gave."""
    match value:
        case enum.Enum():
            return postgres_text(value.value)
        case Decimal():
            return str(value)  # written out, 1E+999999999 would fill the memory
        case dt.timedelta():  # as encode_value writes it, PostgreSQL misreads a negative one
            return f"{value.days} days {value.seconds} seconds {value.microseconds} microseconds"
        case bytes() | memoryview():
            return "\\x" + value.hex()
        case list() | tuple():
            return "{" + ",".join(map(_array_element, value)) + "}"
        case (
            IPv4Address() | IPv4Interface() | IPv4Network() | IPv6Address() | IPv6Interface() | IPv6Network()
        ):
            return str(value)
        case _:
            return encode_value(value)


def _array_element(value: Any) -> str:
    if value is None:
        return "NULL"
    text = postgres_text(value)
    if isinstance(value, (list, tuple)):
        return text
    escaped = text.replace("\\", "\\\\").replace('"', '\\"')
    return f'"{escaped}"'


def _sqlite_number(value: Decimal) -> int | float:
    """Return the number SQLite stores for *value*, which may not equal it."""
    whole = value.is_finite() and value == value.to_integral_value() and abs(value) < 2**63
    return int(value) if whole else float(value)  # only a 64-bit integer survives as one


def exact_sqlite_number(value: Decimal) -> int | float:
    """Return the number SQLite stores for *value*; raise ValueError if it is another."""
    stored = _sqlite_number(value)
    if Decimal(repr(stored)) != value:
        raise ValueError(f"has more digits than SQLite can store: it would become {stored}")
    return stored


_NUMBER = re.compile(r"\s*[+-]?(\d+\.?\d*|\.\d+)(e[+-]?\d+)?\s*", re.IGNORECASE | re.ASCII)


def sqlite_text(text: str) -> str:
    """Return what *text* reads back as from a SQLite column it has given a number's affinity, such as JSON."""
    if not _NUMBER.fullmatch(text):
        return text
    try:
        return str(_sqlite_number(Decimal(text.strip())))
    except ArithmeticError:  # an exponent not even Decimal can hold
        return str(float(text))


def same_sqlite_time(column: Column[Any], value: dt.datetime | dt.time) -> ColumnElement[bool]:
    """
    Return the condition that *column* holds the same time as *value*.

    SQLite keeps a time as text, and what wrote it chose the form: CURRENT_TIMESTAMP leaves out
    the fraction that SQLAlchemy always writes, and others put a T before the time.
    """

    def _parts(text: ColumnElement[Any]) -> tuple[ColumnElement[Any], ColumnElement[Any]]:
        point = func.instr(text, ".")  # strftime keeps milliseconds at most, so compare fractions as text
        fraction = case((point > 0, func.rtrim(func.substr(text, point + 1), "0")), else_="")
        return func.strftime("%Y-%m-%d %H:%M:%S", text), fraction

    stored, wanted = _parts(type_coerce(column, Text)), _parts(literal(value.isoformat(), Text))
    return and_(stored[0] == wanted[0], stored[1] == wanted[1])


class SQLiteNumeric(UserDefinedType[Decimal]):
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
            return _sqlite_number(value)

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


class PostgresType(UserDefinedType[Any]):
    """A PostgreSQL type by the name the server gave for it."""

    cache_ok = True

    def __init__(self, name: str) -> None:
        self.name = name

    def get_col_spec(self, **kw: Any) -> str:
        return self.name
