"""
How each column's values are written to a cell, read from one, and compared with a filter.

One :class:`Codec` per column does all three, so that what an export writes an import reads
back. Basic types go through Python values. Every other PostgreSQL type (JSON, arrays, ranges,
intervals, ...) is carried as PostgreSQL's own text for it, which loses nothing and needs no
Python equivalent. A type neither way can carry is refused by name.
"""

from __future__ import annotations

import base64
import datetime as dt
import decimal
import enum
import json
import math
import uuid
from decimal import Decimal
from ipaddress import IPv4Address, IPv4Interface, IPv4Network, IPv6Address, IPv6Interface, IPv6Network
from typing import TYPE_CHECKING, Annotated, Any

from pydantic import AllowInfNan, ConfigDict, TypeAdapter, ValidationError
from pydantic_core import to_jsonable_python
from sqlalchemy import (
    JSON,
    Boolean,
    Date,
    DateTime,
    Float,
    Integer,
    Interval,
    LargeBinary,
    Numeric,
    String,
    Text,
    Time,
    Uuid,
    and_,
    bindparam,
    case,
    cast,
    func,
    literal,
    type_coerce,
)
from sqlalchemy.types import UserDefinedType

if TYPE_CHECKING:
    from collections.abc import Callable

    from sqlalchemy import Column, ColumnElement

__all__ = ["PG_TYPE", "Codec", "SQLiteNumeric", "TextCodec", "codec_for", "encode_value"]

#: Key in ``Column.info`` for PostgreSQL's own name of the column's type.
PG_TYPE = "pg_type"

_BASIC = (Boolean, Date, DateTime, Float, Integer, LargeBinary, Numeric, String, Time, Uuid)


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


def _postgres_text(value: Any) -> str:
    """Return PostgreSQL's text for *value*, which a ``CsvMapping`` model or a filter gave."""
    match value:
        case enum.Enum():
            return _postgres_text(value.value)
        case dt.timedelta():  # as encode_value writes it, PostgreSQL misreads a negative one
            return f"{value.days} days {value.seconds} seconds {value.microseconds} microseconds"
        case bytes() | memoryview():
            return "\\x" + value.hex()
        case dict():
            return json.dumps(value, default=str)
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
    text = _postgres_text(value)
    if isinstance(value, (list, tuple)):
        return text
    escaped = text.replace("\\", "\\\\").replace('"', '\\"')
    return f'"{escaped}"'


def _sqlite_number(value: Decimal) -> int | float:
    """Return the number SQLite stores for *value*, which may not equal it."""
    whole = value.is_finite() and value == value.to_integral_value() and abs(value) < 2**63
    return int(value) if whole else float(value)  # only a 64-bit integer survives as one


def _same_sqlite_time(column: Column[Any], value: dt.datetime | dt.time) -> ColumnElement[bool]:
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


class _PgType(UserDefinedType[Any]):
    """A PostgreSQL type by the name the server gave for it."""

    cache_ok = True

    def __init__(self, name: str) -> None:
        self.name = name

    def get_col_spec(self, **kw: Any) -> str:
        return self.name


def _is_number(value: Any) -> bool:
    if isinstance(value, str):
        try:
            float(value)
        except ValueError:
            return False
        return True
    return isinstance(value, (int, float, Decimal))


class Codec:
    """A column of a basic type, whose values are Python objects."""

    def __init__(self, column: Column[Any], dialect: str) -> None:
        self.column = column
        self._dialect = dialect
        # NaN is a value PostgreSQL's numeric can hold; pydantic refuses it unless told.
        adapter: TypeAdapter[Any] = TypeAdapter(
            self._python_type(column), config=ConfigDict(coerce_numbers_to_str=True)
        )
        self._validate = adapter.validate_python

    @staticmethod
    def _python_type(column: Column[Any]) -> Any:
        kind = column.type.python_type
        return Annotated[Decimal, AllowInfNan(True)] if kind is Decimal else kind

    def selected(self) -> ColumnElement[Any]:
        """Return what an export selects; ``encode`` takes its value."""
        return self.column

    def encode(self, value: Any) -> str:
        """Return the cell for a selected *value* that is not None."""
        try:
            return encode_value(value)
        except ValueError as exc:
            raise ValueError(f"column {self.column.name!r}: {exc}") from exc

    def parameter(self, key: str) -> ColumnElement[Any]:
        """Return the expression for a bound value that ``convert`` or ``decode`` returned."""
        return bindparam(key, type_=self.column.type)

    def convert(self, value: Any) -> Any:
        """
        Return the value to bind for *value*; raise ValueError if the column cannot hold it as it is.

        Every value takes this one way in: a cell's, a filter's, and one a ``CsvMapping`` model made.
        """
        if isinstance(value, enum.Enum):
            value = value.value
        if isinstance(self.column.type, LargeBinary) and isinstance(value, str):
            return base64.b64decode(value, validate=True)
        return self._checked(value)

    def decode(self, cell: str) -> Any:
        """Return the value to bind for *cell*."""
        return self.convert(cell)

    def for_model(self, cell: str) -> Any:
        """Return what a ``CsvMapping`` model is given for *cell*: its text, unless that is an encoding."""
        return self.convert(cell) if isinstance(self.column.type, LargeBinary) else cell

    def from_model(self, value: Any) -> Any:
        """Return the value to bind for one a ``CsvMapping`` model made."""
        if (
            self._dialect == "sqlite"
            and isinstance(value, dt.datetime)
            and value.utcoffset() == dt.timedelta(0)
        ):
            # SQLite has no time zone columns, so a model that keeps its times in UTC says so here.
            value = value.replace(tzinfo=None)
        return self.convert(value)

    def equals(self, value: Any) -> ColumnElement[bool]:
        """Return the condition that the column equals a filter's *value*."""
        converted = self.convert(value)
        if pg_type := self.column.info.get(PG_TYPE):
            # By the type's bare name. The column's own, such as NUMERIC(10, 2), would round the
            # value first, and so match rows that only come close.
            return self.column == cast(type_coerce(_postgres_text(converted), Text), _PgType(pg_type))
        if self._dialect == "sqlite" and isinstance(converted, (dt.datetime, dt.time)):
            return _same_sqlite_time(self.column, converted)
        return self.column == type_coerce(converted, self.column.type)

    def _checked(self, value: Any) -> Any:
        kind = self.column.type
        if isinstance(kind, (Date, DateTime, Time)) and _is_number(value):
            # Pydantic reads it as a Unix timestamp: 20270101 is a day in 1970.
            raise ValueError("must be in ISO 8601 form, such as 2027-01-31 or 12:30:00, not a number")
        try:
            result = self._validate(value)
        except ValidationError as exc:
            raise ValueError(exc.errors()[0]["msg"]) from exc
        self._check_storable(result)
        return result

    def _check_storable(self, value: Any) -> None:
        """Refuse a *value* that the database or its driver would change without an error."""
        if self._dialect == "sqlite" and isinstance(value, (float, Decimal)) and math.isnan(value):
            raise ValueError("may not be NaN, which SQLite stores as NULL")
        if isinstance(self.column.type, SQLiteNumeric) and isinstance(value, Decimal):
            stored = _sqlite_number(value)
            if Decimal(repr(stored)) != value:
                raise ValueError(f"has more digits than SQLite can store: it would become {stored}")
        kind = self.column.type
        if not isinstance(kind, (DateTime, Time)) or not isinstance(value, (dt.datetime, dt.time)):
            return
        # Left alone, SQLite drops an offset, and asyncpg reads a time without one in the
        # worker's own time zone: both a different moment from the one asked for.
        if kind.timezone and value.tzinfo is None:
            raise ValueError("needs a UTC offset, such as +00:00, as the column has a time zone")
        if not kind.timezone and value.tzinfo is not None:
            raise ValueError("may not have a UTC offset, as the column has no time zone")


class TextCodec(Codec):
    """A column carried as the database's own text for it."""

    def __init__(self, column: Column[Any], pg_type: str | None) -> None:
        self.column = column
        self._pg_type = pg_type
        self._json = isinstance(column.type, JSON)

    def selected(self) -> ColumnElement[Any]:
        # JSON is stored as text outside PostgreSQL; read as such, JSON's null is not SQL's NULL.
        text = cast(self.column, Text) if self._pg_type else type_coerce(self.column, Text)
        return text.label(self.column.name)

    def parameter(self, key: str) -> ColumnElement[Any]:
        value = bindparam(key, type_=Text)
        return cast(value, _PgType(self._pg_type)) if self._pg_type else value

    def decode(self, cell: str) -> Any:
        if self._json:
            json.loads(cell)
        return cell  # the database checks the rest

    def for_model(self, cell: str) -> Any:
        return json.loads(cell) if self._json else cell

    def from_model(self, value: Any) -> Any:
        return self.convert(value)

    def convert(self, value: Any) -> Any:
        if self._json:
            return json.dumps(to_jsonable_python(value, by_alias=False))
        try:
            return _postgres_text(value)
        except ValueError as exc:
            raise ValueError(
                f"needs PostgreSQL's text for a {self._pg_type}, not a {type(value).__name__}"
            ) from exc

    def equals(self, value: Any) -> ColumnElement[bool]:
        bound = type_coerce(self.convert(value), Text)
        return self.column == (cast(bound, _PgType(self._pg_type)) if self._pg_type else bound)


def codec_for(column: Column[Any], dialect: str) -> Codec:
    """Return *column*'s codec; raise ValueError, naming it, if its type has none."""
    pg_type = column.info.get(PG_TYPE)
    basic = isinstance(column.type, (*_BASIC, SQLiteNumeric))
    # asyncpg makes a month 30 days, so PostgreSQL's intervals are not basic.
    if basic or (isinstance(column.type, Interval) and pg_type is None):
        return Codec(column, dialect)
    if pg_type is not None or isinstance(column.type, JSON):
        return TextCodec(column, pg_type)
    raise ValueError(
        f"column {column.name!r} has a type the csv app cannot write to a cell ({column.type!r}); leave it out"
    )
