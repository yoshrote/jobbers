"""
How each column's values are written to a cell, read from one, and compared with a filter.

One :class:`Codec` per column does all three, so that what an export writes an import reads
back. Its subclasses are for the kinds of column with rules of their own. A type none of them
can carry is refused by name.

The databases differ in one way for every type: a value goes to PostgreSQL as text, for the
server to read as the column's base type without its length. So nothing its driver or a cast
would change is changed, and the column itself checks the length.
"""

from __future__ import annotations

import base64
import datetime as dt
import enum
import math
import re
from decimal import Decimal
from functools import cached_property
from typing import TYPE_CHECKING, Annotated, Any, ClassVar

from pydantic import AllowInfNan, ConfigDict, TypeAdapter, ValidationError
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
    bindparam,
    cast,
    func,
    literal,
    type_coerce,
)
from sqlalchemy.types import NullType

from jobbers.contrib.csv.values import (
    PostgresType,
    SQLiteNumeric,
    encode_value,
    exact_sqlite_number,
    postgres_text,
    same_sqlite_time,
    sqlite_text,
)

if TYPE_CHECKING:
    from sqlalchemy import Column, ColumnElement
    from sqlalchemy.types import TypeEngine

__all__ = ["PG_TYPE", "UNKNOWN_TYPE", "Codec", "codec_for"]

#: Key in ``Column.info`` for PostgreSQL's own name of the column's type, or a domain's base type.
PG_TYPE = "pg_type"

#: The key in ``Column.info`` for the declared type of a SQLite column SQLAlchemy has no type for.
UNKNOWN_TYPE = "unknown_type"


class Codec:
    """A column of a basic type, whose values are checked by pydantic."""

    #: Whether a model's value for the column is what the model serializes its field to.
    serialized = False

    def __init__(self, column: Column[Any], dialect: str) -> None:
        self.column = column
        self._sqlite = dialect == "sqlite"
        self._pg_type: str | None = column.info.get(PG_TYPE)
        self._bound_type: TypeEngine[Any] = Text() if self._pg_type else column.type

    # Out of the database

    def selected(self) -> ColumnElement[Any]:
        """Return what an export selects; ``encode`` takes its value."""
        return self.column

    def encode(self, value: Any) -> str:
        """Return the cell for a selected *value* that is not None."""
        # SQLite keeps any type in any column, and base64 cannot be told from other text.
        if isinstance(value, (bytes, memoryview)) != isinstance(self.column.type, LargeBinary):
            raise ValueError(
                f"column {self.column.name!r}: cannot write a {type(value).__name__} from a "
                f"{self.column.type!r} column"
            )
        return encode_value(value)

    def _as_stored(self) -> ColumnElement[Any]:
        """Return the column without its type, whose reading of a value SQLite let in may hide what it is."""
        return type_coerce(self.column, NullType()).label(self.column.name)

    def _unreadable(self, value: Any, why: str) -> ValueError:
        return ValueError(f"column {self.column.name!r}: cannot write {value!r} to a cell: {why}")

    # Into it

    def convert(self, value: Any) -> Any:
        """
        Return what to bind for *value*; raise ValueError if the column cannot hold it as it is.

        A cell, a filter's value and one a ``CsvMapping`` model made all take this one way in.
        """
        checked = self._checked(value.value if isinstance(value, enum.Enum) else value)
        return postgres_text(checked) if self._pg_type else checked

    def for_model(self, cell: str) -> Any:
        """Return what a ``CsvMapping`` model is given for *cell*: its text, unless that is an encoding."""
        return cell

    def from_model(self, value: Any) -> Any:
        """Return what to bind for a value a ``CsvMapping`` model made."""
        return self.convert(value)

    def parameter(self, key: str) -> ColumnElement[Any]:
        """Return the expression for a bound value that ``convert`` or ``from_model`` returned."""
        return self._as_column(bindparam(key, type_=self._bound_type))

    def equals(self, value: Any) -> ColumnElement[bool]:
        """Return the condition that the column equals a filter's *value*."""
        return self.column == self._as_column(literal(self.convert(value), self._bound_type))

    def _as_column(self, bound: ColumnElement[Any]) -> ColumnElement[Any]:
        return cast(bound, PostgresType(self._pg_type)) if self._pg_type else bound

    def _checked(self, value: Any) -> Any:
        """Return *value* as the column's Python type; raise ValueError if it would not be the same."""
        try:
            return self._adapter.validate_python(value)
        except ValidationError as exc:
            raise ValueError(exc.errors()[0]["msg"]) from exc

    @cached_property
    def _adapter(self) -> TypeAdapter[Any]:
        kind = self.column.type.python_type
        # NaN is a value PostgreSQL's numeric can hold; pydantic refuses it unless told.
        return TypeAdapter(
            Annotated[Decimal, AllowInfNan(True)] if kind is Decimal else kind,
            config=ConfigDict(coerce_numbers_to_str=True),
        )


class NumberCodec(Codec):
    """A column of floats or decimals, either of which may not hold the number it is given."""

    def for_model(self, cell: str) -> Any:
        if _is_number(cell) and isinstance(self.column.type, Float):
            self._check_range(cell, float(cell))  # the model's own float would not show it
        return cell

    @staticmethod
    def _check_range(value: Any, number: float) -> None:
        digits = str(value).lower().partition("e")[0]
        became_infinite = math.isinf(number) and re.search("[0-9]", digits)
        became_zero = number == 0 and re.search("[1-9]", digits)
        if became_infinite or became_zero:
            raise ValueError(f"is outside the range of a float: it would become {number}")

    def _checked(self, value: Any) -> Any:
        number = super()._checked(value)
        if self._sqlite and math.isnan(number):
            raise ValueError("may not be NaN, which SQLite stores as NULL")
        if isinstance(number, float):
            self._check_range(value, number)
        elif isinstance(self.column.type, SQLiteNumeric):
            exact_sqlite_number(number)
        return number


class BinaryCodec(Codec):
    """A binary column, whose cells are base64."""

    def selected(self) -> ColumnElement[Any]:
        return self._as_stored()

    def for_model(self, cell: str) -> Any:
        return self._checked(cell)

    def _checked(self, value: Any) -> Any:
        return base64.b64decode(value, validate=True) if isinstance(value, str) else super()._checked(value)


class BooleanCodec(Codec):
    """
    A column of booleans, which may be given as any of the words pydantic reads as one.

    They are stored as booleans, but SQLite lets others store the words themselves. SQLAlchemy reads
    each of those as true, so an export and a filter go by what is stored.
    """

    #: The words for each, in lower case; those pydantic takes.
    WORDS: ClassVar[dict[bool, tuple[str, ...]]] = {
        False: ("0", "f", "false", "n", "no", "off"),
        True: ("1", "t", "true", "y", "yes", "on"),
    }

    def selected(self) -> ColumnElement[Any]:
        return self._as_stored() if self._sqlite else self.column

    def encode(self, value: Any) -> str:
        try:
            return encode_value(self._checked(value))
        except ValueError as exc:
            raise self._unreadable(value, str(exc)) from exc

    def equals(self, value: Any) -> ColumnElement[bool]:
        if not self._sqlite:
            return super().equals(value)
        return func.lower(type_coerce(self.column, Text)).in_(self.WORDS[self.convert(value)])


class TimeCodec(Codec):
    """A column of dates, times or both."""

    _DATE = r"\d{4,6}-\d\d-\d\d"
    _CLOCK = r"\d\d:\d\d(:[0-5]\d(\.\d+)?)?(?P<offset>Z|[+-]\d\d(:?\d\d(:\d\d)?)?)?"

    def __init__(self, column: Column[Any], dialect: str) -> None:
        super().__init__(column, dialect)
        kind = column.type
        self._clock_only = isinstance(kind, Time)
        self._zoned: bool | None = kind.timezone if isinstance(kind, (DateTime, Time)) else None
        text = self._DATE if self._zoned is None else f"{self._DATE}[T ]{self._CLOCK}"
        self._iso = re.compile(self._CLOCK if self._clock_only else f"{text}( BC)?")

    def selected(self) -> ColumnElement[Any]:
        if self._sqlite:
            return self._as_stored()
        if not self._pg_type:
            return self.column
        # Not through asyncpg, which gives infinity as Python's last date. to_json writes ISO 8601,
        # whatever the server's DateStyle, but for the minutes of a time's offset.
        text: ColumnElement[Any] = func.trim(cast(func.to_json(self.column), Text), '"')
        if self._clock_only and self._zoned:
            text = func.regexp_replace(text, r"([+-]\d\d)$", r"\1:00")
        return text.label(self.column.name)

    def encode(self, value: Any) -> str:
        if not self._sqlite:
            return super().encode(value)
        try:
            self._refuse_finer(value)
            return super().encode(self.column.type.python_type.fromisoformat(value))
        except (TypeError, ValueError) as exc:
            raise self._unreadable(value, str(exc)) from exc

    def for_model(self, cell: str) -> Any:
        if not self._is_infinite(cell):
            self._refuse_misread(cell)  # the model would make a time of it, and nothing would show that
        return cell

    def from_model(self, value: Any) -> Any:
        if self._sqlite and isinstance(value, dt.datetime) and value.utcoffset() == dt.timedelta(0):
            # SQLite has no time zone columns, so a model that keeps its times in UTC says so here.
            value = value.replace(tzinfo=None)
        return self.convert(value)

    def equals(self, value: Any) -> ColumnElement[bool]:
        if self._sqlite and self._zoned is not None:
            return same_sqlite_time(self.column, self.convert(value))
        return super().equals(value)

    def _checked(self, value: Any) -> Any:
        if self._pg_type and isinstance(value, str):
            # PostgreSQL knows times Python does not, such as 24:00 and the year 10000. It also
            # takes "tomorrow" and 01/02/2027, so only what is plainly ISO 8601 is left to it.
            if self._is_infinite(value):
                return value
            self._refuse_finer(value)
            if match := self._iso.fullmatch(value):
                self._check_offset(bool(match.groupdict().get("offset")))
                return value
        self._refuse_misread(value)
        time = super()._checked(value)
        self._check_offset(getattr(time, "tzinfo", None) is not None)
        return time

    def _is_infinite(self, value: Any) -> bool:
        return bool(self._pg_type) and not self._clock_only and value in ("infinity", "-infinity")

    def _refuse_misread(self, value: Any) -> None:
        """Raise ValueError if pydantic would read *value* as another time."""
        self._refuse_finer(value)
        if _is_number(value):
            # Pydantic reads it as a Unix timestamp: 20270101 is a day in 1970.
            raise ValueError("must be in ISO 8601 form, such as 2027-01-31 or 12:30:00, not a number")

    @staticmethod
    def _refuse_finer(value: Any) -> None:
        # Python cuts the rest off, and PostgreSQL rounds it.
        if isinstance(value, str) and re.search(r"[.,]\d{6}\d*[1-9]", value, re.ASCII):
            raise ValueError("is finer than a microsecond, the most a time can keep")

    def _check_offset(self, given: bool) -> None:
        # Left alone, SQLite drops an offset, and PostgreSQL takes a time without one to be in
        # its own time zone: both a different moment from the one asked for.
        if self._zoned and not given:
            raise ValueError("needs a UTC offset, such as +00:00, as the column has a time zone")
        if not self._zoned and given:
            raise ValueError("may not have a UTC offset, as the column has no time zone")


class TextCodec(Codec):
    """A column of any other PostgreSQL type, carried as PostgreSQL's own text for it."""

    def selected(self) -> ColumnElement[Any]:
        return cast(self.column, Text).label(self.column.name)

    def _checked(self, value: Any) -> Any:
        try:
            return postgres_text(value)
        except ValueError as exc:
            raise ValueError(
                f"needs PostgreSQL's text for a {self._pg_type}, not a {type(value).__name__}"
            ) from exc


class JsonCodec(Codec):
    """
    A JSON column, carried as text, which the app does not look into.

    What the documents hold is up to a ``CsvMapping`` model, which may declare the field ``Json``.
    """

    serialized = True

    def __init__(self, column: Column[Any], dialect: str) -> None:
        super().__init__(column, dialect)
        self._bound_type = Text()

    def selected(self) -> ColumnElement[Any]:
        return self._text().label(self.column.name)

    def equals(self, value: Any) -> ColumnElement[bool]:
        return self._text() == literal(self.convert(value), Text)

    def _text(self) -> ColumnElement[Any]:
        return cast(self.column, Text) if self._pg_type else type_coerce(self.column, Text)

    def _checked(self, value: Any) -> Any:
        if not isinstance(value, str):
            raise ValueError(f"needs the text of a JSON document, not a {type(value).__name__}")
        if self._sqlite and (stored := sqlite_text(value)) != value:
            raise ValueError(f"is a number SQLite would not keep as it is: it would become {stored}")
        return value


def _is_number(value: Any) -> bool:
    if isinstance(value, str):
        try:
            float(value)
        except ValueError:
            return False
        return True
    return isinstance(value, (int, float, Decimal))


#: PostgreSQL's types whose casts cut a text that is too long, whether or not they are given a length.
_CUTTING = ('"char"', "name")

#: The codec for each kind of column; the first that matches is used.
_CODECS: tuple[tuple[tuple[type[TypeEngine[Any]], ...], type[Codec]], ...] = (
    ((JSON,), JsonCodec),
    ((LargeBinary,), BinaryCodec),
    ((Date, DateTime, Time), TimeCodec),
    ((Float, Numeric, SQLiteNumeric), NumberCodec),
    ((Boolean,), BooleanCodec),
    ((Integer, String, Uuid), Codec),
)


def codec_for(column: Column[Any], dialect: str) -> Codec:
    """Return *column*'s codec; raise ValueError, naming it, if its type has none."""
    if unknown := column.info.get(UNKNOWN_TYPE):
        raise ValueError(
            f"column {column.name!r} is declared {unknown}, which is not a type SQLite or SQLAlchemy knows, "
            "and SQLite may store its text as a number; leave it out, or declare it with a known type such as TEXT"
        )
    if column.info.get(PG_TYPE, "").removesuffix("[]") in _CUTTING:
        raise ValueError(
            f"column {column.name!r} has PostgreSQL's internal type {column.info[PG_TYPE]}, which cuts a text "
            "that is too long; leave it out, or declare it text"
        )
    for kinds, codec in _CODECS:
        if isinstance(column.type, kinds):
            return codec(column, dialect)
    if column.info.get(PG_TYPE):
        return TextCodec(column, dialect)
    if isinstance(column.type, Interval):
        return Codec(column, dialect)
    raise ValueError(
        f"column {column.name!r} has a type the csv app cannot write to a cell ({column.type!r}); leave it out"
    )
