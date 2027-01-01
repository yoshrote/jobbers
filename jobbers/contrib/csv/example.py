"""The ``csv`` app's example: the ``example_widgets`` table and the model its rows are imported with."""

from __future__ import annotations

import datetime as dt
from decimal import Decimal  # noqa: TC003 -- pydantic reads it at runtime
from typing import Annotated

from pydantic import AfterValidator, BaseModel, Field
from sqlalchemy import Boolean, Column, DateTime, Integer, MetaData, Numeric, String, Table

from jobbers.contrib.csv.mapping import CsvMapping

__all__ = ["EXAMPLE_MAPPING", "WidgetRow", "example_widgets"]

example_widgets = Table(
    "example_widgets",
    MetaData(),
    Column("id", Integer, primary_key=True),
    Column("sku", String(64), nullable=False, unique=True),
    Column("name", String(200), nullable=False),
    Column("price", Numeric(10, 2), nullable=False),
    Column("quantity", Integer, nullable=False),
    Column("active", Boolean, nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False),
)


def _in_utc(value: dt.datetime) -> dt.datetime:
    # SQLite stores no offset, so a time it gives back is UTC, and only UTC may go in.
    return value.replace(tzinfo=dt.UTC) if value.tzinfo is None else value.astimezone(dt.UTC)


class WidgetRow(BaseModel):
    """One ``example_widgets`` row, with rules its column types don't express."""

    id: int
    sku: Annotated[str, Field(pattern=r"^[A-Z0-9-]+$", max_length=64)]
    name: Annotated[str, Field(min_length=1, max_length=200)]
    price: Annotated[Decimal, Field(ge=0, max_digits=10, decimal_places=2)]
    quantity: Annotated[int, Field(ge=0)]
    active: bool
    created_at: Annotated[dt.datetime, AfterValidator(_in_utc)]


EXAMPLE_MAPPING = CsvMapping(table=example_widgets.name, model=WidgetRow)
