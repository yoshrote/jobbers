"""
Typed rows for ``csv.import``: a pydantic model for a table, in place of its column types.

An app whose table should be importable registers one from a startup hook, which runs after
the ``csv`` app is loaded if it lists ``csv`` in ``requires_apps``::

    @app.on_startup(processes={"worker"})
    async def make_orders_importable() -> None:
        add_mapping(CsvMapping(table="orders", model=OrderRow))
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pydantic import BaseModel

__all__ = ["CsvMapping", "add_mapping", "mapping_for"]


@dataclass(frozen=True)
class CsvMapping:
    """
    Check and convert the rows imported into *table* with *model*.

    *model*'s field names are column names. It is given each row's cells as text (``None`` for
    NULL), and what it makes of them is what is written. A row it refuses is rejected.
    """

    table: str
    model: type[BaseModel]


_mappings: dict[str, CsvMapping] = {}


def add_mapping(mapping: CsvMapping) -> None:
    """Use *mapping* for its table, named as in ``writable_tables``; a table can have only one."""
    current = _mappings.setdefault(mapping.table, mapping)
    if current != mapping:
        raise ValueError(
            f"table {mapping.table!r} already has a CsvMapping, to {current.model.__qualname__}; "
            f"cannot add one to {mapping.model.__qualname__}"
        )


def mapping_for(table: str) -> CsvMapping | None:
    return _mappings.get(table)
