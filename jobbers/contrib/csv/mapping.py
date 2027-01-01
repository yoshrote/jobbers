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
    """Use *mapping* for its table, with or without its schema; a table can have only one."""
    current = _mappings.setdefault(mapping.table, mapping)
    if current != mapping:
        raise ValueError(
            f"table {mapping.table!r} already has a CsvMapping, to {current.model.__qualname__}; "
            f"cannot add one to {mapping.model.__qualname__}"
        )


def mapping_for(
    table: str, *, default_schema: str | None = None, any_case: bool = False
) -> CsvMapping | None:
    """
    Return the mapping for *table*, however either spells it.

    A name without a schema is in *default_schema*; *any_case* is for SQLite, which ignores case.
    """

    def _full(name: str) -> tuple[str | None, str]:
        schema, _, bare = (name.lower() if any_case else name).rpartition(".")
        return schema or default_schema, bare

    found = [mapping for name, mapping in _mappings.items() if _full(name) == _full(table)]
    if len({mapping.model for mapping in found}) > 1:
        raise ValueError(
            f"table {table!r} has more than one CsvMapping: {', '.join(repr(m.table) for m in found)}"
        )
    return found[0] if found else None
