"""The order to write rows in when they refer to each other through foreign keys of their own table."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Collection, Mapping, Sequence

__all__ = ["Reference", "in_order"]

#: Each column of a foreign key from a table to itself, with the column it refers to.
Reference = tuple[tuple[str, str], ...]


def in_order(
    rows: Sequence[Mapping[str, Any]], references: Collection[Reference], keys: Sequence[str] = ()
) -> list[list[int]]:
    """
    Return the positions of *rows* in groups, each to be written after the groups it refers to.

    Rows share a group only if each needs the others, so if one of them cannot be written, none can.
    Rows with the same *keys*, or the same value of columns that are referred to, keep their order.
    Values are compared as they are bound.
    """
    needs: list[set[int]] = [set() for _ in rows]
    targets = {tuple(to for _, to in reference) for reference in references}
    for columns in {*targets, *([tuple(keys)] if keys else [])}:
        latest: dict[tuple[Any, ...], int] = {}
        for i, row in enumerate(rows):
            if (value := _values(row, columns)) is not None:
                if value in latest:
                    needs[i].add(latest[value])
                latest[value] = i
        for reference in references:
            if tuple(to for _, to in reference) == columns:
                for i, row in enumerate(rows):
                    wanted = _values(row, [name for name, _ in reference])
                    if wanted is not None and wanted in latest:
                        needs[i].add(latest[wanted])
    return _components(needs)


def _values(row: Mapping[str, Any], columns: Sequence[str]) -> tuple[Any, ...] | None:
    """Return *row*'s values of *columns*; None if any is NULL or not in the file, which refers to nothing."""
    values = tuple(row.get(name) for name in columns)
    return None if None in values else values


def _components(needs: Sequence[Collection[int]]) -> list[list[int]]:
    """Return the strongly connected components of a graph, each after those it needs (Tarjan's algorithm)."""
    found: dict[int, int] = {}  # when each node was first seen
    lowest: dict[int, int] = {}  # the first seen of the nodes known to be in its component
    open_: list[int] = []  # the nodes seen whose component is not complete
    components: list[list[int]] = []
    for start in range(len(needs)):
        path = [] if start in found else [(start, iter(sorted(needs[start])))]
        while path:
            node, rest = path[-1]
            if node not in found:
                found[node] = lowest[node] = len(found)
                open_.append(node)
            for needed in rest:
                if needed not in found:
                    path.append((needed, iter(sorted(needs[needed]))))
                    break
                lowest[node] = min(lowest[node], lowest[needed])
            else:
                path.pop()
                if path:
                    above = path[-1][0]
                    lowest[above] = min(lowest[above], lowest[node])
                if lowest[node] == found[node]:
                    component: list[int] = []
                    while not component or component[-1] != node:
                        component.append(open_.pop())
                        lowest[component[-1]] = len(needs)  # so that no other takes it for its own
                    components.append(sorted(component))
    return components
