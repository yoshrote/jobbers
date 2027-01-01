"""
Filling a DAG template's queues in: the user of an app's sample DAG picks their own.

A template is an ordinary mermaid diagram. Its queues are the ``|labels|`` on its edges,
and a task or router parameter names one with a ``$``:

    P --> R{"sms.pick_provider@1(bulk_queue=$sms_bulk)"}
    R -->|sms_bulk| B["sms.send@1"]

``fill_queues`` renames a queue in both places at once, so a router that selects by queue
keeps matching its candidate. It reads the text with the parser's own patterns, and changes
nothing but the names: comments, node text and layout stay as the author wrote them.
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING

from jobbers.models.dag import collect_queues
from jobbers.models.queue_config import QUEUE_NAME_RE
from jobbers.utils.mermaid_dag import (
    _EDGE_SPLIT_RE,
    _LABEL_RE,
    _NODE_RE,
    _ROUTER_NODE_RE,
    _SKIP_LINE_RE,
    _START_NODE_RE,
    _STATUS_SUFFIX_RE,
    MermaidParseError,
    _iter_param_spans,
    _parse_param_value,
    parse_mermaid_dag,
)

if TYPE_CHECKING:
    from collections.abc import Iterator, Mapping

# A parameter whose whole value is a queue reference; "Costs $5" is only text.
_QUEUE_REF_RE = re.compile(r"\$([a-zA-Z_][a-zA-Z0-9_]*)")

# Stands in for "default" when looking for nodes that run there only for want of a label.
_PROBE_QUEUE = "jobbers__probe"


class QueueFillError(ValueError):
    """The chosen queues cannot be filled into the diagram."""


class _QueueUse:
    """One place a diagram names a queue: ``text[start:end]``."""

    def __init__(self, start: int, end: int, queue: str, *, param: str | None) -> None:
        self.start = start
        self.end = end
        self.queue = queue
        self.param = param  # the parameter it is the value of; None for an edge label


def fillable_queues(text: str) -> list[str]:
    """
    Return the queues ``fill_queues`` can replace in *text*, in the order they first appear.

    Those are the ones its edge labels name, except a ``default`` that some node also runs
    on for want of a label: a replacement would move only the labelled ones.
    """
    named = dict.fromkeys(use.queue for use in _queue_uses(text) if use.param is None)
    if "default" in named and _has_unlabelled_default(text):
        del named["default"]
    return list(named)


def param_queue_refs(text: str) -> list[str]:
    """Return the queues *text*'s parameters refer to as ``$name``, in order."""
    return list(dict.fromkeys(use.queue for use in _queue_uses(text) if use.param is not None))


def _has_unlabelled_default(text: str) -> bool:
    """Whether a node runs on ``default`` because no edge into it has a label."""
    probed = _replace(text, {"default": _PROBE_QUEUE})
    return any("default" in collect_queues(root.to_spec()) for root in parse_mermaid_dag(probed))


def fill_queues(text: str, queues: Mapping[str, str]) -> str:
    """
    Return *text* with each queue named in *queues* replaced by the one chosen for it.

    A queue left out keeps its name, and every ``$name`` parameter is resolved either way,
    so the result is always an ordinary diagram. Whether the chosen queues exist is
    checked when the DAG is submitted, as for any DAG.

    :raises QueueFillError: If *queues* names one that is not in ``fillable_queues``, a chosen
        name is not a valid queue name, or the result does not parse (two router candidates
        that differed only by queue were given the same one).
    """
    unknown = sorted(set(queues) - set(fillable_queues(text)))
    if unknown:
        raise QueueFillError(f"The diagram has no queue to replace named {', '.join(unknown)}")
    for queue, chosen in queues.items():
        if not QUEUE_NAME_RE.fullmatch(chosen):
            raise QueueFillError(
                f"{chosen!r}, chosen for {queue!r}, is not a valid queue name ([a-zA-Z_][a-zA-Z0-9_]*)"
            )
    filled = _replace(text, queues)
    try:
        parse_mermaid_dag(filled)
    except MermaidParseError as exc:
        raise QueueFillError(f"The diagram does not work with these queues: {exc}") from exc
    return filled


def _replace(text: str, queues: Mapping[str, str]) -> str:
    out: list[str] = []
    pos = 0
    for use in _queue_uses(text):
        chosen = queues.get(use.queue, use.queue)
        # An unquoted parameter value is coerced, so a queue called "null" would arrive as None.
        if (
            use.param is not None
            and text[use.start - 1] not in "'\""
            and _parse_param_value(chosen) != chosen
        ):
            raise QueueFillError(
                f"Queue {chosen!r} cannot be used for {use.queue!r}: parameter {use.param!r} would "
                "not read it as text. Choose a queue with another name."
            )
        out += text[pos : use.start], chosen
        pos = use.end
    out.append(text[pos:])
    return "".join(out)


def _queue_uses(text: str) -> Iterator[_QueueUse]:
    """Yield every queue *text* names, in order, reading each line as ``_lex_mermaid`` does."""
    line_start = 0
    for line in text.splitlines(keepends=True):
        if not _SKIP_LINE_RE.match(line.strip()):
            yield from _line_uses(line, line_start)
        line_start += len(line)


def _line_uses(line: str, offset: int) -> Iterator[_QueueUse]:
    """Split *line* into node definitions, whose labels hold parameters, and the edges between."""
    pos = 0
    while pos < len(line):
        nodes = [m for p in (_NODE_RE, _ROUTER_NODE_RE, _START_NODE_RE) if (m := p.search(line, pos))]
        node = min(nodes, key=lambda m: m.start(), default=None)
        end = node.start() if node else len(line)
        for edge in _EDGE_SPLIT_RE.finditer(line, pos, end):
            if edge.group(2) is not None:
                name = edge.group(2).strip()
                start = offset + edge.start(2) + edge.group(2).index(name)
                yield _QueueUse(start, start + len(name), name, param=None)
        if node is None:
            return
        if node.re is not _START_NODE_RE:
            group = next((g for g in (2, 3, 4) if node.group(g) is not None), None)
            if group is not None:
                yield from _label_uses(node.group(group), offset + node.start(group))
        pos = node.end()


def _label_uses(raw: str, offset: int) -> Iterator[_QueueUse]:
    label = _STATUS_SUFFIX_RE.sub("", raw)
    offset += len(label) - len(label.lstrip())
    m = _LABEL_RE.match(label.strip())
    if m is None or m.group("params") is None:
        return
    params = m.group("params")
    for key, start, end in _iter_param_spans(params):
        value = params[start:end].strip()
        start += len(params[start:end]) - len(params[start:end].lstrip())
        if len(value) >= 2 and value[0] in "'\"" and value[-1] == value[0]:
            value = value[1:-1]
            start += 1
        if ref := _QUEUE_REF_RE.fullmatch(value):
            at = offset + m.start("params") + start
            yield _QueueUse(at, at + len(value), ref.group(1), param=key)
