"""
Parser and generator for the Jobbers mermaid DAG dialect.

Jobbers represents task dependency graphs as ``flowchart TD`` mermaid diagrams.
Each node encodes a task definition; edges encode dependencies.

Node label grammar
==================

Every node uses a **quoted rectangular-bracket label**::

    node_id["task_name[@version][(param=val, ...)]"]

.. list-table::
   :header-rows: 1

   * - Section
     - Required
     - Meaning
   * - ``task_name``
     - yes
     - Registered task name (must match a name returned by the registry)
   * - ``@version``
     - no
     - Integer task version; defaults to ``0`` when omitted
   * - ``(key=val, …)``
     - no
     - Task parameters passed verbatim to the task function; values are
       type-coerced (see below)
   * - ``{…}``
     - **reserved**
     - Output-only section for status / timestamps / metrics; stripped
       silently on parse so UI-generated diagrams can be re-submitted as-is

Queues are edge labels
----------------------

A task's queue is not part of its node label. It is the pipe label on the edge into
it -- ``A -->|heavy| B`` runs ``B`` on ``heavy`` -- on any arrow (``-->``, ``==>``,
``--o``). An unlabelled edge means the ``default`` queue. A node with
several incoming edges (a join, a collector) takes its labelled edges' queue, and they
must agree. A root has no incoming edge, so it is labelled from a **start marker**, a
circle node that is not a task::

    S((start)) -->|heavy| A["fetch"]

A router has no queue (its candidates do), so a label on an edge *into* a router is a
parse error; label its outgoing edges instead. The queue must exist (see
``docs/queue-operations.md``). ``task_name:queue`` in a node label is a parse error
that names the replacement.

Parameter value coercion
------------------------

Values inside ``(...)`` are coerced in this order:

1. ``~<base64>`` — base64-decoded JSON value (list, dict, or any JSON type)
2. ``null`` (case-insensitive) → ``None``
3. ``true`` / ``false`` (case-insensitive) → :class:`bool`
4. Decimal integer literal → :class:`int`
5. Decimal float literal → :class:`float`
6. Quoted string (``"..."`` or ``'...'``) → :class:`str` (quotes stripped)
7. Anything else → :class:`str`

The serializer emits human-readable ``key=val`` for scalars and ``None``, and
``key=~<base64-JSON>`` for any complex value (list, dict, etc.).

Edge semantics
==============

+----------+-----------------------------------------------------------------------+
| Arrow    | Meaning                                                               |
+==========+=======================================================================+
| ``-->``  | **Success callback.** Automatically promoted to ``FanInCallback``     |
|          | when the destination node has **≥ 2** incoming ``-->`` edges.        |
+----------+-----------------------------------------------------------------------+

There are no error edges. A task that fails permanently halts its path and holds the run
resumable; a task that wants a fallback catches its own error and returns a result that
says what happened (see ``docs/task-design-guide.md``). ``-.->`` is a parse error.

Fan-in detection
================

Fan-in is detected automatically from edge structure: if two or more ``-->``
edges point at the same destination node, all of those predecessors are wired
as ``FanInCallback`` predecessors via ``DAGNode.merge(*predecessors,
into=collector)``.  No special syntax is required in the diagram.

Reserved output annotations
============================

When the generator emits a diagram for a live DAG it appends a ``{STATUS}``
section inside the label and emits ``:::classname`` / ``classDef`` blocks::

    node_id["task_name{COMPLETED|2026-03-30T10:00|43ms}"]:::completed

These annotations are **read-only** — the parser strips them silently, so a
diagram copied from the UI can be re-submitted without any editing.

Implementation note
===================

The grammar is simple enough that a custom regex-based parser is used rather
than a third-party mermaid library.  The only well-maintained Python mermaid
parser (``mermaid-parser-py``) requires Node.js as a runtime dependency, which
is undesirable in a pure-Python backend.  If the grammar becomes substantially
more complex, switching to ``mermaid-parser-py`` or an ``lark``-based grammar
is straightforward.

Example
=======

.. code-block:: mermaid

    flowchart TD
        A["fetch_data(url=https://api.example.com,limit=100)"]
        start((start)) -->|heavy| A
        B["process_chunk_a"]
        C["process_chunk_b"]
        D["merge_results"]
        E["notify_slack(channel=ops)"]

        A --> B
        A --> C
        B --> D
        C --> D
        D --> E

``B`` and ``C`` fan in to ``D`` (detected automatically from the two incoming
``-->`` edges).  ``A`` runs on the ``heavy`` queue.
"""

from __future__ import annotations

import base64
import json
import re
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, NamedTuple

from ulid import ULID

from jobbers.models.dag import (
    DAGNode,
    DAGTaskSpec,
    DynamicFanOutCallback,
    FanInCallback,
    RouterCallback,
    RouterSpec,
    SimpleCallback,
    validate_fan_in_cardinality,
)
from jobbers.models.queue_config import QUEUE_NAME_RE
from jobbers.models.task_status import TaskStatus

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator


class MermaidParseError(ValueError):
    """Raised when mermaid DAG text cannot be parsed into a DAGNode graph."""


class Edge(NamedTuple):
    """A directed edge between two mermaid node identifiers; ``queue`` is its ``|label|``, if any."""

    src: str
    dst: str
    queue: str | None = None


class ParsedLabel(NamedTuple):
    """Parsed components of a mermaid node label."""

    name: str
    version: int
    params: dict[str, Any]


class FanOutEdge(NamedTuple):
    """A ``==>`` edge: dispatcher fans out into arm_root, one instance per ``results["items"]`` entry."""

    src: str
    dst: str
    queue: str | None = None


class FanInEdge(NamedTuple):
    """A ``--o`` edge: arm terminal fans into collector."""

    src: str
    dst: str
    queue: str | None = None


class _Arm(NamedTuple):
    """
    A fan-out's arm: the subgraph between its ``==>`` and its ``--o`` collector.

    ``entries`` are the arm roots (the ``==>`` target, or a per-item router's
    candidates); ``members`` are the task nodes in this arm's scope, which excludes
    any nested fan-out's own arm but includes that nested fan-out's collector.
    """

    entries: list[str]
    collector: str
    members: set[str]


# ── Regex patterns ─────────────────────────────────────────────────────────────

# Strip trailing reserved {status_info} from a label before grammar parsing.
_STATUS_SUFFIX_RE = re.compile(r"\{[^}]*\}\s*$")

# A task name: one or more identifiers joined by dots (``my_task``, ``email.send``).
TASK_NAME_PATTERN = r"[a-zA-Z_][a-zA-Z0-9_]*(?:\.[a-zA-Z_][a-zA-Z0-9_]*)*"

# Parses: task_name[@version][(params)]. The retired :queue segment is still matched, so
# it can be rejected with a message naming its replacement rather than as a bad label.
_LABEL_RE = re.compile(
    rf"^(?P<name>{TASK_NAME_PATTERN})(?:@(?P<version>\d+))?(?::(?P<queue>[a-zA-Z_][a-zA-Z0-9_]*))?(?:\((?P<params>[^)]*)\))?$"
)

# Start marker (mermaid circle): not a task. Its labelled '-->' edges set root queues.
_START_NODE_RE = re.compile(r"(\w+)\(\(([^()]*)\)\)")

# Node definition — no line anchor so finditer scans inline definitions.
# Handles: id["label"]  id['label']  id[label]  id["label"]:::class
_NODE_RE = re.compile(r'(\w+)\[(?:"([^"]*)"|\'([^\']*)\'|([^\[\]"\']+))\](?:::[\w]+)?')

# Router node definition (mermaid rhombus). Quoted forms are matched first so a
# label carrying a reserved {status} suffix -- R{"route{small}"} -- lexes correctly;
# the bare form deliberately excludes braces so it can't swallow one.
_ROUTER_NODE_RE = re.compile("(\\w+)\\{(?:\"([^\"]*)\"|\\'([^\\']*)\\'|([^{}\"\\']+))\\}(?:::[\\w]+)?")

# The edges Jobbers understands. Anything else that looks like an arrow is a parse error.
_EDGE_OPS = ("-->", "==>", "--o")
_EDGE_SPLIT_RE = re.compile(r"\s*(==>|--o|-->)(?:\|([^|]*)\|)?\s*")

# Text that reads as an arrow, on a line with no recognised edge: '---', '->', '-.-', '==o', ...
_ARROWISH_RE = re.compile(r"--|==|->|<-|-\.|~~~")

# The retired fan-out spellings, which now fail as unknown arrows with a pointer to '==>'.
_LEGACY_FANOUT_RE = re.compile(r'-->>|--"[^"]*">>')

# What mermaid cannot read in a label outside double quotes (undrawable_nodes).
_NEEDS_QUOTES_RE = re.compile(r"[@()]")

# Strip :::classname suffixes that remain after node-label removal.
_CLASS_SUFFIX_RE = re.compile(r":::\w+")

# Lines that carry no node or edge information: a comment, or a statement opened by one
# of these keywords as a whole word, so a node whose id merely starts with one
# (``endpoint --> B``, ``styled --> B``) is still read.
_SKIP_LINE_RE = re.compile(
    r"%%|(?:flowchart|graph|subgraph|end|classDef|classRef|style|linkStyle)(?=[\s;]|$)"
)

# ── Status → CSS class ─────────────────────────────────────────────────────────

_STATUS_CLASS: dict[TaskStatus, str] = {
    TaskStatus.UNSUBMITTED: "pending",
    TaskStatus.SUBMITTED: "pending",
    TaskStatus.SCHEDULED: "pending",
    TaskStatus.STARTED: "running",
    TaskStatus.COMPLETED: "completed",
    TaskStatus.FAILED: "failed",
    TaskStatus.DROPPED: "failed",
    TaskStatus.CANCELLED: "cancelled",
    TaskStatus.STALLED: "stalled",
    TaskStatus.CONTINUATION_FAILED: "failed",
}

_CLASS_DEFS = (
    "    classDef completed fill:#90EE90,stroke:#2D862D,color:#000\n"
    "    classDef running   fill:#87CEEB,stroke:#0066CC,color:#000\n"
    "    classDef pending   fill:#F0F0F0,stroke:#999,color:#000\n"
    "    classDef failed    fill:#FFB3B3,stroke:#CC0000,color:#000\n"
    "    classDef cancelled fill:#E0E0E0,stroke:#666,color:#000\n"
    "    classDef stalled   fill:#FFD580,stroke:#CC8800,color:#000\n"
    "    classDef router    fill:#E6D7FF,stroke:#7A4FBF,color:#000"
)

# How a router node is coloured, given the status of the placeholder task that shares its
# id. Absent from task_statuses (the normal case -- the router resolved, or the run has not
# reached it) leaves the node `router` purple: purple means "decision point", and the thing
# that went green is the candidate it picked, which is already its own node.
_ROUTER_STATUS_CLASS: dict[TaskStatus, str] = {
    # A halted routing. The run is stuck and resumable.
    TaskStatus.FAILED: "failed",
    # Re-running after a resume.
    TaskStatus.SUBMITTED: "running",
    TaskStatus.STARTED: "running",
}


# ── Label helpers ──────────────────────────────────────────────────────────────


def _parse_param_value(raw: str) -> Any:
    """
    Coerce a raw parameter value token to a Python value.

    Coercion order:

    1. ``~<base64>`` — base64-decoded JSON (for complex values: lists, dicts, etc.)
    2. ``null`` (case-insensitive) → ``None``
    3. ``true`` / ``false`` (case-insensitive) → ``bool``
    4. Integer literal → ``int``
    5. Float literal → ``float``
    6. Quoted string (``"..."`` or ``'...'``) → ``str`` (quotes stripped)
    7. Anything else → ``str``
    """
    s = raw.strip()
    if s.startswith("~"):
        return json.loads(base64.b64decode(s[1:]))
    lower = s.lower()
    if lower == "null":
        return None
    if lower == "true":
        return True
    if lower == "false":
        return False
    try:
        return int(s)
    except ValueError:
        pass
    try:
        return float(s)
    except ValueError:
        pass
    if len(s) >= 2 and s[0] in ('"', "'") and s[-1] == s[0]:
        return s[1:-1]
    return s


def _iter_param_spans(raw: str) -> Iterator[tuple[str, int, int]]:
    """
    Yield each ``key=val`` in *raw* as ``(key, start, end)``: its raw value is ``raw[start:end]``.

    Handles quoted values that contain commas or spaces; a span includes the quotes.
    """
    pos = 0
    while pos < len(raw):
        # Skip whitespace / comma separators.
        while pos < len(raw) and raw[pos] in " \t,":
            pos += 1
        key_m = re.match(r"([a-zA-Z_][a-zA-Z0-9_]*)\s*=\s*", raw[pos:])
        if not key_m:
            return
        start = pos + key_m.end()
        # Read value: quoted or up to next comma.
        if start < len(raw) and raw[start] in ('"', "'"):
            closing = raw.find(raw[start], start + 1)
            end = pos = closing + 1 if closing != -1 else len(raw)
        else:
            comma = raw.find(",", start)
            end = comma if comma != -1 else len(raw)
            pos = end + 1
        yield key_m.group(1), start, end


def _parse_params(raw: str) -> dict[str, Any]:
    """Parse ``'key=val, key=val, ...'`` into a dict with type-coerced values."""
    return {key: _parse_param_value(raw[start:end]) for key, start, end in _iter_param_spans(raw)}


def _parse_label(label: str) -> ParsedLabel:
    """
    Parse a node label into a :class:`ParsedLabel`.

    Strips the reserved ``{status}`` suffix before parsing so that
    output diagrams can be fed back in without modification.
    """
    label = _STATUS_SUFFIX_RE.sub("", label).strip()
    m = _LABEL_RE.match(label)
    if not m:
        raise MermaidParseError(
            f"Invalid node label {label!r}. Expected: task_name[@version][(key=val, ...)]"
        )
    if m.group("queue") is not None:
        raise MermaidParseError(
            f"Label {label!r} names a queue (':{m.group('queue')}'). A queue is the label on "
            f"the edge into the node -- 'A -->|{m.group('queue')}| B' -- or, for a root, on an "
            f"edge from a start marker: 'S((start)) -->|{m.group('queue')}| B'."
        )
    name = m.group("name")
    version = int(m.group("version")) if m.group("version") is not None else 0
    params_str = m.group("params") or ""
    params = _parse_params(params_str) if params_str.strip() else {}
    return ParsedLabel(name, version, params)


def _serialize_params(params: dict[str, Any]) -> str:
    """
    Serialize a parameters dict to ``'key=val, key=val'`` for mermaid labels.

    Scalar values (``bool``, ``int``, ``float``, ``str``) are emitted as
    human-readable ``key=val`` pairs.  ``None`` is emitted as ``key=null``.
    Complex values (lists, dicts, and anything else) are encoded as
    ``key=~<base64-JSON>`` to keep the label Mermaid-safe.
    """
    if not params:
        return ""
    parts: list[str] = []
    for k, v in params.items():
        if v is None:
            parts.append(f"{k}=null")
        elif isinstance(v, bool):
            parts.append(f"{k}={str(v).lower()}")
        elif isinstance(v, (int, float)):
            parts.append(f"{k}={v}")
        elif isinstance(v, str) and any(c in v for c in (",", " ", '"')):
            escaped = v.replace('"', '\\"')
            parts.append(f'{k}="{escaped}"')
        elif isinstance(v, str):
            parts.append(f"{k}={v}")
        else:
            blob = base64.b64encode(json.dumps(v, separators=(",", ":")).encode()).decode()
            parts.append(f"{k}=~{blob}")
    return ", ".join(parts)


# ── Mermaid lexer ──────────────────────────────────────────────────────────────


def _reject_unknown_edges(line: str, segments: list[str], *, has_edge: bool) -> None:
    """
    Raise unless *line* is node ids joined only by the edges Jobbers understands.

    *segments* are the line's text between recognised edges, with node definitions already
    reduced to their ids, so each must be a bare id. A line with no recognised edge is
    left alone unless it contains something arrow-like: mermaid statements such as
    ``class A done`` or ``direction TB`` carry no edge.
    """
    if has_edge:
        if all(re.fullmatch(r"\w+", seg.strip()) for seg in segments):
            return
    elif not _ARROWISH_RE.search(line):
        return
    hint = ""
    if "-.->" in line:
        hint = (
            " There are no error edges: a failed task halts its path and the run is resumed."
            " A task that wants a fallback catches its own error and returns a result saying so."
        )
    elif _LEGACY_FANOUT_RE.search(line):
        hint = (
            " A fan-out is written '==>' (mermaid's thick arrow), not '-->>' or '--\"key\">>'; "
            'it always reads results["items"].'
        )
    raise MermaidParseError(
        f"Unrecognised edge in {line.strip()!r}. Jobbers understands {', '.join(_EDGE_OPS)}, "
        f"optionally with a |queue| label, between node ids.{hint}"
    )


def _extract_edges_from_line(
    line: str,
    success_edges: list[Edge],
    fanout_edges: list[FanOutEdge],
    fanin_edges: list[FanInEdge],
) -> None:
    """
    Parse edge patterns from a cleaned mermaid line.

    Handles chained edges on one line (``A --> B --> C``) and mixed
    inline node+edge syntax after node labels have been stripped.

    Supported operators:

    - ``-->``         success callback (or fan-in when dest has ≥ 2 sources)
    - ``==>``         dynamic fan-out (dispatcher → arm root)
    - ``--o``         fan-in boundary (arm terminal → collector)

    Any other arrow is a parse error (``_reject_unknown_edges``), so a typo can't drop an
    edge and turn its ends into separate roots.
    """
    # An arrow may carry a mermaid pipe label, ``A -->|heavy| B``: the queue its target
    # runs on. It is the only edge-label form.
    tokens = _EDGE_SPLIT_RE.split(line)
    # re.split with two groups produces: [pre, op, label, post, op, label, post, ...] --
    # stride 3; label is None when the arrow has none.
    _reject_unknown_edges(line, tokens[0::3], has_edge=len(tokens) > 1)
    i = 1
    while i < len(tokens) - 1:
        op, label = tokens[i], tokens[i + 1]
        src, dst = tokens[i - 1].strip(), tokens[i + 2].strip()
        i += 3
        queue = None
        if label is not None:
            queue = label.strip()
            if not QUEUE_NAME_RE.match(queue):
                raise MermaidParseError(
                    f"Edge '{src} {op}|{label}| {dst}': the label is the queue '{dst}' runs on, and "
                    f"{queue!r} is not a valid queue name ([a-zA-Z_][a-zA-Z0-9_]*)."
                )
        if op == "-->":
            success_edges.append(Edge(src, dst, queue))
        elif op == "==>":
            fanout_edges.append(FanOutEdge(src, dst, queue))
        elif op == "--o":
            fanin_edges.append(FanInEdge(src, dst, queue))


class LexedDiagram(NamedTuple):
    """Everything ``_lex_mermaid`` extracts from a diagram, before any validation."""

    node_labels: dict[str, str]  # task node id → raw label
    router_labels: dict[str, str]  # router node id → raw label
    success_edges: list[Edge]  # -->
    fanout_edges: list[FanOutEdge]  # ==>
    fanin_edges: list[FanInEdge]  # --o
    start_ids: set[str]  # start markers, S((start))


def _lex_mermaid(text: str) -> LexedDiagram:
    """
    Extract node definitions (rectangular and rhombus) and edges from mermaid text.

    Router node definitions are stripped from each line *before* edge extraction
    for the same reason task nodes are: their braces would otherwise be parsed
    as edge text.
    """
    node_labels: dict[str, str] = {}
    router_labels: dict[str, str] = {}
    success_edges: list[Edge] = []
    fanout_edges: list[FanOutEdge] = []
    fanin_edges: list[FanInEdge] = []
    start_ids: set[str] = set()

    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or _SKIP_LINE_RE.match(line):
            continue
        # Extract task node labels first, then strip their definitions before
        # scanning for routers. A task label may legitimately carry a reserved
        # {STATUS} suffix (fetch_data{COMPLETED}), which the router pattern
        # would otherwise read as a rhombus node.
        for m in _NODE_RE.finditer(line):
            node_labels[m.group(1)] = (m.group(2) or m.group(3) or m.group(4) or "").strip()
        cleaned = _NODE_RE.sub(lambda m: m.group(1), line)
        for m in _START_NODE_RE.finditer(cleaned):
            start_ids.add(m.group(1))
        cleaned = _START_NODE_RE.sub(lambda m: m.group(1), cleaned)
        for m in _ROUTER_NODE_RE.finditer(cleaned):
            router_labels[m.group(1)] = (m.group(2) or m.group(3) or m.group(4) or "").strip()
        # Strip router definitions and class suffixes, then extract edges.
        cleaned = _ROUTER_NODE_RE.sub(lambda m: m.group(1), cleaned)
        cleaned = _CLASS_SUFFIX_RE.sub("", cleaned)
        _extract_edges_from_line(cleaned, success_edges, fanout_edges, fanin_edges)

    return LexedDiagram(node_labels, router_labels, success_edges, fanout_edges, fanin_edges, start_ids)


def undrawable_nodes(text: str) -> list[str]:
    """
    Return the nodes in *text*, as written, whose label needs double quotes and lacks them.

    This parser reads an ``@`` or parentheses in any label, but outside double quotes mermaid
    takes them for its own syntax and cannot draw the diagram: ``S[send@1]`` and
    ``S['send(x=1)']`` fail, ``S["send@1(x=1)"]`` works.
    """
    found: list[str] = []
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if _SKIP_LINE_RE.match(line):
            continue
        # Task nodes come out before routers are looked for, as in _lex_mermaid.
        for pattern in (_NODE_RE, _ROUTER_NODE_RE):
            found += [
                m.group(0)
                for m in pattern.finditer(line)
                if _NEEDS_QUOTES_RE.search(m.group(3) or m.group(4) or "")
            ]
            line = pattern.sub(lambda m: m.group(1), line)
    return found


def _take_start_edges(lexed: LexedDiagram) -> dict[str, str]:
    """
    Remove start markers and their edges from *lexed*; return root id -> queue they set.

    A start marker is not a task: it exists only to label the edge into a root, which
    has no other incoming edge to carry its queue. So its edges must be labelled '-->'
    edges, each to a task node that has no other predecessor -- anything else is a
    diagram that means something other than what it looks like.
    """
    if not lexed.start_ids:
        return {}
    starts = lexed.start_ids
    for kind, edges in (("==>", lexed.fanout_edges), ("--o", lexed.fanin_edges)):
        for marked in edges:
            if marked.src in starts or marked.dst in starts:
                raise MermaidParseError(
                    f"Start marker '{marked.src if marked.src in starts else marked.dst}' is on a '{kind}' edge. "
                    "A start marker only labels roots: 'S((start)) -->|queue| A'."
                )
    root_queues: dict[str, str] = {}
    kept: list[Edge] = []
    for e in lexed.success_edges:
        if e.dst in starts:
            raise MermaidParseError(f"Edge '{e.src} --> {e.dst}' points at start marker '{e.dst}'.")
        if e.src not in starts:
            kept.append(e)
            continue
        if e.queue is None:
            raise MermaidParseError(
                f"Start marker edge '{e.src} --> {e.dst}' has no label. A start marker sets a "
                f"root's queue: '{e.src} -->|queue| {e.dst}'."
            )
        if e.dst in lexed.router_labels:
            raise MermaidParseError(
                f"Start marker '{e.src}' points at router '{e.dst}'. A router cannot be a root."
            )
        if root_queues.get(e.dst, e.queue) != e.queue:
            raise MermaidParseError(
                f"Root '{e.dst}' is given two queues by start markers ('{root_queues[e.dst]}', '{e.queue}')."
            )
        root_queues[e.dst] = e.queue
    lexed.success_edges[:] = kept
    every_edge: list[Edge | FanOutEdge | FanInEdge] = [
        *lexed.success_edges,
        *lexed.fanout_edges,
        *lexed.fanin_edges,
    ]
    for nid in root_queues:
        preds = [f"'{e.src}'" for e in every_edge if e.dst == nid]
        if preds:
            raise MermaidParseError(
                f"'{nid}' is labelled from a start marker but also has incoming edges from "
                f"{', '.join(sorted(preds))}. A start marker labels a root; label the edge into "
                f"'{nid}' instead."
            )
    return root_queues


def _resolve_queues(
    lexed: LexedDiagram, task_ids: Iterable[str], root_queues: dict[str, str]
) -> dict[str, str]:
    """
    Each task node's queue: the label on its incoming edges, ``default`` if none has one.

    Edges into one node must not disagree. A label into a router is rejected: a router
    runs nowhere, and its candidates' edges are where their queues go.
    """
    labelled: dict[str, dict[str, str]] = {}  # dst -> queue -> one edge naming it
    for arrow, edges in (
        ("-->", lexed.success_edges),
        ("==>", lexed.fanout_edges),
        ("--o", lexed.fanin_edges),
    ):
        for e in edges:
            if e.queue is None:
                continue
            if e.dst in lexed.router_labels:
                raise MermaidParseError(
                    f"Edge '{e.src} {arrow}|{e.queue}| {e.dst}' labels router '{e.dst}' with a queue. "
                    "A router does not run on a queue; label the edges to its candidates."
                )
            labelled.setdefault(e.dst, {}).setdefault(e.queue, f"'{e.src} {arrow}|{e.queue}| {e.dst}'")
    queues: dict[str, str] = {}
    for nid in task_ids:
        named = labelled.get(nid, {})
        if len(named) > 1:
            raise MermaidParseError(
                f"Node '{nid}' is given different queues by its incoming edges: "
                f"{', '.join(sorted(named.values()))}. Edges into one node must agree."
            )
        queues[nid] = root_queues.get(nid) or next(iter(named), "default")
    return queues


# ── Router helpers ────────────────────────────────────────────────────────────


def _validate_router_edges(
    router_ids: set[str],
    success_edges: list[Edge],
    fanout_edges: list[FanOutEdge],
    fanin_edges: list[FanInEdge],
) -> None:
    """
    Reject edge shapes a router node cannot take part in.

    A router is not a task: it cannot be a fan-out arm terminal,
    a dispatcher, or another router's candidate. It also cannot be a DAG root --
    something has to produce the results it routes on -- and it takes exactly one
    incoming edge, which is what fixes whether it routes in simple or per-item mode.

    Candidate ULIDs are pre-assigned at parse time, so any second path into a router
    or into one of its candidates would submit the same task id twice; both shapes are
    rejected here rather than left to produce a duplicate submit at runtime.
    """
    if not router_ids:
        return

    for fo in fanout_edges:
        if fo.src in router_ids:
            raise MermaidParseError(
                f"Router '{fo.src}' has a '==>' fan-out edge. A router selects a "
                "candidate; it cannot be a dispatcher."
            )
    for fi in fanin_edges:
        if fi.src in router_ids:
            raise MermaidParseError(
                f"Router '{fi.src}' has a '--o' fan-in edge. A router cannot be an arm terminal."
            )
        if fi.dst in router_ids:
            raise MermaidParseError(
                f"'--o' fan-in edge points at router '{fi.dst}'. A collector must be a task node."
            )

    # Every edge as (src, dst, arrow) so incoming edges can be counted and reported
    # regardless of kind.
    all_edges: list[tuple[str, str, str]] = (
        [(e.src, e.dst, "-->") for e in success_edges]
        + [(fo.src, fo.dst, "==>") for fo in fanout_edges]
        + [(fi.src, fi.dst, "--o") for fi in fanin_edges]
    )

    for rid in sorted(router_ids):
        candidates = [e.dst for e in success_edges if e.src == rid]
        if not candidates:
            raise MermaidParseError(
                f"Router '{rid}' has no candidates. Add at least one '-->' edge from it to a task node."
            )
        chained = sorted(c for c in candidates if c in router_ids)
        if chained:
            raise MermaidParseError(
                f"Router '{rid}' points at router(s) {chained}. Router chaining is not "
                "supported; candidates must be task nodes."
            )
        # A router routes exactly one task's results. Two incoming edges would emit one
        # callback per edge, each carrying the same pre-assigned candidate ULIDs, so both
        # parents would submit the same task ids. It is also what makes the simple/per-item
        # distinction well defined: a router reached by both '-->' and '==>' has no mode.
        parents = [f"'{src}' ({arrow})" for src, dst, arrow in all_edges if dst == rid]
        if not parents:
            raise MermaidParseError(
                f"Router '{rid}' has no incoming edge. A router cannot be a DAG root -- "
                "it routes on a task's results."
            )
        if len(parents) > 1:
            raise MermaidParseError(
                f"Router '{rid}' has {len(parents)} incoming edges ({', '.join(sorted(parents))}); "
                "exactly one is allowed. A router routes one task's results -- give each "
                "parent its own router node."
            )
        # Likewise a candidate is submitted only by its router, under an id the router
        # pre-assigns. Any other path into it would submit that same id a second time.
        for cid in candidates:
            others = sorted(
                f"'{src}' ({arrow})"
                for src, dst, arrow in all_edges
                if dst == cid and not (src == rid and arrow == "-->")
            )
            if others:
                raise MermaidParseError(
                    f"Router candidate '{cid}' also has incoming edge(s) from "
                    f"{', '.join(others)} besides router '{rid}'. A candidate is submitted "
                    "only when its router selects it; another path into it would submit the "
                    "same task twice."
                )


def _classify_predecessors(srcs: list[str], branch_tags: dict[str, set[tuple[str, str]]]) -> str:
    """
    Decide how a node with 2+ incoming '-->' edges should be wired.

    Returns one of:

    - ``"fan_in"`` -- every predecessor runs, so promote to a FanInCallback. This
      covers both ordinary edges and a fan-in wholly inside a single router
      branch (all predecessors tagged with the same branch).
    - ``"alternatives"`` -- the predecessors are distinct branches of one router
      and so mutually exclusive; exactly one runs, so wire plain callbacks.
    - ``"mixed"`` -- conditional and unconditional predecessors, or branches of
      different routers. A fan-in set cannot be sized for these, so the caller
      rejects the diagram.
    """
    tagged = [src for src in srcs if src in branch_tags]
    if not tagged:
        return "fan_in"
    if len(tagged) != len(srcs):
        return "mixed"
    # Every predecessor sits in at least one branch. Ambiguous membership (a node
    # reachable from two branches) can't be reasoned about, so treat it as mixed.
    if any(len(branch_tags[src]) != 1 for src in srcs):
        return "mixed"
    pairs = [next(iter(branch_tags[src])) for src in srcs]
    routers = {rid for rid, _ in pairs}
    branches = {cid for _, cid in pairs}
    if len(routers) != 1:
        return "mixed"
    if len(branches) == len(srcs):
        return "alternatives"  # one predecessor per branch: mutually exclusive
    if len(branches) == 1:
        return "fan_in"  # all on the same branch: they all run together
    return "mixed"


def _check_candidate_uniqueness(router_id: str, candidates: list[DAGNode]) -> None:
    """Reject candidates a ``RouteTo`` selector could never tell apart."""
    seen: set[tuple[str, int, str]] = set()
    for node in candidates:
        key = (node._name, node._version, node._queue)
        if key in seen:
            raise MermaidParseError(
                f"Router '{router_id}' has two candidates for "
                f"'{key[0]}@{key[1]}:{key[2]}'; they would be indistinguishable to the "
                "router's return value. Label their edges with different queues."
            )
        seen.add(key)


# ── Parser ────────────────────────────────────────────────────────────────────


def parse_mermaid_dag(text: str) -> list[DAGNode]:
    """
    Parse a mermaid flowchart into a list of root :class:`~jobbers.models.dag.DAGNode` objects.

    The returned nodes are fully wired (``then`` / ``merge``) and ready for
    :meth:`~jobbers.state_manager.StateManager.submit_dag`.

    Each step below is one phase over the diagram's structure (``_Diagram``): read the
    edges and labels, build the nodes, find the fan-out arms and check their boundaries,
    decide which joins are fan-ins, wire the chain edges, then attach the router and
    fan-out callbacks bottom-up.

    :param text: Raw mermaid ``flowchart TD`` text.
    :returns: Root ``DAGNode`` instances — nodes with no incoming ``-->`` edges.
    :raises MermaidParseError: If the text contains invalid node labels, an edge it does
        not understand, or no reachable root nodes.
    """
    lexed = _lex_mermaid(text)
    root_queues = _take_start_edges(lexed)
    if not (
        lexed.node_labels
        or lexed.router_labels
        or lexed.success_edges
        or lexed.fanout_edges
        or lexed.fanin_edges
    ):
        raise MermaidParseError("No nodes found in the mermaid text.")
    router_ids = set(lexed.router_labels)
    _validate_router_edges(router_ids, lexed.success_edges, lexed.fanout_edges, lexed.fanin_edges)

    diagram = _build_diagram(lexed, root_queues, router_ids)
    _find_arms(diagram)
    _check_arm_boundaries(diagram, lexed)
    _tag_router_branches(diagram)
    _wire_chain_edges(diagram, _fan_in_collectors(diagram))
    _attach_snapshot_callbacks(diagram)
    return _roots(diagram)


@dataclass
class _Diagram:
    """
    The structure ``parse_mermaid_dag`` builds a diagram's nodes from, filled in phase by phase.

    Ids are the diagram's node identifiers. ``all_ids`` is insertion-ordered (a dict used
    as an ordered set): the returned root list is built by iterating it, and a set made
    root order depend on string hashing, which is randomised per process. Declaration
    order is the one order a diagram's author can predict.
    """

    router_ids: set[str]
    all_ids: dict[str, None]
    dag_nodes: dict[str, DAGNode]
    parsed_routers: dict[str, ParsedLabel]
    # dispatcher -> its '==>' edge; arm terminal -> its '--o' edge (at most one each)
    fanout_dispatchers: dict[str, FanOutEdge]
    fanin_map: dict[str, FanInEdge]
    # A router's candidates (its outgoing '-->' edges: selection edges, not chain edges)
    # and each parent's routers in declaration order.
    router_candidates: dict[str, list[str]]
    router_children: dict[str, list[str]]
    # The task nodes a node's own '-->' edges point at (never through a router).
    chain_successors: dict[str, list[str]]
    predecessors: dict[str, list[str]]
    arms: dict[str, _Arm] = field(default_factory=dict)
    # task node -> the dispatcher whose arm it is in (innermost); absent = top level
    scope: dict[str, str] = field(default_factory=dict)
    # node -> the (router, candidate) branches it is on; see _tag_router_branches
    branch_tags: dict[str, set[tuple[str, str]]] = field(default_factory=dict)

    def where(self, nid: str) -> str:
        return f"the arm of '{self.scope[nid]}'" if nid in self.scope else "the top level"


def _index_fan_edges(lexed: LexedDiagram) -> tuple[dict[str, FanOutEdge], dict[str, FanInEdge]]:
    """Index the '==>' edges by dispatcher and the '--o' edges by arm terminal, at most one each."""
    fanout_dispatchers: dict[str, FanOutEdge] = {}
    for fo in lexed.fanout_edges:
        if fo.src in fanout_dispatchers:
            raise MermaidParseError(
                f"Node '{fo.src}' has multiple '==>'' fan-out edges; at most one is allowed."
            )
        fanout_dispatchers[fo.src] = fo
    fanin_map: dict[str, FanInEdge] = {}
    for fi in lexed.fanin_edges:
        if fi.src in fanin_map:
            raise MermaidParseError(
                f"Node '{fi.src}' has multiple '--o'' fan-in edges; at most one is allowed."
            )
        fanin_map[fi.src] = fi
    return fanout_dispatchers, fanin_map


def _register_task_nodes(
    lexed: LexedDiagram, root_queues: dict[str, str], router_ids: set[str]
) -> dict[str, None]:
    """
    Return every task node id in declaration order, adding to ``lexed.node_labels`` those named only in an edge.

    A node with no label definition is labelled by its identifier. Router ids are left
    out: a bare identifier in an edge is a task node.
    """
    node_labels = lexed.node_labels
    all_ids: dict[str, None] = dict.fromkeys(node_labels)
    for nid in root_queues:
        if nid not in all_ids:
            node_labels[nid] = nid
            all_ids[nid] = None
    for edge in (
        list(lexed.success_edges)
        + [Edge(fo.src, fo.dst) for fo in lexed.fanout_edges]
        + [Edge(fi.src, fi.dst) for fi in lexed.fanin_edges]
    ):
        for nid in (edge.src, edge.dst):
            if nid not in all_ids and nid not in router_ids:
                node_labels[nid] = nid
                all_ids[nid] = None
    return all_ids


def _parse_task_labels(node_labels: dict[str, str]) -> dict[str, ParsedLabel]:
    parsed: dict[str, ParsedLabel] = {}
    for nid, label in node_labels.items():
        try:
            parsed[nid] = _parse_label(label)
        except MermaidParseError as exc:
            raise MermaidParseError(f"Node '{nid}': {exc}") from exc
    return parsed


def _parse_router_labels(router_labels: dict[str, str]) -> dict[str, ParsedLabel]:
    """
    Parse router labels, which share the task grammar but take no queue.

    The task-label hint (label the edge into the node) would be wrong for a router, so a
    queue gets a message of its own.
    """
    parsed: dict[str, ParsedLabel] = {}
    for rid, label in router_labels.items():
        m = _LABEL_RE.match(_STATUS_SUFFIX_RE.sub("", label).strip())
        if m and m.group("queue") is not None:
            raise MermaidParseError(
                f"Router '{rid}' declares a queue (':{m.group('queue')}'). Routers do not run on a "
                f"queue; label the edges to its candidates instead: '{rid} -->|{m.group('queue')}| C'."
            )
        try:
            parsed[rid] = _parse_label(label)
        except MermaidParseError as exc:
            raise MermaidParseError(f"Router '{rid}': {exc}") from exc
    return parsed


def _build_diagram(lexed: LexedDiagram, root_queues: dict[str, str], router_ids: set[str]) -> _Diagram:
    """
    Parse the labels, build each task's DAGNode with a pre-assigned id, and index the edges.

    Whether the queues exist is checked by StateManager.check_dag_queues at submit: this
    module is synchronous and holds no StateManager.
    """
    fanout_dispatchers, fanin_map = _index_fan_edges(lexed)
    all_ids = _register_task_nodes(lexed, root_queues, router_ids)
    parsed = _parse_task_labels(lexed.node_labels)
    parsed_routers = _parse_router_labels(lexed.router_labels)
    queues = _resolve_queues(lexed, parsed, root_queues)
    dag_nodes = {
        nid: DAGNode(pl.name, version=pl.version, queue=queues[nid], parameters=pl.params, task_id=ULID())
        for nid, pl in parsed.items()
    }

    router_candidates: dict[str, list[str]] = {rid: [] for rid in router_ids}
    for edge in lexed.success_edges:
        if edge.src in router_ids:
            router_candidates[edge.src].append(edge.dst)
    for rid, cand_ids in router_candidates.items():
        _check_candidate_uniqueness(rid, [dag_nodes[c] for c in cand_ids])

    # A '-->' into a rhombus is simple mode (a router takes exactly one incoming edge, see
    # _validate_router_edges); a per-item router is reached by '==>' and becomes its
    # fan-out's arm router.
    router_children: dict[str, list[str]] = {}
    for edge in lexed.success_edges:
        if edge.dst in router_ids:
            router_children.setdefault(edge.src, []).append(edge.dst)

    chain_successors: dict[str, list[str]] = {nid: [] for nid in all_ids}
    predecessors: dict[str, list[str]] = {nid: [] for nid in all_ids}
    for edge in lexed.success_edges:
        if edge.src not in router_ids and edge.dst not in router_ids:
            chain_successors[edge.src].append(edge.dst)
    for src, succs in chain_successors.items():
        for dst in succs:
            predecessors[dst].append(src)

    return _Diagram(
        router_ids=router_ids,
        all_ids=all_ids,
        dag_nodes=dag_nodes,
        parsed_routers=parsed_routers,
        fanout_dispatchers=fanout_dispatchers,
        fanin_map=fanin_map,
        router_candidates=router_candidates,
        router_children=router_children,
        chain_successors=chain_successors,
        predecessors=predecessors,
    )


def _find_arms(d: _Diagram) -> None:
    """
    Find each fan-out's arm, and the arm (scope) every task node in one belongs to.

    Everything between a '==>' and its '--o' is the arm: a subgraph instantiated once per
    item at runtime, and a scope of its own. An arm is found by walking from its entry --
    the '==>' target, or a per-item router's candidates -- through '-->' edges. A nested
    dispatcher inside the arm is one compound node: its own arm is a separate (inner)
    scope, and the walk resumes at its collector, which belongs to this arm. '--o' edges
    are the exits.
    """
    in_progress: set[str] = set()

    def _arm(dispatcher_id: str) -> _Arm:
        if dispatcher_id in d.arms:
            return d.arms[dispatcher_id]
        if dispatcher_id in in_progress:
            raise MermaidParseError(f"Fan-out from '{dispatcher_id}' feeds back into its own arm.")
        in_progress.add(dispatcher_id)
        fo = d.fanout_dispatchers[dispatcher_id]
        entries = d.router_candidates[fo.dst] if fo.dst in d.router_ids else [fo.dst]
        members: dict[str, None] = {}
        collectors: set[str] = set()
        for entry in entries:
            entry_collectors: set[str] = set()
            frontier = [entry]
            while frontier:
                nid = frontier.pop()
                if nid in d.fanin_map:
                    entry_collectors.add(d.fanin_map[nid].dst)
                if nid in members:
                    continue
                members[nid] = None
                frontier.extend(d.chain_successors[nid])
                # A router inside the arm is part of the arm: its chosen candidate is
                # registered in the instance's scope before the router's parent closes,
                # so the collector waits for the routed branch too.
                for rid in d.router_children.get(nid, []):
                    frontier.extend(d.router_candidates[rid])
                # A nested fan-out is one compound step of this arm: its collector is
                # pending in this arm's instance until it has run, which keeps the arm
                # open; work after the dispatcher or the collector is this arm's work.
                if nid in d.fanout_dispatchers:
                    frontier.append(_arm(nid).collector)
            if not entry_collectors:
                raise MermaidParseError(
                    f"Fan-out from '{dispatcher_id}' has no '--o'' fan-in boundary edge"
                    + (f" on the arm starting at '{entry}'" if len(entries) > 1 else "")
                    + ". Add a '--o' edge from the arm terminal to a collector node."
                )
            collectors |= entry_collectors
        if len(collectors) > 1:
            raise MermaidParseError(
                f"Fan-out from '{dispatcher_id}' reaches different collectors "
                f"{sorted(collectors)}. Every path through an arm must end at the same "
                "'--o' collector."
            )
        (collector_id,) = collectors
        if collector_id in members:
            raise MermaidParseError(
                f"Collector '{collector_id}' is reached by a '-->' edge from inside the arm of "
                f"'{dispatcher_id}'. Arm nodes reach their collector only through '--o'."
            )
        in_progress.discard(dispatcher_id)
        d.arms[dispatcher_id] = _Arm(entries, collector_id, set(members))
        return d.arms[dispatcher_id]

    for dispatcher_id in d.fanout_dispatchers:
        for nid in _arm(dispatcher_id).members:
            owner = d.scope.setdefault(nid, dispatcher_id)
            if owner != dispatcher_id:
                raise MermaidParseError(
                    f"Node '{nid}' is in the arms of both '{owner}' and '{dispatcher_id}'. "
                    "Each fan-out needs its own arm nodes."
                )


def _check_arm_boundaries(d: _Diagram, lexed: LexedDiagram) -> None:
    """
    Reject any edge across an arm boundary but its '==>' in and its '--o' out.

    An arm is cloned per item, so an edge between it and a node outside would join one
    node to N copies; such an edge was once silently dropped.
    """
    for e in lexed.success_edges:
        src, dst = e.src, e.dst
        if src in d.router_ids or dst in d.router_ids:
            continue
        if d.scope.get(src) != d.scope.get(dst):
            raise MermaidParseError(
                f"Edge '{src} --> {dst}' crosses a fan-out arm boundary ('{src}' is in "
                f"{d.where(src)}, '{dst}' in {d.where(dst)}). An arm is entered only by "
                "'==>' and left only by '--o'."
            )
    for fi in lexed.fanin_edges:
        if fi.src not in d.scope:
            raise MermaidParseError(
                f"'{fi.src} --o {fi.dst}' is not inside a fan-out arm. '--o' closes an arm started by '==>'."
            )


def _tag_router_branches(d: _Diagram) -> None:
    """
    Tag every node on a router branch with the (router, candidate) it belongs to.

    A branch runs only if its router picks it, so two nodes tagged with different
    candidates of the same router are mutually exclusive: only one of them ever runs,
    which is what lets converging branches skip fan-in promotion. A dispatcher is
    followed through to its collector: the fan-out runs only if its branch does.
    """
    for rid, cand_ids in d.router_candidates.items():
        for branch in cand_ids:
            seen: set[str] = set()
            frontier = [branch]
            while frontier:
                nid = frontier.pop()
                if nid in seen:
                    continue
                seen.add(nid)
                d.branch_tags.setdefault(nid, set()).add((rid, branch))
                frontier.extend(d.chain_successors[nid])
                if nid in d.fanout_dispatchers:
                    frontier.append(d.arms[nid].collector)


def _fan_in_collectors(d: _Diagram) -> set[str]:
    """
    Return the nodes that are fan-in joins: two or more chain predecessors, not all alternatives.

    Every chain edge joins two nodes in one scope (``_check_arm_boundaries``), so one
    classification covers the top level and every arm. Predecessors that are each a
    distinct branch of the same router are mutually exclusive: exactly one runs, so
    promoting them to a fan-in would leave the join waiting on branches that never run.
    """
    collectors: set[str] = set()
    for dst, srcs in d.predecessors.items():
        if len(srcs) < 2:
            continue
        verdict = _classify_predecessors(srcs, d.branch_tags)
        if verdict == "alternatives":
            continue
        if verdict == "mixed":
            conditional = sorted(src for src in srcs if src in d.branch_tags)
            other = sorted(set(srcs) - set(conditional))
            raise MermaidParseError(
                f"Node '{dst}' mixes conditional predecessor(s) {conditional} -- on a router "
                f"branch -- with {other or 'other conditional branches'}. A "
                "fan-in set cannot be sized when its predecessors are not all guaranteed to run."
            )
        collectors.add(dst)
    return collectors


def _wire_chain_edges(d: _Diagram, fan_in_collectors: set[str]) -> None:
    """
    Wire the '-->' edges between task nodes, in declaration order.

    Chain edges are live references (``then()`` / ``merge()``), so this can run before the
    snapshot callbacks. Wired per edge, so each node's callbacks keep the order its edges
    were written in; ``merge()`` sees one predecessor at a time, so the whole group's
    cardinality is checked first.
    """
    for dst in fan_in_collectors:
        validate_fan_in_cardinality(tuple(d.dag_nodes[src] for src in d.predecessors[dst]), d.dag_nodes[dst])
    for src, succs in d.chain_successors.items():
        for dst in succs:
            if dst in fan_in_collectors:
                DAGNode.merge(d.dag_nodes[src], into=d.dag_nodes[dst])
            else:
                d.dag_nodes[src].then(d.dag_nodes[dst])


def _attach_snapshot_callbacks(d: _Diagram) -> None:
    """
    Attach the fan-out and router callbacks, bottom-up.

    These are not live: each *snapshots* the nodes it carries with ``to_spec()``. So a
    node's callbacks are attached only once everything downstream of it is finished
    (a memoised post-order walk), and a snapshot cannot miss a callback attached later,
    whatever order the diagram declares its edges in. Do not replace this with an
    ordering rule: an earlier series of them each missed a case.
    """

    def _router_spec(rid: str) -> RouterSpec:
        pl = d.parsed_routers[rid]
        return RouterSpec(
            router=pl.name,
            version=pl.version,
            parameters=pl.params,
            candidates=[d.dag_nodes[cid].to_spec() for cid in d.router_candidates[rid]],
        )

    def _downstream(nid: str) -> list[str]:
        out = list(d.chain_successors[nid])
        if nid in d.fanout_dispatchers:
            arm = d.arms[nid]
            out += [*arm.entries, arm.collector]
        for rid in d.router_children.get(nid, []):
            out += d.router_candidates[rid]
        return out

    finished: set[str] = set()
    finishing: set[str] = set()

    def _finish(nid: str) -> None:
        if nid in finished:
            return
        if nid in finishing:
            raise MermaidParseError(f"Cycle through node '{nid}'. A DAG cannot loop back on itself.")
        finishing.add(nid)
        for child in _downstream(nid):
            _finish(child)
        node = d.dag_nodes[nid]
        if nid in d.fanout_dispatchers:
            target = d.fanout_dispatchers[nid].dst
            per_item = target in d.router_ids
            node.add_fanout_callback(
                DynamicFanOutCallback(
                    arm_root=None if per_item else d.dag_nodes[target].to_spec(),
                    arm_router=_router_spec(target) if per_item else None,
                    collector=d.dag_nodes[d.arms[nid].collector].to_spec(),
                )
            )
        for rid in d.router_children.get(nid, []):
            node.add_router_callback(RouterCallback(router=_router_spec(rid)))
        finishing.discard(nid)
        finished.add(nid)

    for nid in d.all_ids:
        _finish(nid)


def _roots(d: _Diagram) -> list[DAGNode]:
    """
    Return the roots: top-level nodes with no predecessor that are not a collector or on a router branch.

    A branch is submitted by its router at runtime, a collector by its fan-out.
    """
    excluded = {arm.collector for arm in d.arms.values()} | set(d.branch_tags) | set(d.scope)
    roots = [d.dag_nodes[nid] for nid in d.all_ids if not d.predecessors[nid] and nid not in excluded]
    if not roots:
        raise MermaidParseError(
            "No root nodes found — the graph may contain a cycle or all nodes "
            "are reachable from another node."
        )
    return roots


# ── Generator ────────────────────────────────────────────────────────────────


def _spec_label(spec: DAGTaskSpec, status: TaskStatus | None) -> str:
    """Build the mermaid label string for a DAGTaskSpec node."""
    label = spec.name
    if spec.version != 0:
        label += f"@{spec.version}"
    params_str = _serialize_params(spec.parameters)
    if params_str:
        label += f"({params_str})"
    if status is not None:
        label += f"{{{status.value}}}"
    return label


def _spec_queues(spec: DAGTaskSpec, out: dict[str, str]) -> dict[str, str]:
    """Every task spec id in the tree -> its queue, across every callback kind."""
    if str(spec.id) in out:
        return out
    out[str(spec.id)] = spec.queue
    for cb in spec.dag_callbacks:
        children: list[DAGTaskSpec | None] = []
        if isinstance(cb, (SimpleCallback, FanInCallback)):
            children.append(cb.task)
        elif isinstance(cb, RouterCallback):
            children += cb.router.candidates
        elif isinstance(cb, DynamicFanOutCallback):
            children += [cb.arm_root, cb.collector, *(cb.arm_router.candidates if cb.arm_router else [])]
        for child in children:
            if child is not None:
                _spec_queues(child, out)
    return out


# The start marker the generator draws for a root that does not run on the default queue.
_START_ID = "start"


def dag_spec_to_mermaid(
    spec: DAGTaskSpec,
    task_statuses: dict[str, TaskStatus] | None = None,
) -> str:
    """
    Generate a mermaid ``flowchart TD`` diagram from a :class:`~jobbers.models.dag.DAGTaskSpec` tree.

    This is the DAG *as submitted* (the plan): every router candidate is drawn, and each fan-out's arm template is drawn once, its leaves joining the
    collector with ``--o``. The output parses back to the same spec.

    A node's queue is the label on every edge into it (``src -->|heavy| dst``); a root on a
    non-default queue gets a ``start((start)) -->|heavy| root`` marker.

    :param spec: Root task spec; the tree is walked depth-first.
    :param task_statuses: Optional mapping of task-id string →
        :class:`~jobbers.models.task_status.TaskStatus` for colour-coding.
        When provided, a ``{STATUS}`` section is appended to each label and
        ``:::classname`` suffixes are added.
    :returns: Mermaid text including a ``classDef`` block (always present for
        frontend rendering convenience, even when no statuses are supplied).
    """
    return _MermaidWriter(spec, task_statuses or {}).write()


class _MermaidWriter:
    """One diagram being written: its node lines, edge lines, and the nodes already drawn."""

    def __init__(self, spec: DAGTaskSpec, statuses: dict[str, TaskStatus]) -> None:
        self.spec = spec
        self.statuses = statuses
        self.queues = _spec_queues(spec, {})
        self.node_lines: dict[str, str] = {}
        self.edge_lines: list[str] = []
        self.edge_seen: set[tuple[str, str, str]] = set()
        self.visited: set[str] = set()

    def write(self) -> str:
        if self.spec.queue != "default":
            self.node_lines[_START_ID] = f"    {_START_ID}((start))"
            self.add_edge(_START_ID, str(self.spec.id), "-->")
        self.walk(self.spec)
        lines = ["flowchart TD", "", *self.node_lines.values(), "", *self.edge_lines, "", _CLASS_DEFS]
        return "\n".join(lines)

    # ── lines ────────────────────────────────────────────────────────────────

    def add_edge(self, src: str, dst: str, arrow: str) -> None:
        # Every edge into a task carries its queue, so the edges into a join or a
        # collector agree, as the parser requires. Router ids are not in `queues`.
        queue = self.queues.get(dst, "default")
        label = f"|{queue}|" if queue != "default" else ""
        key = (src, dst, arrow)
        if key not in self.edge_seen:
            self.edge_seen.add(key)
            self.edge_lines.append(f"    {src} {arrow}{label} {dst}")

    def visit(self, s: DAGTaskSpec) -> bool:
        """Draw *s*'s node the first time it is reached; return whether this was the first time."""
        sid = str(s.id)
        if sid in self.visited:
            return False
        self.visited.add(sid)
        status = self.statuses.get(sid)
        class_sfx = f":::{_STATUS_CLASS[status]}" if status else ""
        self.node_lines[sid] = f'    {sid}["{_spec_label(s, status)}"]{class_sfx}'
        return True

    def emit_router(self, src_id: str, r: RouterSpec, arrow: str) -> None:
        """Draw the router node, the edge into it, and one selection edge per candidate."""
        rid = str(r.id)
        label = r.router
        if r.version != 0:
            label += f"@{r.version}"
        params_str = _serialize_params(r.parameters)
        if params_str:
            label += f"({params_str})"
        # A failed router's placeholder task carries the router node's own id, so a status
        # keyed by that id *is* this node's state. The {STATUS} suffix slot in a router
        # label is already reserved and stripped on parse, so this still round-trips.
        status = self.statuses.get(rid)
        cls = "router" if status is None else _ROUTER_STATUS_CLASS.get(status, "router")
        if status is not None:
            label += f"{{{status.value}}}"
        self.node_lines[rid] = f'    {rid}{{"{label}"}}:::{cls}'
        self.add_edge(src_id, rid, arrow)
        for candidate in r.candidates:
            self.add_edge(rid, str(candidate.id), "-->")

    def emit_fanout(self, src_id: str, cb: DynamicFanOutCallback) -> None:
        """Draw a fan-out's '==>' (into its per-item router, or its arm root) and its arm, ending at its collector."""
        if cb.arm_router is not None:
            # Per-item routing: the rhombus sits between dispatcher and arms.
            self.emit_router(src_id, cb.arm_router, "==>")
            for candidate in cb.arm_router.candidates:
                self.walk_arm(candidate, cb.collector)
            return
        assert cb.arm_root is not None  # noqa: S101 -- model validator guarantees it
        self.add_edge(src_id, str(cb.arm_root.id), "==>")
        self.walk_arm(cb.arm_root, cb.collector)

    # ── walks ────────────────────────────────────────────────────────────────

    def walk(self, s: DAGTaskSpec) -> None:
        """Draw a node outside any arm and everything after it, callbacks in order."""
        if not self.visit(s):
            return
        sid = str(s.id)
        for cb in s.dag_callbacks:
            if isinstance(cb, RouterCallback):
                self.emit_router(sid, cb.router, "-->")
                for candidate in cb.router.candidates:
                    self.walk(candidate)
            elif isinstance(cb, DynamicFanOutCallback):
                self.emit_fanout(sid, cb)
                self.walk(cb.collector)
            elif isinstance(cb, (SimpleCallback, FanInCallback)):
                self.add_edge(sid, str(cb.task.id), "-->")
                self.walk(cb.task)

    def walk_arm(self, s: DAGTaskSpec, collector: DAGTaskSpec) -> None:
        """
        Draw a node inside an arm and the rest of the arm after it, ending at *collector*.

        A node with no chain successor, router or nested fan-out is a leaf of the arm and
        joins *collector* with ``--o``. A nested dispatcher is never a leaf of *this* arm:
        its inner arm is drawn, and its inner collector continues this arm's chain (walked
        with ``walk_arm``, not ``walk``), so whatever ends that chain is what joins
        *collector*. This does not draw *collector* itself: it may be an inner collector
        that still needs ``walk_arm``, so walking it is the caller's job.
        """
        if not self.visit(s):
            return
        sid = str(s.id)
        successors = [cb for cb in s.dag_callbacks if isinstance(cb, (SimpleCallback, FanInCallback))]
        nested_fanouts = [cb for cb in s.dag_callbacks if isinstance(cb, DynamicFanOutCallback)]
        routers = [cb for cb in s.dag_callbacks if isinstance(cb, RouterCallback)]
        if not successors and not nested_fanouts and not routers:
            self.add_edge(sid, str(collector.id), "--o")
            return
        # A router inside the arm: its candidates are arm paths that end at this arm's
        # collector, exactly like chain successors.
        for router_cb in routers:
            self.emit_router(sid, router_cb.router, "-->")
            for candidate in router_cb.router.candidates:
                self.walk_arm(candidate, collector)
        for cb in successors:
            self.add_edge(sid, str(cb.task.id), "-->")
            self.walk_arm(cb.task, collector)
        for fanout in nested_fanouts:
            self.emit_fanout(sid, fanout)
            self.walk_arm(fanout.collector, collector)
