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
``-.->``, ``--o``). An unlabelled edge means the ``default`` queue. A node with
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
| ``-.->`` | **Error callback.** The source node fires this task on any permanent  |
|          | failure (``FAILED``, ``CANCELLED``, ``STALLED``, ``DROPPED``).       |
|          | Maps to the ``on_error`` argument of ``.then()`` / ``.merge()``.     |
|          | Each source node may have **at most one** ``-.->`` target.           |
+----------+-----------------------------------------------------------------------+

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
        err["notify_failure"]

        A --> B
        A --> C
        B --> D
        C --> D
        D --> E
        A -.-> err

``B`` and ``C`` fan in to ``D`` (detected automatically from the two incoming
``-->`` edges).  ``A`` runs on the ``heavy`` queue and fires ``err`` on permanent failure.
"""

from __future__ import annotations

import base64
import json
import re
from typing import TYPE_CHECKING, Any, NamedTuple

from ulid import ULID

from jobbers.models.dag import (
    DAGNode,
    DAGTaskSpec,
    DynamicFanOutCallback,
    ErrorCallback,
    FanInCallback,
    RouterCallback,
    RouterSpec,
    SimpleCallback,
    validate_fan_in_cardinality,
)
from jobbers.models.queue_config import QUEUE_NAME_RE
from jobbers.models.task_status import TaskStatus

if TYPE_CHECKING:
    from collections.abc import Iterable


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

# Parses: task_name[@version][(params)]. The retired :queue segment is still matched, so
# it can be rejected with a message naming its replacement rather than as a bad label.
_LABEL_RE = re.compile(
    r"^(?P<name>[a-zA-Z_][a-zA-Z0-9_]*)(?:@(?P<version>\d+))?(?::(?P<queue>[a-zA-Z_][a-zA-Z0-9_]*))?(?:\((?P<params>[^)]*)\))?$"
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

# The retired fan-out spellings, '-->>' and '--"key">>'. Neither is valid mermaid.
_LEGACY_FANOUT_RE = re.compile(r'-->>|--"[^"]*">>')

# Strip :::classname suffixes that remain after node-label removal.
_CLASS_SUFFIX_RE = re.compile(r":::\w+")

# Lines that carry no node or edge information.
_SKIP_PREFIXES = (
    "flowchart",
    "graph ",
    "subgraph",
    "end",
    "classDef",
    "classRef",
    "%%",
    "style ",
    "linkStyle ",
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
    "    classDef router    fill:#E6D7FF,stroke:#7A4FBF,color:#000\n"
    # Its own class rather than reusing `stalled`, so the colour for a decision-node
    # outcome can move without touching task statuses. Shape already distinguishes a
    # degraded rhombus from a stalled rectangle, so sharing the amber is safe for now.
    "    classDef degraded  fill:#FFD580,stroke:#CC8800,color:#000"
)

# How a router node is coloured, given the status of the placeholder task that shares its
# id. Absent from task_statuses (the normal case -- the router resolved, or the run has not
# reached it) leaves the node `router` purple: purple means "decision point", and the thing
# that went green is the candidate it picked, which is already its own node.
_ROUTER_STATUS_CLASS: dict[TaskStatus, str] = {
    # A halted routing. The run is stuck and resumable.
    TaskStatus.FAILED: "failed",
    # A placeholder only ever reaches COMPLETED by falling back to its '-.->' path --
    # neither a success nor a failure, so neither green nor red.
    TaskStatus.COMPLETED: "degraded",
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


def _parse_params(raw: str) -> dict[str, Any]:
    """
    Parse ``'key=val, key=val, ...'`` into a dict with type-coerced values.

    Handles quoted values that contain commas or spaces.
    """
    result: dict[str, Any] = {}
    pos = 0
    s = raw.strip()
    while pos < len(s):
        # Skip whitespace / comma separators.
        while pos < len(s) and s[pos] in " \t,":
            pos += 1
        if pos >= len(s):
            break
        key_m = re.match(r"([a-zA-Z_][a-zA-Z0-9_]*)\s*=\s*", s[pos:])
        if not key_m:
            break
        key = key_m.group(1)
        pos += key_m.end()
        # Read value: quoted or up to next comma.
        if pos < len(s) and s[pos] in ('"', "'"):
            quote = s[pos]
            end = s.find(quote, pos + 1)
            val_raw = s[pos : end + 1] if end != -1 else s[pos:]
            pos = end + 1 if end != -1 else len(s)
        else:
            comma = s.find(",", pos)
            if comma == -1:
                val_raw, pos = s[pos:], len(s)
            else:
                val_raw, pos = s[pos:comma], comma + 1
        result[key] = _parse_param_value(val_raw)
    return result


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


def _extract_edges_from_line(
    line: str,
    success_edges: list[Edge],
    error_edges: list[Edge],
    fanout_edges: list[FanOutEdge],
    fanin_edges: list[FanInEdge],
) -> None:
    """
    Parse edge patterns from a cleaned mermaid line.

    Handles chained edges on one line (``A --> B --> C``) and mixed
    inline node+edge syntax after node labels have been stripped.

    Supported operators:

    - ``-->``         success callback (or fan-in when dest has ≥ 2 sources)
    - ``-.->``        error callback
    - ``==>``         dynamic fan-out (dispatcher → arm root)
    - ``--o``         fan-in boundary (arm terminal → collector)

    Fan-out used to be written ``-->>``, or ``--"key">>`` to read another results key. Mermaid
    rejects both, so a diagram using them could not be rendered. They are now a parse
    error naming the replacement, rather than lexing as a ``-->`` with a stray ``>``.
    """
    if _LEGACY_FANOUT_RE.search(line):
        raise MermaidParseError(
            f"Fan-out edges are written '==>' (mermaid's thick arrow), not '-->>' or "
            f'\'--"key">>\': {line.strip()!r}. A fan-out always reads results["items"].'
        )
    # An arrow may carry a mermaid pipe label, ``A -->|heavy| B``: the queue its target
    # runs on. It is the only edge-label form.
    tokens = re.split(r"\s*(==>|--o|-\.->|-->)(?:\|([^|]*)\|)?\s*", line)
    # re.split with two groups produces: [pre, op, label, post, op, label, post, ...] --
    # stride 3; label is None when the arrow has none.
    i = 1
    while i < len(tokens) - 1:
        op, label = tokens[i], tokens[i + 1]
        src_m = re.search(r"\b(\w+)\s*$", tokens[i - 1])
        dst_m = re.match(r"\s*(\w+)", tokens[i + 2])
        i += 3
        if not src_m or not dst_m:
            continue
        src, dst = src_m.group(1), dst_m.group(1)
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
        elif op == "-.->":
            error_edges.append(Edge(src, dst, queue))
        elif op == "==>":
            fanout_edges.append(FanOutEdge(src, dst, queue))
        elif op == "--o":
            fanin_edges.append(FanInEdge(src, dst, queue))


class LexedDiagram(NamedTuple):
    """Everything ``_lex_mermaid`` extracts from a diagram, before any validation."""

    node_labels: dict[str, str]  # task node id → raw label
    router_labels: dict[str, str]  # router node id → raw label
    success_edges: list[Edge]  # -->
    error_edges: list[Edge]  # -.->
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
    error_edges: list[Edge] = []
    fanout_edges: list[FanOutEdge] = []
    fanin_edges: list[FanInEdge] = []
    start_ids: set[str] = set()

    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or any(line.startswith(p) for p in _SKIP_PREFIXES):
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
        _extract_edges_from_line(cleaned, success_edges, error_edges, fanout_edges, fanin_edges)

    return LexedDiagram(
        node_labels, router_labels, success_edges, error_edges, fanout_edges, fanin_edges, start_ids
    )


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
    for kind, edges in (("-.->", lexed.error_edges), ("==>", lexed.fanout_edges), ("--o", lexed.fanin_edges)):
        for e in edges:
            if e.src in starts or e.dst in starts:
                raise MermaidParseError(
                    f"Start marker '{e.src if e.src in starts else e.dst}' is on a '{kind}' edge. "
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
        *lexed.error_edges,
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
        ("-.->", lexed.error_edges),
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
    error_edges: list[Edge],
    fanout_edges: list[FanOutEdge],
    fanin_edges: list[FanInEdge],
) -> None:
    """
    Reject edge shapes a router node cannot take part in.

    A router is not a task: it cannot be an error target, a fan-out arm terminal,
    a dispatcher, or another router's candidate. It also cannot be a DAG root --
    something has to produce the results it routes on -- and it takes exactly one
    incoming edge, which is what fixes whether it routes in simple or per-item mode.

    Candidate ULIDs are pre-assigned at parse time, so any second path into a router
    or into one of its candidates would submit the same task id twice; both shapes are
    rejected here rather than left to produce a duplicate submit at runtime.
    """
    if not router_ids:
        return

    for edge in error_edges:
        if edge.dst in router_ids:
            raise MermaidParseError(
                f"Error edge '-.->' points at router '{edge.dst}'. Error callbacks must target a task node."
            )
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
        + [(e.src, e.dst, "-.->") for e in error_edges]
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
        # A degraded path is only meaningful for a router that decides once. A per-item
        # router ('==>') decides per item and the fan-out is all-or-nothing: the first
        # item it cannot route abandons the whole fan-out for a placeholder, so there is
        # no coherent per-item degraded node -- it would have to run for some arms and
        # not others, with no collector sized for the mix. Rejected rather than silently
        # ignored, which is what folding it into the dispatcher's error edge amounted to.
        incoming_arrow = next(arrow for src, dst, arrow in all_edges if dst == rid)
        if incoming_arrow == "==>" and rid in {e.src for e in error_edges}:
            raise MermaidParseError(
                f"Per-item router '{rid}' has a '-.->' degraded edge. A '==>' fan-out is "
                "all-or-nothing: a routing failure abandons the whole fan-out. Put the "
                "'-.->' on the dispatcher instead to handle the dispatcher's own failure."
            )
        # A degraded node is owned by its router the same way a candidate is: its ULID is
        # pre-assigned and it is submitted only when that router falls back. A second
        # router (or any task) pointing at it would submit the same id again, and making
        # that safe would need an implicit fan-in nobody declared. Two routers that both
        # want a fallback get one degraded node each.
        for did in sorted(e.dst for e in error_edges if e.src == rid):
            others = sorted(
                f"'{src}' ({arrow})"
                for src, dst, arrow in all_edges
                if dst == did and not (src == rid and arrow == "-.->")
            )
            if others:
                raise MermaidParseError(
                    f"Degraded node '{did}' of router '{rid}' also has incoming edge(s) from "
                    f"{', '.join(others)}. A degraded node is submitted only when its router "
                    "falls back; give each router its own degraded node."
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

    :param text: Raw mermaid ``flowchart TD`` text.
    :returns: Root ``DAGNode`` instances — nodes with no incoming ``-->`` edges.
    :raises MermaidParseError: If the text contains invalid node labels, multiple
        error callbacks on the same source, or no reachable root nodes.
    """
    lexed = _lex_mermaid(text)
    root_queues = _take_start_edges(lexed)
    node_labels = lexed.node_labels
    router_labels = lexed.router_labels
    success_edges = lexed.success_edges
    error_edges = lexed.error_edges
    fanout_edges = lexed.fanout_edges
    fanin_edges = lexed.fanin_edges

    all_edge_count = len(success_edges) + len(fanout_edges) + len(fanin_edges)
    if not node_labels and not router_labels and not all_edge_count:
        raise MermaidParseError("No nodes found in the mermaid text.")

    router_ids = set(router_labels)
    _validate_router_edges(router_ids, success_edges, error_edges, fanout_edges, fanin_edges)

    # Validate fanout/fanin pairings up-front.
    # Each dispatcher may have at most one ==> edge; each --o target identifies one collector.
    fanout_dispatchers: dict[str, FanOutEdge] = {}
    for fo in fanout_edges:
        if fo.src in fanout_dispatchers:
            raise MermaidParseError(
                f"Node '{fo.src}' has multiple '==>'' fan-out edges; at most one is allowed."
            )
        fanout_dispatchers[fo.src] = fo

    fanin_map: dict[str, FanInEdge] = {}  # arm_terminal → FanInEdge
    for fi in fanin_edges:
        if fi.src in fanin_map:
            raise MermaidParseError(
                f"Node '{fi.src}' has multiple '--o'' fan-in edges; at most one is allowed."
            )
        fanin_map[fi.src] = fi

    # Auto-register nodes that appear only in edges (no explicit label definition).
    # Router ids are excluded: a bare identifier in an edge is a task node.
    #
    # Insertion-ordered (a dict used as an ordered set) rather than a plain set: the
    # returned root list is built by iterating this, so a set made root order depend on
    # string hashing -- which is randomised per process. Diagrams with two roots handed
    # them back in an order that changed between runs, and anything taking `roots[0]`
    # got a different task depending on PYTHONHASHSEED. Declaration order is the one
    # order a diagram's author can predict.
    all_ids: dict[str, None] = dict.fromkeys(node_labels)
    for nid in root_queues:
        if nid not in all_ids:
            node_labels[nid] = nid
            all_ids[nid] = None
    for edge in (
        list(success_edges)
        + list(error_edges)
        + [Edge(fo.src, fo.dst) for fo in fanout_edges]
        + [Edge(fi.src, fi.dst) for fi in fanin_edges]
    ):
        for nid in (edge.src, edge.dst):
            if nid not in all_ids and nid not in router_ids:
                node_labels[nid] = nid  # label defaults to the node identifier
                all_ids[nid] = None

    # Parse each label → ParsedLabel(name, version, queue, params).
    parsed: dict[str, ParsedLabel] = {}
    for nid, label in node_labels.items():
        try:
            parsed[nid] = _parse_label(label)
        except MermaidParseError as exc:
            raise MermaidParseError(f"Node '{nid}': {exc}") from exc

    # Router labels share the task grammar. A router has no queue, so the task-label hint
    # (label the edge into the node) would be wrong here: it gets its own message.
    parsed_routers: dict[str, ParsedLabel] = {}
    for rid, label in router_labels.items():
        m = _LABEL_RE.match(_STATUS_SUFFIX_RE.sub("", label).strip())
        if m and m.group("queue") is not None:
            raise MermaidParseError(
                f"Router '{rid}' declares a queue (':{m.group('queue')}'). Routers do not run on a "
                f"queue; label the edges to its candidates instead: '{rid} -->|{m.group('queue')}| C'."
            )
        try:
            parsed_routers[rid] = _parse_label(label)
        except MermaidParseError as exc:
            raise MermaidParseError(f"Router '{rid}': {exc}") from exc

    queues = _resolve_queues(lexed, parsed, root_queues)

    # TODO: validate queue names against the database.
    # Every queue this DAG references is known at this point; collect them with a set
    # comprehension and resolve in a single query rather than per-node:
    #
    #   known = set(queues.values())
    #   unknown = known - await state_manager.get_known_queues(known)
    #   if unknown:
    #       raise MermaidParseError(f"Unknown queues: {', '.join(sorted(unknown))}")
    #
    # parse_mermaid_dag is synchronous and holds no StateManager, so this belongs in
    # StateManager.submit_dag instead -- which also covers programmatic callers and
    # POST /cron-dags, both of which bypass the route handler.

    # Build DAGNode objects with pre-assigned ULIDs.
    dag_nodes: dict[str, DAGNode] = {
        nid: DAGNode(pl.name, version=pl.version, queue=queues[nid], parameters=pl.params, task_id=ULID())
        for nid, pl in parsed.items()
    }

    # ── Router nodes ──────────────────────────────────────────────────────────
    # A router's outgoing '-->' edges name its candidates. They are selection
    # edges, not chain edges, so they are kept out of the ordinary wiring below.
    router_candidates: dict[str, list[str]] = {rid: [] for rid in router_ids}
    for edge in success_edges:
        if edge.src in router_ids:
            router_candidates[edge.src].append(edge.dst)
    for rid, cand_ids in router_candidates.items():
        _check_candidate_uniqueness(rid, [dag_nodes[c] for c in cand_ids])

    # Build error-callback map: source → error target (at most one per source).
    error_map: dict[str, str] = {}
    for edge in error_edges:
        if edge.src in error_map and error_map[edge.src] != edge.dst:
            raise MermaidParseError(
                f"Node '{edge.src}' has multiple '-.->'' error edges; at most one is allowed."
            )
        error_map[edge.src] = edge.dst

    # Each router's parent, and each parent's routers in declaration order. A '-->' into a
    # rhombus is simple mode (a router takes exactly one incoming edge, see
    # _validate_router_edges); a per-item router is reached by '==>' instead and becomes
    # its fan-out's arm router.
    router_parents: dict[str, str] = {e.dst: e.src for e in success_edges if e.dst in router_ids}
    router_children: dict[str, list[str]] = {}
    for rid, parent_id in router_parents.items():
        router_children.setdefault(parent_id, []).append(rid)

    # Chain successors: the task nodes a node's own '-->' edges point at. Selection edges
    # into a router are not chain edges -- the router's candidates are reached through it.
    chain_successors: dict[str, list[str]] = {nid: [] for nid in all_ids}
    for edge in success_edges:
        if edge.src not in router_ids and edge.dst not in router_ids:
            chain_successors[edge.src].append(edge.dst)

    # ── Fan-out arms ──────────────────────────────────────────────────────────
    # Everything between a '==>' and its '--o' is the arm: a subgraph instantiated once
    # per item at runtime. Each arm is a scope of its own, and the rules about what may
    # cross its boundary are checked against scopes below rather than shape by shape.
    #
    # An arm is found by walking from its entry -- the '==>' target, or a per-item
    # router's candidates -- through '-->' and '-.->' edges. A nested dispatcher inside
    # the arm is one compound node: its own arm is a separate (inner) scope, and the walk
    # resumes at its collector, which belongs to this arm. '--o' edges are the exits.
    arms: dict[str, _Arm] = {}
    arms_in_progress: set[str] = set()

    def _arm(dispatcher_id: str) -> _Arm:
        if dispatcher_id in arms:
            return arms[dispatcher_id]
        if dispatcher_id in arms_in_progress:
            raise MermaidParseError(f"Fan-out from '{dispatcher_id}' feeds back into its own arm.")
        arms_in_progress.add(dispatcher_id)
        fo = fanout_dispatchers[dispatcher_id]
        entries = router_candidates[fo.dst] if fo.dst in router_ids else [fo.dst]
        members: dict[str, None] = {}
        collectors: set[str] = set()
        for entry in entries:
            entry_collectors: set[str] = set()
            frontier = [entry]
            while frontier:
                nid = frontier.pop()
                if nid in fanin_map:
                    entry_collectors.add(fanin_map[nid].dst)
                if nid in members:
                    continue
                members[nid] = None
                if nid in error_map:
                    frontier.append(error_map[nid])
                frontier.extend(chain_successors[nid])
                # A router inside the arm is part of the arm: its candidates (and its
                # degraded node) run in the same arm instance. At runtime the chosen
                # candidate is registered in the instance's scope before the router's
                # parent closes, so the collector waits for the routed branch too.
                for rid in router_children.get(nid, []):
                    frontier.extend(router_candidates[rid])
                    if rid in error_map:
                        frontier.append(error_map[rid])
                # A nested fan-out is one compound step of this arm: its own arm is a
                # separate scope, and its collector belongs to this one, so the walk
                # resumes there. Its collector is pending in this arm's instance until it
                # has run, which keeps the arm open; work after the dispatcher or after
                # the collector is ordinary work in this arm.
                if nid in fanout_dispatchers:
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
        arms_in_progress.discard(dispatcher_id)
        arms[dispatcher_id] = _Arm(entries, collector_id, set(members))
        return arms[dispatcher_id]

    # scope: task node -> the dispatcher whose arm it is in (innermost); absent = top level.
    scope: dict[str, str] = {}
    for dispatcher_id in fanout_dispatchers:
        for nid in _arm(dispatcher_id).members:
            owner = scope.setdefault(nid, dispatcher_id)
            if owner != dispatcher_id:
                raise MermaidParseError(
                    f"Node '{nid}' is in the arms of both '{owner}' and '{dispatcher_id}'. "
                    "Each fan-out needs its own arm nodes."
                )

    def _where(nid: str) -> str:
        return f"the arm of '{scope[nid]}'" if nid in scope else "the top level"

    # The only ways into an arm are its '==>' and out of it its '--o'. Any other edge
    # across the boundary has no meaning -- an arm is cloned per item, so an edge between
    # it and a node outside would join one node to N copies -- and was silently dropped.
    for src, dst, arrow in [(e.src, e.dst, "-->") for e in success_edges] + [
        (e.src, e.dst, "-.->") for e in error_edges
    ]:
        if src in router_ids or dst in router_ids:
            continue
        if scope.get(src) != scope.get(dst):
            raise MermaidParseError(
                f"Edge '{src} {arrow} {dst}' crosses a fan-out arm boundary ('{src}' is in "
                f"{_where(src)}, '{dst}' in {_where(dst)}). An arm is entered only by "
                "'==>' and left only by '--o'."
            )
    for fi in fanin_edges:
        if fi.src not in scope:
            raise MermaidParseError(
                f"'{fi.src} --o {fi.dst}' is not inside a fan-out arm. '--o' closes an arm started by '==>'."
            )

    # ── Fan-in classification ─────────────────────────────────────────────────
    # Tag every node on a *conditional* path -- one that runs only in some outcomes -- with
    # the (decision, branch) it belongs to:
    #
    # - a router's candidate: (router, candidate). Two nodes tagged with different
    #   candidates of the same router are mutually exclusive -- only one of them ever runs
    #   -- which is what lets converging branches skip fan-in promotion below.
    # - an error path: (f"-.->{source}", handler). It runs only if its source fails, so a
    #   join mixing it with anything else cannot be sized: in `A --> B; A -.-> E; E --> C;
    #   B --> C`, C's set would wait for one of B and E forever. Before this tag existed,
    #   the set was silently sized to the success path alone and E's close was a no-op.
    #   A decision key per source keeps two different error paths from being mistaken for
    #   alternatives of one decision.
    #
    # A dispatcher is followed through to its collector: the fan-out runs only if its
    # branch does.
    branch_tags: dict[str, set[tuple[str, str]]] = {}

    def _tag_branch(decision: str, branch: str) -> None:
        seen: set[str] = set()
        frontier = [branch]
        while frontier:
            nid = frontier.pop()
            if nid in seen:
                continue
            seen.add(nid)
            branch_tags.setdefault(nid, set()).add((decision, branch))
            frontier.extend(chain_successors[nid])
            if nid in fanout_dispatchers:
                frontier.append(arms[nid].collector)

    for rid, cand_ids in router_candidates.items():
        for cid in cand_ids:
            _tag_branch(rid, cid)
    for src, handler in error_map.items():
        if src not in router_ids:  # a router's '-.->' is its degraded path, not an error path
            _tag_branch(f"-.->{src}", handler)

    # Predecessors over chain edges. Every chain edge joins two nodes in one scope (checked
    # above), so this one map and one classification cover the top level and every arm.
    predecessors: dict[str, list[str]] = {nid: [] for nid in all_ids}
    for src, succs in chain_successors.items():
        for dst in succs:
            predecessors[dst].append(src)

    # Fan-in collectors: destinations with ≥ 2 predecessors -- except where every
    # predecessor is a distinct branch of the same router. Those are mutually exclusive:
    # exactly one runs, so promoting them to a fan-in would leave the collector waiting on
    # branches that never execute. Inside an arm, that is converging per-item branches.
    fan_in_collectors: set[str] = set()
    for dst, srcs in predecessors.items():
        if len(srcs) < 2:
            continue
        verdict = _classify_predecessors(srcs, branch_tags)
        if verdict == "alternatives":
            continue
        if verdict == "mixed":
            conditional = sorted(src for src in srcs if src in branch_tags)
            other = sorted(set(srcs) - set(conditional))
            raise MermaidParseError(
                f"Node '{dst}' mixes conditional predecessor(s) {conditional} -- on a router "
                f"branch or an error path -- with {other or 'other conditional branches'}. A "
                "fan-in set cannot be sized when its predecessors are not all guaranteed to run."
            )
        fan_in_collectors.add(dst)

    # DAGNode.merge() is called once per predecessor below (to allow each predecessor
    # its own on_error node), so it never sees the full group and can't run its own
    # cardinality check -- validate the full group here instead (mirrors
    # task_processor.py's _spec_to_dag_node, which has the same per-predecessor loop).
    for dst in fan_in_collectors:
        validate_fan_in_cardinality(tuple(dag_nodes[src] for src in predecessors[dst]), dag_nodes[dst])

    # An error callback normally rides on another callback -- a chain successor, a
    # fan-out or a router. A node with none of those (a leaf, an arm's last step, a
    # collector with nothing after it) gets an ErrorCallback of its own instead, so its
    # '-.->' edge is never dropped.
    for edge in error_edges:
        src = edge.src
        if src in router_ids:
            continue  # a router's degraded edge
        if not (chain_successors[src] or src in fanout_dispatchers or src in router_children):
            dag_nodes[src].on_error(dag_nodes[edge.dst])

    # ── Wiring ────────────────────────────────────────────────────────────────
    # Chain edges are live references (`.then()` / `merge()`), so their order is free.
    for src, succs in chain_successors.items():
        error_nid = error_map.get(src)
        on_error = dag_nodes[error_nid] if error_nid else None
        for dst in succs:
            if dst in fan_in_collectors:
                DAGNode.merge(dag_nodes[src], into=dag_nodes[dst], on_error=on_error)
            else:
                dag_nodes[src].then(dag_nodes[dst], on_error=on_error)

    def _router_spec(rid: str) -> RouterSpec:
        """Serialise a router node and its candidate subtrees."""
        pl = parsed_routers[rid]
        return RouterSpec(
            router=pl.name,
            version=pl.version,
            parameters=pl.params,
            candidates=[dag_nodes[cid].to_spec() for cid in router_candidates[rid]],
        )

    # Fan-out and router callbacks are not live: each *snapshots* the nodes it carries with
    # `to_spec()`. So they are attached bottom-up -- a node's callbacks only once
    # everything downstream of it is finished -- and a snapshot cannot miss a callback
    # attached later, whatever order the diagram declares its edges in.
    #
    # The two '-.->' edges in play on a router are different obligations and both are
    # carried: the parent's own ('A -.-> E') fires when A fails permanently, in which case
    # the routing never ran at all; the router's ('R -.-> D') fires when the routing
    # itself fails after A completed.
    def _downstream(nid: str) -> list[str]:
        out = list(chain_successors[nid])
        if nid in error_map:
            out.append(error_map[nid])
        if nid in fanout_dispatchers:
            arm = arms[nid]
            out += [*arm.entries, arm.collector]
        for rid in router_children.get(nid, []):
            out += router_candidates[rid]
            if rid in error_map:
                out.append(error_map[rid])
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
        error_nid = error_map.get(nid)
        if nid in fanout_dispatchers:
            fo = fanout_dispatchers[nid]
            dag_nodes[nid].add_fanout_callback(
                DynamicFanOutCallback(
                    arm_root=None if fo.dst in router_ids else dag_nodes[fo.dst].to_spec(),
                    arm_router=_router_spec(fo.dst) if fo.dst in router_ids else None,
                    collector=dag_nodes[arms[nid].collector].to_spec(),
                    error_callback=dag_nodes[error_nid].to_spec() if error_nid else None,
                )
            )
        for rid in router_children.get(nid, []):
            degraded_nid = error_map.get(rid)
            dag_nodes[nid].add_router_callback(
                RouterCallback(
                    router=_router_spec(rid),
                    error_callback=dag_nodes[error_nid].to_spec() if error_nid else None,
                    degraded_callback=dag_nodes[degraded_nid].to_spec() if degraded_nid else None,
                )
            )
        finishing.discard(nid)
        finished.add(nid)

    for nid in all_ids:
        _finish(nid)

    # Roots: top-level nodes with no predecessors that are not a collector, an error
    # target, or inside a router branch -- a branch is submitted by its router at runtime,
    # an error target by its source's failure, a collector by its fan-out.
    collector_ids = {arm.collector for arm in arms.values()}
    excluded = collector_ids | set(error_map.values()) | set(branch_tags) | set(scope)
    roots = [dag_nodes[nid] for nid in all_ids if not predecessors[nid] and nid not in excluded]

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
        children: list[DAGTaskSpec | None] = [cb.error_callback]
        if isinstance(cb, (SimpleCallback, FanInCallback)):
            children.append(cb.task)
        elif isinstance(cb, RouterCallback):
            children += [cb.degraded_callback, *cb.router.candidates]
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

    This is the DAG *as submitted* (the plan): every router candidate and every error path
    is drawn, and each fan-out's arm template is drawn once, its leaves joining the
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
    node_lines: dict[str, str] = {}
    edge_lines: list[str] = []
    edge_seen: set[tuple[str, str, str]] = set()
    visited: set[str] = set()
    queues = _spec_queues(spec, {})

    def _node_line(s: DAGTaskSpec) -> str:
        sid = str(s.id)
        status = task_statuses.get(sid) if task_statuses else None
        label = _spec_label(s, status)
        class_sfx = f":::{_STATUS_CLASS[status]}" if status else ""
        return f'    {sid}["{label}"]{class_sfx}'

    def _add_edge(src: str, dst: str, arrow: str) -> None:
        # Every edge into a task carries its queue, so the edges into a join or a
        # collector agree, as the parser requires. Router ids are not in `queues`.
        queue = queues.get(dst, "default")
        label = f"|{queue}|" if queue != "default" else ""
        key = (src, dst, arrow)
        if key not in edge_seen:
            edge_seen.add(key)
            edge_lines.append(f"    {src} {arrow}{label} {dst}")

    if spec.queue != "default":
        node_lines[_START_ID] = f"    {_START_ID}((start))"
        _add_edge(_START_ID, str(spec.id), "-->")

    def _walk_arm(s: DAGTaskSpec, collector: DAGTaskSpec) -> None:
        """
        Walk an arm spec tree in expanded mode.

        Nodes with no ``SimpleCallback``/``FanInCallback`` successors *and* no nested
        ``DynamicFanOutCallback`` are true leaf nodes; they connect to *collector* via
        ``--o``.  Intermediate nodes emit ``-->`` to their successors.  A node that is
        itself a dispatcher (has a nested ``DynamicFanOutCallback``) is never a leaf of
        *this* arm — dynamic fan-outs are generated automatically from a predictable
        shape, so that shape is checked up front rather than inferred from the absence
        of ordinary successors. Its inner arm is expanded recursively, and the inner
        collector continues *this* arm's chain (walked via ``_walk_arm``, not ``_walk``)
        so the eventual leaf — the inner collector itself, or whatever follows it — is
        the one that connects to the outer *collector*, not the dispatcher.

        Note this function does *not* call ``_walk(collector)`` itself: a *collector*
        passed in here may be an inner collector that still needs ``_walk_arm`` treatment
        (see the nested-fanout branch below), so walking it as a plain node is the
        caller's responsibility once this function returns — mirrors how the top-level
        ``_walk`` already does this for the outermost ``DynamicFanOutCallback``.
        """
        sid = str(s.id)
        if sid in visited:
            return
        visited.add(sid)
        node_lines[sid] = _node_line(s)

        arm_successors = [cb for cb in s.dag_callbacks if isinstance(cb, (SimpleCallback, FanInCallback))]
        nested_fanouts = [cb for cb in s.dag_callbacks if isinstance(cb, DynamicFanOutCallback)]
        routers = [cb for cb in s.dag_callbacks if isinstance(cb, RouterCallback)]

        # A leaf's own error handler: not a successor, so the node is still the arm's leaf.
        for err_cb in (cb for cb in s.dag_callbacks if isinstance(cb, ErrorCallback)):
            _add_edge(sid, str(err_cb.error_callback.id), "-.->")
            _walk(err_cb.error_callback)

        if not arm_successors and not nested_fanouts and not routers:
            # Leaf: arm ends here — connect to the outer collector.
            _add_edge(sid, str(collector.id), "--o")
            return

        # A router inside the arm: its candidates (and degraded node) are arm paths that
        # end at this arm's collector, exactly like chain successors.
        for router_cb in routers:
            _emit_router(sid, router_cb.router, "-->")
            if router_cb.error_callback is not None:
                _add_edge(sid, str(router_cb.error_callback.id), "-.->")
                _walk(router_cb.error_callback)
            if router_cb.degraded_callback is not None:
                _add_edge(str(router_cb.router.id), str(router_cb.degraded_callback.id), "-.->")
                _walk_arm(router_cb.degraded_callback, collector)
            for candidate in router_cb.router.candidates:
                _walk_arm(candidate, collector)

        for arm_cb in arm_successors:
            child_id = str(arm_cb.task.id)
            _add_edge(sid, child_id, "-->")
            if arm_cb.error_callback is not None:
                _add_edge(sid, str(arm_cb.error_callback.id), "-.->")
                _walk(arm_cb.error_callback)
            _walk_arm(arm_cb.task, collector)

        for dag_cb in nested_fanouts:
            if dag_cb.arm_router is not None:
                _emit_router(sid, dag_cb.arm_router, "==>")
                for candidate in dag_cb.arm_router.candidates:
                    _walk_arm(candidate, dag_cb.collector)
            else:
                assert dag_cb.arm_root is not None  # noqa: S101 -- model validator guarantees it
                _add_edge(sid, str(dag_cb.arm_root.id), "==>")
                _walk_arm(dag_cb.arm_root, dag_cb.collector)
            if dag_cb.error_callback is not None:
                _add_edge(sid, str(dag_cb.error_callback.id), "-.->")
                _walk(dag_cb.error_callback)
            # The inner collector continues this (outer) arm's chain rather than being
            # walked as a plain node -- see the docstring note above.
            _walk_arm(dag_cb.collector, collector)

    def _router_line(r: RouterSpec) -> str:
        label = r.router
        if r.version != 0:
            label += f"@{r.version}"
        params_str = _serialize_params(r.parameters)
        if params_str:
            label += f"({params_str})"
        # A failed router's placeholder task carries the router node's own id, so a status
        # keyed by that id *is* this node's state. The {STATUS} suffix slot in a router
        # label is already reserved and stripped on parse, so this still round-trips.
        status = task_statuses.get(str(r.id)) if task_statuses else None
        cls = "router" if status is None else _ROUTER_STATUS_CLASS.get(status, "router")
        if status is not None:
            label += f"{{{status.value}}}"
        return f'    {r.id}{{"{label}"}}:::{cls}'

    def _emit_router(src_id: str, r: RouterSpec, arrow: str) -> None:
        """Emit the router node, the edge into it, and one selection edge per candidate."""
        rid = str(r.id)
        node_lines[rid] = _router_line(r)
        _add_edge(src_id, rid, arrow)
        for candidate in r.candidates:
            _add_edge(rid, str(candidate.id), "-->")

    def _walk(s: DAGTaskSpec) -> None:
        sid = str(s.id)
        if sid in visited:
            return
        visited.add(sid)
        node_lines[sid] = _node_line(s)

        for cb in s.dag_callbacks:
            if isinstance(cb, RouterCallback):
                _emit_router(sid, cb.router, "-->")
                # Two distinct edges: the parent's own error edge hangs off the parent,
                # the degraded path off the rhombus. _add_edge dedupes, so a parent with
                # several callbacks sharing one error_callback still emits one edge.
                if cb.error_callback is not None:
                    _add_edge(sid, str(cb.error_callback.id), "-.->")
                    _walk(cb.error_callback)
                if cb.degraded_callback is not None:
                    _add_edge(str(cb.router.id), str(cb.degraded_callback.id), "-.->")
                    _walk(cb.degraded_callback)
                for candidate in cb.router.candidates:
                    _walk(candidate)
                continue

            if isinstance(cb, DynamicFanOutCallback):
                if cb.arm_router is not None:
                    # Per-item routing: the rhombus sits between dispatcher and arms.
                    _emit_router(sid, cb.arm_router, "==>")
                    if cb.error_callback is not None:
                        _add_edge(sid, str(cb.error_callback.id), "-.->")
                        _walk(cb.error_callback)
                    for candidate in cb.arm_router.candidates:
                        _walk_arm(candidate, cb.collector)
                    _walk(cb.collector)
                    continue
                assert cb.arm_root is not None  # noqa: S101 -- model validator guarantees it
                _add_edge(sid, str(cb.arm_root.id), "==>")
                if cb.error_callback is not None:
                    _add_edge(sid, str(cb.error_callback.id), "-.->")
                    _walk(cb.error_callback)
                _walk_arm(cb.arm_root, cb.collector)
                _walk(cb.collector)
                continue

            if isinstance(cb, ErrorCallback):
                _add_edge(sid, str(cb.error_callback.id), "-.->")
                _walk(cb.error_callback)
                continue

            if not isinstance(cb, (SimpleCallback, FanInCallback)):
                continue
            child_id = str(cb.task.id)
            _add_edge(sid, child_id, "-->")

            if cb.error_callback is not None:
                _add_edge(sid, str(cb.error_callback.id), "-.->")
                _walk(cb.error_callback)

            _walk(cb.task)

    _walk(spec)

    lines = ["flowchart TD", ""]
    lines.extend(node_lines.values())
    lines.append("")
    lines.extend(edge_lines)
    lines.append("")
    lines.append(_CLASS_DEFS)
    return "\n".join(lines)
