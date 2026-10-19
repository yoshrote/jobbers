"""Tests for the mermaid DAG parser and generator."""

from __future__ import annotations

import base64
import json
import re
from typing import Annotated

import pytest
from ulid import ULID

from jobbers.models.dag import (
    DAGTaskSpec,
    DynamicFanOutCallback,
    ErrorCallback,
    FanInCallback,
    FanInCardinalityError,
    FromParent,
    RouterCallback,
    SimpleCallback,
)
from jobbers.models.task_status import TaskStatus
from jobbers.registry import register_task, reset_registry
from jobbers.utils.mermaid_dag import (
    MermaidParseError,
    _parse_label,
    _parse_param_value,
    _serialize_params,
    dag_spec_to_mermaid,
    parse_mermaid_dag,
)


@pytest.fixture
def register_collector():
    """Register a "collector" task and clean it up afterward."""

    def _register(fn):
        register_task(name="collector", version=0)(fn)
        return fn

    yield _register
    reset_registry()


# ── _parse_param_value ────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("true", True),
        ("True", True),
        ("TRUE", True),
        ("false", False),
        ("null", None),
        ("NULL", None),
        ("42", 42),
        ("-7", -7),
        ("3.14", 3.14),
        ('"hello world"', "hello world"),
        ("'single'", "single"),
        ("plain", "plain"),
        ("hello,world", "hello,world"),
        # base64-encoded JSON values
        ("~WzEsMiwzXQ==", [1, 2, 3]),
        ("~eyJhIjoxfQ==", {"a": 1}),
        ("~bnVsbA==", None),
    ],
)
def test_parse_param_value(raw: str, expected: object) -> None:
    assert _parse_param_value(raw) == expected


# ── _parse_label ──────────────────────────────────────────────────────────────


def test_parse_label_name_only() -> None:
    name, version, params = _parse_label("fetch_data")
    assert name == "fetch_data"
    assert version == 0
    assert params == {}


def test_parse_label_name_version_only() -> None:
    name, version, params = _parse_label("fetch_data@3")
    assert name == "fetch_data"
    assert version == 3
    assert params == {}


def test_parse_label_name_params() -> None:
    name, version, params = _parse_label("fetch_data(url=https://example.com,limit=100)")
    assert name == "fetch_data"
    assert version == 0
    assert params == {"url": "https://example.com", "limit": 100}


def test_parse_label_version_params() -> None:
    name, version, params = _parse_label("fetch_data@5(limit=100)")
    assert name == "fetch_data"
    assert version == 5
    assert params == {"limit": 100}


def test_parse_label_strips_status_suffix() -> None:
    name, version, params = _parse_label("fetch_data(limit=5){COMPLETED|2026-03-30}")
    assert name == "fetch_data"
    assert version == 0
    assert params == {"limit": 5}


def test_parse_label_bool_params() -> None:
    _, _, params = _parse_label("my_task(dry_run=true,verbose=false)")
    assert params == {"dry_run": True, "verbose": False}


@pytest.mark.parametrize("label", ["fetch_data:heavy", "fetch_data@2:heavy", "fetch_data:heavy(limit=1)"])
def test_parse_label_queue_segment_names_its_replacement(label: str) -> None:
    """A queue is an edge label now; the retired :queue segment says where it went."""
    with pytest.raises(MermaidParseError, match=r"-->\|heavy\| B"):
        _parse_label(label)


def test_parse_label_invalid() -> None:
    with pytest.raises(MermaidParseError, match="Invalid node label"):
        _parse_label("123invalid")


# ── _serialize_params ─────────────────────────────────────────────────────────


def test_serialize_params_empty() -> None:
    assert _serialize_params({}) == ""


def test_serialize_params_basic() -> None:
    result = _serialize_params({"limit": 100, "dry_run": True})
    assert "limit=100" in result
    assert "dry_run=true" in result


def test_serialize_params_quoted_string() -> None:
    result = _serialize_params({"msg": "hello, world"})
    assert '"hello, world"' in result


def test_serialize_params_null() -> None:
    assert _serialize_params({"x": None}) == "x=null"


def test_serialize_params_list() -> None:
    result = _serialize_params({"ids": [1, 2, 3]})
    assert result.startswith("ids=~")
    # Round-trip: the blob must decode back to the original list.
    blob = result[len("ids=~") :]
    assert json.loads(base64.b64decode(blob)) == [1, 2, 3]


def test_serialize_params_dict() -> None:
    result = _serialize_params({"cfg": {"retries": 3}})
    assert result.startswith("cfg=~")


def test_serialize_params_mixed() -> None:
    result = _serialize_params({"limit": 10, "ids": [1, 2], "dry_run": True})
    assert "limit=10" in result
    assert "dry_run=true" in result
    assert "ids=~" in result


# ── parse_mermaid_dag — linear chain ─────────────────────────────────────────


def test_parse_linear_chain() -> None:
    text = """
    flowchart TD
        A["fetch_data"]
        B["process_data"]
        C["save_results"]
        A --> B
        B --> C
    """
    roots = parse_mermaid_dag(text)
    assert len(roots) == 1
    root = roots[0]
    assert root._name == "fetch_data"
    assert len(root._successors) == 1
    b_node = root._successors[0][0]
    assert b_node._name == "process_data"
    assert len(b_node._successors) == 1


def test_parse_inline_edge_with_label() -> None:
    """Node labels and edges on the same line are supported."""
    text = 'flowchart TD\n    A["fetch_data"] --> B["process_data"]'
    roots = parse_mermaid_dag(text)
    assert len(roots) == 1
    assert roots[0]._name == "fetch_data"


# ── parse_mermaid_dag — fan-out ───────────────────────────────────────────────


def test_parse_fan_out() -> None:
    text = """
    flowchart TD
        A["split_work"]
        B["process_chunk_a"]
        C["process_chunk_b"]
        A --> B
        A --> C
    """
    roots = parse_mermaid_dag(text)
    assert len(roots) == 1
    root = roots[0]
    assert len(root._successors) == 2
    successor_names = {s[0]._name for s in root._successors}
    assert successor_names == {"process_chunk_a", "process_chunk_b"}


# ── parse_mermaid_dag — diamond (fan-out + fan-in) ───────────────────────────


def test_parse_diamond() -> None:
    text = """
    flowchart TD
        A["split_work"]
        B["process_chunk_a"]
        C["process_chunk_b"]
        D["merge_results"]
        A --> B
        A --> C
        B --> D
        C --> D
    """
    roots = parse_mermaid_dag(text)
    assert len(roots) == 1
    root = roots[0]
    # Root fans out to B and C.
    assert len(root._successors) == 2

    # B and C should both have a FanInCallback pointing to D.
    b_node = next(s[0] for s in root._successors if s[0]._name == "process_chunk_a")
    assert len(b_node._successors) == 1
    fan_in_key = b_node._successors[0][1]
    assert fan_in_key is not None  # FanInCallback has a key
    assert "dag:fan-in:" in fan_in_key

    # The fan-in collector has the expected name.
    collector = b_node._successors[0][0]
    assert collector._name == "merge_results"


def test_parse_diamond_fan_in_predecessors() -> None:
    """Both B and C must appear as predecessors in the fan-in set."""
    text = """
    flowchart TD
        A["root"]
        B["branch_a"]
        C["branch_b"]
        D["collector"]
        A --> B
        A --> C
        B --> D
        C --> D
    """
    roots = parse_mermaid_dag(text)
    root = roots[0]
    fan_in_map = root.fan_in_predecessors()
    assert len(fan_in_map) == 1
    key, preds = next(iter(fan_in_map.items()))
    assert "dag:fan-in:" in key
    assert len(preds) == 2


def test_parse_diamond_raises_for_singular_from_parent_on_collector(register_collector) -> None:
    """
    A mermaid-parsed fan-in validates cardinality just like DAGNode.merge() does directly.

    Regression test: DAGNode.merge() was previously called once per incoming edge here,
    so validate_fan_in_cardinality() only ever saw one predecessor at a time and never
    fired for mermaid-authored diagrams.
    """

    async def collector_fn(rows: Annotated[int, FromParent("rows")], **kwargs): ...

    register_collector(collector_fn)

    text = """
    flowchart TD
        A["root"]
        B["branch_a"]
        C["branch_b"]
        D["collector"]
        A --> B
        A --> C
        B --> D
        C --> D
    """
    with pytest.raises(FanInCardinalityError, match="singular FromParent"):
        parse_mermaid_dag(text)


# ── parse_mermaid_dag — error callbacks ──────────────────────────────────────


def test_parse_error_callback() -> None:
    text = """
    flowchart TD
        A["fetch_data"]
        B["process_data"]
        err["notify_failure(channel=ops)"]
        A --> B
        A -.-> err
    """
    roots = parse_mermaid_dag(text)
    assert len(roots) == 1
    root = roots[0]
    # err node should NOT be a root.
    assert root._name == "fetch_data"
    # The success edge should carry the on_error node.
    assert len(root._successors) == 1
    _successor, _fan_in_key, on_error = root._successors[0]
    assert on_error is not None
    assert on_error._name == "notify_failure"
    assert on_error._parameters == {"channel": "ops"}


def test_parse_multiple_error_callbacks_raises() -> None:
    text = """
    flowchart TD
        A["fetch_data"]
        err1["handler_a"]
        err2["handler_b"]
        A -.-> err1
        A -.-> err2
    """
    with pytest.raises(MermaidParseError, match="multiple"):
        parse_mermaid_dag(text)


# ── parse_mermaid_dag — node with queue and params ───────────────────────────


def test_parse_queue_and_params() -> None:
    text = """
    flowchart TD
        A["fetch_data(limit=50,dry_run=false)"]
        start((start)) -->|heavy_queue| A
    """
    roots = parse_mermaid_dag(text)
    assert len(roots) == 1
    root = roots[0]
    assert root._name == "fetch_data"
    assert root._queue == "heavy_queue"
    assert root._parameters == {"limit": 50, "dry_run": False}


def test_parse_default_queue() -> None:
    text = 'flowchart TD\n    A["my_task"]'
    roots = parse_mermaid_dag(text)
    assert roots[0]._queue == "default"  # type: ignore[attr-defined]


def test_parse_version() -> None:
    text = 'flowchart TD\n    A["my_task@3"]'
    roots = parse_mermaid_dag(text)
    assert roots[0]._version == 3  # type: ignore[attr-defined]


def test_parse_version_defaults_to_zero() -> None:
    text = 'flowchart TD\n    A["my_task"]'
    roots = parse_mermaid_dag(text)
    assert roots[0]._version == 0  # type: ignore[attr-defined]


def test_parse_version_with_params_and_root_queue() -> None:
    text = 'flowchart TD\n    A["my_task@2(limit=10)"]\n    start((start)) -->|heavy| A'
    roots = parse_mermaid_dag(text)
    root = roots[0]
    assert root._version == 2  # type: ignore[attr-defined]
    assert root._queue == "heavy"  # type: ignore[attr-defined]
    assert root._parameters == {"limit": 10}  # type: ignore[attr-defined]


# ── parse_mermaid_dag — status suffix stripped ───────────────────────────────


def test_parse_strips_status_suffix() -> None:
    """Output diagrams with {STATUS} sections should round-trip cleanly."""
    text = """
    flowchart TD
        01JXXX["fetch_data{COMPLETED|2026-03-30}"]:::completed
        start((start)) -->|heavy| 01JXXX
        01JYYY["process_data{STARTED}"]:::running
        01JXXX --> 01JYYY
    """
    roots = parse_mermaid_dag(text)
    assert len(roots) == 1
    assert roots[0]._name == "fetch_data"  # type: ignore[attr-defined]
    assert roots[0]._queue == "heavy"  # type: ignore[attr-defined]


# ── parse_mermaid_dag — error handling ───────────────────────────────────────


def test_parse_empty_text_raises() -> None:
    with pytest.raises(MermaidParseError, match="No nodes"):
        parse_mermaid_dag("flowchart TD\n")


def test_parse_invalid_label_raises() -> None:
    with pytest.raises(MermaidParseError, match="Invalid node label"):
        parse_mermaid_dag('flowchart TD\n    A["123badname"]')


# ── queues as edge labels ─────────────────────────────────────────────────────


@pytest.mark.parametrize("queue", ["heavy_jobs", "Q1", "_internal", "shard_1"])
def test_parse_accepts_valid_queue_names(queue: str) -> None:
    roots = parse_mermaid_dag(f'flowchart TD\n    A["t"] -->|{queue}| B["other"]')
    (callback,) = roots[0].to_spec().dag_callbacks
    assert isinstance(callback, SimpleCallback)
    assert callback.task.queue == queue


@pytest.mark.parametrize("queue", ["priority-shard-a", "1shard", "my.queue"])
def test_parse_rejects_queue_names_a_queue_could_never_have(queue: str) -> None:
    """
    Reject a queue name no queue could actually have.

    The label follows QUEUE_NAME_PATTERN, which the queue itself enforces. Hyphens are
    the live case: they were legal in the old lane label, so a diagram carrying one must
    fail loudly rather than parse into a queue that can never be created.
    """
    with pytest.raises(MermaidParseError, match="not a valid queue name"):
        parse_mermaid_dag(f'flowchart TD\n    A["t"] -->|{queue}| B["other"]')


def test_unlabelled_edge_means_the_default_queue() -> None:
    """An edge label sets only its own target: the next node, unlabelled, is back on default."""
    spec = parse_mermaid_dag('flowchart TD\n    A["a"] -->|heavy| B["b"] --> C["c"]')[0].to_spec()
    (to_b,) = spec.dag_callbacks
    assert isinstance(to_b, SimpleCallback)
    (to_c,) = to_b.task.dag_callbacks
    assert isinstance(to_c, SimpleCallback)
    assert (spec.queue, to_b.task.queue, to_c.task.queue) == ("default", "heavy", "default")


def test_fan_out_label_sets_every_arms_queue() -> None:
    spec = parse_mermaid_dag('flowchart TD\n    A["a"] ==>|heavy| B["b"]\n    B --o|light| C["c"]')[
        0
    ].to_spec()
    (cb,) = spec.dag_callbacks
    assert isinstance(cb, DynamicFanOutCallback)
    assert cb.arm_root is not None
    assert (cb.arm_root.queue, cb.collector.queue) == ("heavy", "light")


def test_error_edge_label_sets_the_handlers_queue() -> None:
    spec = parse_mermaid_dag('flowchart TD\n    A["a"] --> B["b"]\n    A -.->|ops| E["on_fail"]')[0].to_spec()
    (cb,) = spec.dag_callbacks
    assert cb.error_callback is not None
    assert cb.error_callback.queue == "ops"


def test_label_into_a_router_is_rejected() -> None:
    text = 'flowchart TD\n    A["a"] -->|heavy| R{"route"}\n    R --> B["b"]'
    with pytest.raises(MermaidParseError, match="does not run on a queue"):
        parse_mermaid_dag(text)


def test_join_edges_must_agree_on_the_queue() -> None:
    text = """
    flowchart TD
        A["a"] --> B["b"]
        A --> C["c"]
        B -->|heavy| J["join"]
        C -->|light| J
    """
    with pytest.raises(MermaidParseError, match="different queues"):
        parse_mermaid_dag(text)


def test_join_takes_the_labelled_edges_queue() -> None:
    """Unlabelled edges into a join defer to labelled ones, as long as those agree."""
    text = """
    flowchart TD
        A["a"] --> B["b"]
        A --> C["c"]
        B -->|heavy| J["join"]
        C --> J
    """
    spec = parse_mermaid_dag(text)[0].to_spec()
    to_b = spec.dag_callbacks[0]
    assert isinstance(to_b, SimpleCallback)
    (to_j,) = to_b.task.dag_callbacks
    assert isinstance(to_j, FanInCallback)
    assert to_j.task.queue == "heavy"


def test_start_marker_sets_a_roots_queue() -> None:
    roots = parse_mermaid_dag('flowchart TD\n    begin((start)) -->|heavy| A["a"]\n    A --> B["b"]')
    assert len(roots) == 1
    assert roots[0]._queue == "heavy"  # type: ignore[attr-defined]


@pytest.mark.parametrize(
    ("diagram", "match"),
    [
        ('start((start)) --> A["a"]', "has no label"),
        ('start((start)) -->|heavy| A["a"]\n    B["b"] --> A', "also has incoming edges"),
        ('start((start)) -.->|heavy| A["a"]', "only labels roots"),
        ('start((start)) -->|heavy| A["a"]\n    A --> start', "points at start marker"),
        ('start((start)) -->|heavy| R{"route"}\n    R --> A["a"]', "cannot be a root"),
    ],
    ids=["unlabelled", "not-a-root", "error-edge", "edge-into-marker", "router-root"],
)
def test_start_marker_rejected_shapes(diagram: str, match: str) -> None:
    with pytest.raises(MermaidParseError, match=match):
        parse_mermaid_dag(f"flowchart TD\n    {diagram}")


def test_round_trip_preserves_queues_on_edges_and_roots() -> None:
    text = 'flowchart TD\n    start((start)) -->|heavy_jobs| A["fetch_data"]\n    A -->|bulk_a| B["process"]'
    emitted = dag_spec_to_mermaid(parse_mermaid_dag(text)[0].to_spec())
    assert "start -->|heavy_jobs| " in emitted
    assert "-->|bulk_a| " in emitted
    assert ":heavy_jobs" not in emitted
    reparsed = parse_mermaid_dag(emitted)[0]
    assert reparsed._queue == "heavy_jobs"  # type: ignore[attr-defined]
    (cb,) = reparsed.to_spec().dag_callbacks
    assert isinstance(cb, SimpleCallback)
    assert cb.task.queue == "bulk_a"


# ── dag_spec_to_mermaid ───────────────────────────────────────────────────────


def _simple_spec(name: str, queue: str = "default") -> DAGTaskSpec:
    return DAGTaskSpec(id=ULID(), name=name, queue=queue)


def test_generator_single_node() -> None:
    spec = _simple_spec("fetch_data")
    diagram = dag_spec_to_mermaid(spec)
    assert "flowchart TD" in diagram
    assert "fetch_data" in diagram
    assert str(spec.id) in diagram
    assert "classDef" in diagram


def test_generator_queue_omitted_when_default() -> None:
    spec = _simple_spec("fetch_data", queue="default")
    diagram = dag_spec_to_mermaid(spec)
    assert "|default|" not in diagram
    assert "start" not in diagram


def test_generator_root_queue_drawn_from_a_start_marker() -> None:
    spec = _simple_spec("fetch_data", queue="heavy")
    diagram = dag_spec_to_mermaid(spec)
    assert "start((start))" in diagram
    assert f"start -->|heavy| {spec.id}" in diagram
    assert ":heavy" not in diagram


def test_generator_version_omitted_when_zero() -> None:
    spec = DAGTaskSpec(id=ULID(), name="my_task", version=0)
    diagram = dag_spec_to_mermaid(spec)
    assert "@" not in diagram


def test_generator_version_included_when_nonzero() -> None:
    spec = DAGTaskSpec(id=ULID(), name="my_task", version=3)
    diagram = dag_spec_to_mermaid(spec)
    assert "@3" in diagram


def test_generator_linear_chain() -> None:
    a = _simple_spec("step_a")
    b = _simple_spec("step_b")
    a_with_cb = DAGTaskSpec(
        id=a.id,
        name=a.name,
        queue=a.queue,
        dag_callbacks=[SimpleCallback(task=b)],
    )
    diagram = dag_spec_to_mermaid(a_with_cb)
    assert f"{a.id} --> {b.id}" in diagram
    assert "step_a" in diagram
    assert "step_b" in diagram


def test_generator_error_callback_edge() -> None:
    err = _simple_spec("notify_failure")
    a = DAGTaskSpec(
        id=ULID(),
        name="fetch_data",
        dag_callbacks=[SimpleCallback(task=_simple_spec("process"), error_callback=err)],
    )
    diagram = dag_spec_to_mermaid(a)
    assert f"{a.id} -.-> {err.id}" in diagram


def test_generator_status_overlay() -> None:
    spec = _simple_spec("my_task")
    statuses = {str(spec.id): TaskStatus.COMPLETED}
    diagram = dag_spec_to_mermaid(spec, task_statuses=statuses)
    assert "{completed}" in diagram
    assert ":::completed" in diagram


def test_generator_status_class_defs_always_present() -> None:
    """ClassDef block is always emitted even without status data."""
    spec = _simple_spec("my_task")
    diagram = dag_spec_to_mermaid(spec)
    assert "classDef completed" in diagram
    assert "classDef failed" in diagram


def test_generator_no_duplicate_nodes() -> None:
    """Fan-in collector must appear only once as a node definition."""
    collector = _simple_spec("merge")
    branch_a = _simple_spec("branch_a")
    branch_b = _simple_spec("branch_b")
    fan_in_key = f"dag:fan-in:{collector.id}"
    root = DAGTaskSpec(
        id=ULID(),
        name="split",
        dag_callbacks=[
            FanInCallback(task=branch_a, fan_in_key=fan_in_key),
            FanInCallback(task=branch_b, fan_in_key=fan_in_key),
        ],
    )
    # branch_a and branch_b both point to collector
    branch_a_with_cb = DAGTaskSpec(
        id=branch_a.id,
        name=branch_a.name,
        dag_callbacks=[FanInCallback(task=collector, fan_in_key=fan_in_key)],
    )
    branch_b_with_cb = DAGTaskSpec(
        id=branch_b.id,
        name=branch_b.name,
        dag_callbacks=[FanInCallback(task=collector, fan_in_key=fan_in_key)],
    )
    root_with_branches = DAGTaskSpec(
        id=root.id,
        name=root.name,
        dag_callbacks=[
            SimpleCallback(task=branch_a_with_cb),
            SimpleCallback(task=branch_b_with_cb),
        ],
    )
    diagram = dag_spec_to_mermaid(root_with_branches)
    # collector node id should appear exactly once as a node definition line
    collector_id = str(collector.id)
    node_def_count = diagram.count(f'{collector_id}["')
    assert node_def_count == 1


# ── Round-trip ────────────────────────────────────────────────────────────────


def test_round_trip_linear() -> None:
    """Parse → generate → parse should produce equivalent structure."""
    original = """
    flowchart TD
        A["fetch_data(limit=10)"]
        start((start)) -->|heavy| A
        B["process_data"]
        C["save_results"]
        A --> B
        B --> C
    """
    roots = parse_mermaid_dag(original)
    spec = roots[0].to_spec()  # type: ignore[attr-defined]
    diagram = dag_spec_to_mermaid(spec)
    roots2 = parse_mermaid_dag(diagram)

    assert len(roots2) == 1
    root2 = roots2[0]
    assert root2._name == "fetch_data"  # type: ignore[attr-defined]
    assert root2._queue == "heavy"  # type: ignore[attr-defined]
    assert root2._parameters == {"limit": 10}  # type: ignore[attr-defined]
    # Three nodes: A → B → C
    assert len(root2._successors) == 1  # type: ignore[attr-defined]
    assert root2._successors[0][0]._name == "process_data"  # type: ignore[attr-defined]


def test_round_trip_complex_params() -> None:
    """Complex param values survive a generate → parse cycle."""
    spec = DAGTaskSpec(
        id=ULID(),
        name="my_task",
        parameters={"limit": 10, "ids": [1, 2, 3], "cfg": {"retries": 3}, "flag": None},
    )
    diagram = dag_spec_to_mermaid(spec)
    roots = parse_mermaid_dag(diagram)
    assert roots[0]._parameters == {"limit": 10, "ids": [1, 2, 3], "cfg": {"retries": 3}, "flag": None}  # type: ignore[attr-defined]


def test_round_trip_diamond() -> None:
    """Diamond DAG survives a generate → parse cycle with correct fan-in."""
    original = """
    flowchart TD
        A["root"]
        B["branch_a"]
        C["branch_b"]
        D["collector"]
        A --> B
        A --> C
        B --> D
        C --> D
    """
    roots = parse_mermaid_dag(original)
    spec = roots[0].to_spec()  # type: ignore[attr-defined]
    diagram = dag_spec_to_mermaid(spec)
    roots2 = parse_mermaid_dag(diagram)

    fan_in_map = roots2[0].fan_in_predecessors()
    assert len(fan_in_map) == 1
    preds = next(iter(fan_in_map.values()))
    assert len(preds) == 2


# ── parse_mermaid_dag — dynamic fan-out (==> / --o) ────────────────────────


def test_parse_fanout_single_step_arm() -> None:
    """A ==> B; B --o C wires a DynamicFanOutCallback onto A."""
    text = """
    flowchart TD
        A["fetch_records"]
        B["process_record"]
        C["aggregate_results"]
        A ==> B
        B --o C
    """
    roots = parse_mermaid_dag(text)
    assert len(roots) == 1
    spec = roots[0].to_spec()
    assert spec.name == "fetch_records"
    assert len(spec.dag_callbacks) == 1
    cb = spec.dag_callbacks[0]
    assert isinstance(cb, DynamicFanOutCallback)
    assert cb.arm_root.name == "process_record"
    assert cb.collector.name == "aggregate_results"
    assert cb.items_key == "items"


@pytest.mark.parametrize("edge", ["A -->> B", 'A --"batches">> B'])
def test_parse_retired_fanout_syntax_names_the_replacement(edge: str) -> None:
    """'-->>' and '--"key">>' are not mermaid; rather than lex as '-->' plus a stray '>', they fail loudly."""
    text = f"""
    flowchart TD
        A["split_work"]
        B["process_batch"]
        C["merge_batches"]
        {edge}
        B --o C
    """
    with pytest.raises(MermaidParseError, match="written '==>'"):
        parse_mermaid_dag(text)


def test_parse_fanout_multi_step_arm() -> None:
    """A ==> B; B --> E; E --o C: arm chain B → E, terminal is E."""
    text = """
    flowchart TD
        A["fetch_records"]
        B["start_processing"]
        E["finish_processing"]
        C["aggregate_results"]
        A ==> B
        B --> E
        E --o C
    """
    roots = parse_mermaid_dag(text)
    spec = roots[0].to_spec()
    cb = spec.dag_callbacks[0]
    assert isinstance(cb, DynamicFanOutCallback)
    assert cb.arm_root.name == "start_processing"
    assert cb.collector.name == "aggregate_results"
    # arm_root spec should have a SimpleCallback to finish_processing
    assert len(cb.arm_root.dag_callbacks) == 1
    arm_cb = cb.arm_root.dag_callbacks[0]
    assert isinstance(arm_cb, SimpleCallback)
    assert arm_cb.task.name == "finish_processing"


def test_parse_fanout_arm_with_internal_fan_in() -> None:
    """
    A==>B; B-->C; B-->D; C-->E; D-->E; E-->G; G--oF: the arm itself contains a diamond.

    Regression coverage for the arm-internal fan-in wiring (validate_fan_in_cardinality
    + DAGNode.merge, mermaid_dag.py's arm_fan_in_collectors branch) and the
    _find_arm_collector BFS's revisit guard, neither of which fires for a purely
    linear multi-step arm (see test_parse_fanout_multi_step_arm above).
    """
    text = """
    flowchart TD
        A["dispatch"]
        B["arm_root"]
        C["branch_1"]
        D["branch_2"]
        E["arm_merge"]
        G["arm_terminal"]
        F["collector"]
        A ==> B
        B --> C
        B --> D
        C --> E
        D --> E
        E --> G
        G --o F
    """
    roots = parse_mermaid_dag(text)
    spec = roots[0].to_spec()
    cb = spec.dag_callbacks[0]
    assert isinstance(cb, DynamicFanOutCallback)
    assert cb.arm_root.name == "arm_root"
    assert cb.collector.name == "collector"

    # arm_root -> SimpleCallback(branch_1), SimpleCallback(branch_2)
    branch_cbs = {c.task.name: c for c in cb.arm_root.dag_callbacks if isinstance(c, SimpleCallback)}
    assert set(branch_cbs) == {"branch_1", "branch_2"}

    # Both branches converge on arm_merge via a FanInCallback sharing the same key.
    b1_fan_in = next(c for c in branch_cbs["branch_1"].task.dag_callbacks if isinstance(c, FanInCallback))
    b2_fan_in = next(c for c in branch_cbs["branch_2"].task.dag_callbacks if isinstance(c, FanInCallback))
    assert b1_fan_in.fan_in_key == b2_fan_in.fan_in_key
    assert b1_fan_in.task.id == b2_fan_in.task.id
    assert b1_fan_in.task.name == "arm_merge"

    # arm_merge -> arm_terminal (plain chain to the fan-out boundary).
    merge_spec = b1_fan_in.task
    assert len(merge_spec.dag_callbacks) == 1
    assert isinstance(merge_spec.dag_callbacks[0], SimpleCallback)
    assert merge_spec.dag_callbacks[0].task.name == "arm_terminal"


def test_parse_fanout_dispatcher_not_root_when_preceded() -> None:
    """X --> A; A ==> B; B --o C: X is root, A is not."""
    text = """
    flowchart TD
        X["kickoff"]
        A["fetch_records"]
        B["process_record"]
        C["aggregate_results"]
        X --> A
        A ==> B
        B --o C
    """
    roots = parse_mermaid_dag(text)
    root_names = {r._name for r in roots}  # type: ignore[attr-defined]
    assert root_names == {"kickoff"}
    kickoff_spec = roots[0].to_spec()
    assert len(kickoff_spec.dag_callbacks) == 1
    assert isinstance(kickoff_spec.dag_callbacks[0], SimpleCallback)
    fetch_spec = kickoff_spec.dag_callbacks[0].task
    assert fetch_spec.name == "fetch_records"
    assert len(fetch_spec.dag_callbacks) == 1
    assert isinstance(fetch_spec.dag_callbacks[0], DynamicFanOutCallback)


def test_parse_multiple_fanout_dispatchers_rejected() -> None:
    """Two ==> edges from the same source node raise MermaidParseError."""
    text = """
    flowchart TD
        A["dispatch"]
        B["arm_type_1"]
        C["arm_type_2"]
        D["collector"]
        A ==> B
        A ==> C
        B --o D
        C --o D
    """
    with pytest.raises(MermaidParseError, match="multiple '==>'"):
        parse_mermaid_dag(text)


def test_parse_fanout_missing_fanin_raises() -> None:
    """A ==> B with no --o edge raises MermaidParseError."""
    text = """
    flowchart TD
        A["dispatch"]
        B["process"]
        A ==> B
    """
    with pytest.raises(MermaidParseError, match="no '--o'"):
        parse_mermaid_dag(text)


def test_parse_nested_fanout_correct_collectors() -> None:
    """A ==> B; B ==> R; R --o D; D --o C: A gets collector=C, B gets collector=D."""
    text = """
    flowchart TD
        A["split_batches"]
        B["process_batch"]
        R["process_record"]
        D["aggregate_batch"]
        C["aggregate_all"]
        A ==> B
        B ==> R
        R --o D
        D --o C
    """
    roots = parse_mermaid_dag(text)
    assert len(roots) == 1
    spec = roots[0].to_spec()
    assert spec.name == "split_batches"

    # Outer dispatcher A: arm_root=B, collector=C (the outermost collector)
    assert len(spec.dag_callbacks) == 1
    outer_cb = spec.dag_callbacks[0]
    assert isinstance(outer_cb, DynamicFanOutCallback)
    assert outer_cb.arm_root.name == "process_batch"
    assert outer_cb.collector.name == "aggregate_all", (
        f"expected outer collector 'aggregate_all', got '{outer_cb.collector.name}'"
    )

    # Inner dispatcher B: arm_root=R, collector=D (the inner collector)
    inner_cb = outer_cb.arm_root.dag_callbacks[0]
    assert isinstance(inner_cb, DynamicFanOutCallback)
    assert inner_cb.arm_root.name == "process_record"
    assert inner_cb.collector.name == "aggregate_batch", (
        f"expected inner collector 'aggregate_batch', got '{inner_cb.collector.name}'"
    )


# ── Fan-out arms as scopes ───────────────────────────────────────────────────
# An arm (everything between a '==>' and its '--o') is a scope of its own. Each case
# below parsed without error before arms were scoped, and silently lost an edge or
# produced a DAG that could not complete.


@pytest.mark.parametrize(
    ("diagram", "match"),
    [
        pytest.param(
            'flowchart TD\n A["a"] ==> X["x"]\n X --> Y["y"]\n Y --o C["c"]\n Z["z"] --> Y\n',
            "crosses a fan-out arm boundary",
            id="edge-into-an-arm-from-outside",
        ),
        pytest.param(
            'flowchart TD\n A["a"] ==> X["x"]\n X --> Y["y"]\n Y --o C["c"]\n C --> D["d"]\n D -.-> X\n',
            "crosses a fan-out arm boundary",
            id="error-edge-into-an-arm",
        ),
        pytest.param(
            'flowchart TD\n A["a"] ==> X["x"]\n X --> M["m"]\n M --o C["c"]\n X --> C\n',
            "only through '--o'",
            id="arm-node-reaches-collector-by-chain-edge",
        ),
        pytest.param(
            'flowchart TD\n A["a"] ==> X["x"]\n B["b"] ==> X\n X --o C["c"]\n',
            "in the arms of both",
            id="two-fanouts-share-an-arm",
        ),
        pytest.param(
            'flowchart TD\n A["a"] --> B["b"]\n B --o C["c"]\n',
            "not inside a fan-out arm",
            id="fan-in-edge-outside-an-arm",
        ),
        pytest.param(
            'flowchart TD\n A["a"] ==> X["x"]\n X --o C1["c1"]\n X --> Y["y"]\n Y --o C2["c2"]\n',
            "different collectors",
            id="arm-with-two-collectors",
        ),
        pytest.param(
            'flowchart TD\n A["a"] --> B["b"]\n B --> C["c"]\n C --> B\n',
            "Cycle through node",
            id="cycle",
        ),
    ],
)
def test_arm_scope_violations_are_rejected(diagram: str, match: str) -> None:
    with pytest.raises(MermaidParseError, match=match):
        parse_mermaid_dag(diagram)


@pytest.mark.parametrize(
    "diagram",
    [
        pytest.param(
            'flowchart TD\n A["a"] ==> B["b"]\n B ==> Y["y"]\n Y --o IC["ic"]\n IC --o OC["oc"]\n B --> Q["q"]\n',
            id="nested-dispatcher-with-a-successor",
        ),
        pytest.param(
            'flowchart TD\n A["a"] ==> B["b"]\n B ==> Y["y"]\n Y --o IC["ic"]\n IC --> Z["z"]\n Z --o OC["oc"]\n',
            id="chain-after-a-nested-collector",
        ),
    ],
)
def test_work_beside_or_after_a_nested_fanout_stays_in_the_arm(diagram: str) -> None:
    """
    A nested fan-out need not be its arm's tail.

    These were parse errors while a nested dispatcher handed its arm's obligation to its
    collector: anything beside or after them ran untracked. The nested collector is now
    pending in the enclosing arm instance, so the arm closes only when all of it is done.
    """
    (root,) = parse_mermaid_dag(diagram)
    outer = root.to_spec().dag_callbacks[0]
    assert isinstance(outer, DynamicFanOutCallback)
    assert outer.collector.name == "oc"


@pytest.mark.parametrize(
    "diagram",
    [
        pytest.param('flowchart TD\n A["a"] -.-> E["e"]\n', id="top-level-leaf"),
        pytest.param('flowchart TD\n A["a"] ==> X["x"]\n X --o C["c"]\n X -.-> E["e"]\n', id="arm-terminal"),
        pytest.param('flowchart TD\n A["a"] ==> X["x"]\n X --o C["c"]\n C -.-> E["e"]\n', id="collector"),
    ],
)
def test_an_error_edge_on_a_leaf_is_carried_by_its_own_callback(diagram: str) -> None:
    """
    A leaf has no success callback for its '-.->' to ride on, so it gets an ErrorCallback.

    Round-trips through the generator too: the leaf is still drawn as the arm's last step
    (`--o` to the collector), with its error edge beside it.
    """

    def _error_handlers(spec: DAGTaskSpec) -> list[str]:
        found: list[str] = []

        def walk(s: DAGTaskSpec) -> None:
            for cb in s.dag_callbacks:
                if isinstance(cb, ErrorCallback):
                    found.append(cb.error_callback.name)
                if isinstance(cb, DynamicFanOutCallback):
                    walk(cb.arm_root)
                    walk(cb.collector)

        walk(spec)
        return found

    spec = parse_mermaid_dag(diagram)[0].to_spec()
    assert _error_handlers(spec) == ["e"]
    again = parse_mermaid_dag(dag_spec_to_mermaid(spec))[0].to_spec()
    assert _error_handlers(again) == ["e"]


def test_a_leaf_error_callback_fires_on_failure_and_not_on_success() -> None:
    (root,) = parse_mermaid_dag('flowchart TD\n A["a"] -.-> E["e"]\n')
    task = root.to_task()
    assert [t.name for t in task.generate_error_callbacks()] == ["e"]
    assert all(not isinstance(cb, SimpleCallback) for cb in task.dag_callbacks)


def test_an_error_edge_mid_arm_is_kept() -> None:
    spec = parse_mermaid_dag(
        'flowchart TD\n A["a"] ==> X["x"]\n X --> Y["y"]\n Y --o C["c"]\n X -.-> E["e"]\n'
    )[0].to_spec()
    fanout = spec.dag_callbacks[0]
    assert isinstance(fanout, DynamicFanOutCallback)
    (chain,) = fanout.arm_root.dag_callbacks
    assert chain.error_callback is not None
    assert chain.error_callback.name == "e"


def test_a_nested_fanout_mid_arm_is_accepted() -> None:
    """X --> B; B ==> ...: B is X's chain terminal, and its collector closes the arm."""
    spec = parse_mermaid_dag("""
    flowchart TD
        A["split"] ==> X["prepare"]
        X --> B["fan_again"]
        B ==> Y["leaf"]
        Y --o IC["inner_collect"]
        IC --o OC["outer_collect"]
    """)[0].to_spec()
    outer = spec.dag_callbacks[0]
    assert isinstance(outer, DynamicFanOutCallback)
    assert outer.arm_root.name == "prepare"
    assert outer.collector.name == "outer_collect"
    (to_b,) = outer.arm_root.dag_callbacks
    assert isinstance(to_b, SimpleCallback)
    inner = to_b.task.dag_callbacks[0]
    assert isinstance(inner, DynamicFanOutCallback)
    assert inner.collector.name == "inner_collect"


def test_converging_per_item_branches_inside_an_arm_are_not_a_fan_in() -> None:
    """Only one candidate runs per item, so 'M' has one parent per arm instance."""
    spec = parse_mermaid_dag("""
    flowchart TD
        A["fetch"] ==> R{"route_by_region"}
        R -->|us| US["process"]
        R -->|eu| EU["process"]
        US --> M["merge_record"]
        EU --> M
        M --o C["aggregate"]
    """)[0].to_spec()
    fanout = spec.dag_callbacks[0]
    assert isinstance(fanout, DynamicFanOutCallback)
    for candidate in fanout.arm_router.candidates:
        (cb,) = candidate.dag_callbacks
        assert isinstance(cb, SimpleCallback)
        assert cb.task.name == "merge_record"


def test_a_router_branch_through_a_fanout_converges_as_an_alternative() -> None:
    """The fan-out's collector is in branch B, so C and S are alternatives into D."""
    spec = parse_mermaid_dag("""
    flowchart TD
        A["classify"] --> R{"route_by_size"}
        R --> B["split"]
        R --> S["small"]
        B ==> X["part"]
        X --o C["collect"]
        C --> D["report"]
        S --> D
    """)[0].to_spec()
    (router_cb,) = spec.dag_callbacks
    assert isinstance(router_cb, RouterCallback)
    small = next(c for c in router_cb.router.candidates if c.name == "small")
    assert [type(c) for c in small.dag_callbacks] == [SimpleCallback]


# ── Generator — dynamic fan-out (==> / --o) ────────────────────────────────


def test_generator_fanout_emits_fanout_and_fanin_edges() -> None:
    """dag_spec_to_mermaid emits ==> from dispatcher to arm root and --o from arm terminal to collector."""
    text = """
    flowchart TD
        A["fetch_records"]
        B["process_record"]
        C["aggregate_results"]
        A ==> B
        B --o C
    """
    roots = parse_mermaid_dag(text)
    spec = roots[0].to_spec()
    diagram = dag_spec_to_mermaid(spec)
    assert "==>" in diagram
    assert "--o" in diagram
    # Should not emit --> between dispatcher and arm root
    lines = [ln.strip() for ln in diagram.splitlines()]
    # The arm root and collector ids
    cb = spec.dag_callbacks[0]
    assert isinstance(cb, DynamicFanOutCallback)
    arm_id = str(cb.arm_root.id)
    col_id = str(cb.collector.id)
    assert any("==>" in ln and arm_id in ln for ln in lines)
    assert any("--o" in ln and col_id in ln for ln in lines)


def test_generator_fanout_expanded_multi_step_arm() -> None:
    """The generator walks the arm chain: internal --> edges and --o from the terminal leaf."""
    text = """
    flowchart TD
        A["fetch_records"]
        B["start_processing"]
        E["finish_processing"]
        C["aggregate_results"]
        A ==> B
        B --> E
        E --o C
    """
    roots = parse_mermaid_dag(text)
    spec = roots[0].to_spec()
    cb = spec.dag_callbacks[0]
    assert isinstance(cb, DynamicFanOutCallback)
    arm_root_id = str(cb.arm_root.id)
    # arm_root has one SimpleCallback to finish_processing
    arm_step_id = str(cb.arm_root.dag_callbacks[0].task.id)  # type: ignore[union-attr]
    col_id = str(cb.collector.id)

    diagram = dag_spec_to_mermaid(spec)
    lines = [ln.strip() for ln in diagram.splitlines()]

    # arm_root --> step is emitted
    assert any(f"{arm_root_id} -->" in ln and arm_step_id in ln for ln in lines), (
        "arm internal --> edge missing in expanded mode"
    )
    # terminal (step) --o collector
    assert any(f"{arm_step_id} --o" in ln and col_id in ln for ln in lines), (
        "terminal --o collector missing in expanded mode"
    )
    # arm_root should NOT have --o directly to collector
    assert not any(f"{arm_root_id} --o" in ln for ln in lines), (
        "arm_root should not connect directly to collector in expanded mode"
    )
    # finish_processing node definition must be present
    assert "finish_processing" in diagram


def test_generator_fanout_single_step_arm() -> None:
    """A single-step arm's root is its own leaf: dispatcher ==> root, root --o collector."""
    text = """
    flowchart TD
        A["fetch_records"]
        B["process_record"]
        C["aggregate_results"]
        A ==> B
        B --o C
    """
    roots = parse_mermaid_dag(text)
    spec = roots[0].to_spec()
    cb = spec.dag_callbacks[0]
    assert isinstance(cb, DynamicFanOutCallback)
    arm_id = str(cb.arm_root.id)
    col_id = str(cb.collector.id)

    diagram = dag_spec_to_mermaid(spec)
    lines = [ln.strip() for ln in diagram.splitlines()]
    assert any("==>" in ln and arm_id in ln for ln in lines)
    assert any(f"{arm_id} --o" in ln and col_id in ln for ln in lines)


def test_generator_fanout_expanded_round_trip() -> None:
    """Expanded diagram of a multi-step arm round-trips through the parser correctly."""
    text = """
    flowchart TD
        A["fetch_records"]
        B["start_processing"]
        E["finish_processing"]
        C["aggregate_results"]
        A ==> B
        B --> E
        E --o C
    """
    roots = parse_mermaid_dag(text)
    spec = roots[0].to_spec()
    expanded_diagram = dag_spec_to_mermaid(spec)

    # Re-parse the expanded diagram — must produce a valid DAG with the same structure.
    roots2 = parse_mermaid_dag(expanded_diagram)
    assert len(roots2) == 1
    spec2 = roots2[0].to_spec()
    assert spec2.name == "fetch_records"
    assert len(spec2.dag_callbacks) == 1
    cb2 = spec2.dag_callbacks[0]
    assert isinstance(cb2, DynamicFanOutCallback)
    assert cb2.arm_root.name == "start_processing"
    assert cb2.collector.name == "aggregate_results"
    # Arm chain: start_processing has a SimpleCallback to finish_processing
    assert len(cb2.arm_root.dag_callbacks) == 1
    arm_cb2 = cb2.arm_root.dag_callbacks[0]
    assert isinstance(arm_cb2, SimpleCallback)
    assert arm_cb2.task.name == "finish_processing"


def test_generator_fanout_expanded_nested_no_spurious_edge() -> None:
    """
    Expanded mode does not draw a spurious edge from a nested dispatcher to the outer collector.

    Regression test: _walk_arm's leaf-detection only counted SimpleCallback/FanInCallback
    successors, so a node whose only callback was a nested DynamicFanOutCallback (i.e. it is
    itself a dispatcher) was misclassified as a terminal leaf of the *outer* arm -- drawing a
    bogus `dispatcher --o outer_collector` edge while leaving the real inner collector
    disconnected. The inner collector must instead continue the outer arm's chain, so the true
    terminal (the inner collector itself, here) is what connects to the outer collector.
    """
    text = """
    flowchart TD
        A["split_batches"]
        B["process_batch"]
        R["process_record"]
        D["aggregate_batch"]
        C["aggregate_all"]
        A ==> B
        B ==> R
        R --o D
        D --o C
    """
    roots = parse_mermaid_dag(text)
    spec = roots[0].to_spec()
    outer_cb = spec.dag_callbacks[0]
    assert isinstance(outer_cb, DynamicFanOutCallback)
    b_id = str(outer_cb.arm_root.id)
    c_id = str(outer_cb.collector.id)
    inner_cb = outer_cb.arm_root.dag_callbacks[0]
    assert isinstance(inner_cb, DynamicFanOutCallback)
    d_id = str(inner_cb.collector.id)

    diagram = dag_spec_to_mermaid(spec)
    lines = [ln.strip() for ln in diagram.splitlines()]

    # The spurious edge: the dispatcher (B) must NOT connect directly to the outer collector.
    assert not any(f"{b_id} --o" in ln and c_id in ln for ln in lines), (
        "process_batch should not connect directly to aggregate_all in expanded mode"
    )
    # The real terminal: the inner collector (D) connects onward to the outer collector (C).
    assert any(f"{d_id} --o" in ln and c_id in ln for ln in lines), (
        "aggregate_batch --o aggregate_all missing in expanded mode"
    )

    # Round-trip: re-parsing the expanded diagram must reconstruct the same nested structure.
    roots2 = parse_mermaid_dag(diagram)
    spec2 = roots2[0].to_spec()
    outer_cb2 = spec2.dag_callbacks[0]
    assert isinstance(outer_cb2, DynamicFanOutCallback)
    assert outer_cb2.collector.name == "aggregate_all"
    inner_cb2 = outer_cb2.arm_root.dag_callbacks[0]
    assert isinstance(inner_cb2, DynamicFanOutCallback)
    assert inner_cb2.collector.name == "aggregate_batch"


# The line shapes frontend/src/utils/dagViews.js (parsePlanDiagram) relies on. They are
# deliberately written out here rather than imported: a generator change that breaks one
# must fail this test, so it gets mirrored in the JS parser.
_CONTRACT_TASK_LINE = re.compile(r'^    (\w+)\["(.*)"\](?::::(\w+))?$')
_CONTRACT_ROUTER_LINE = re.compile(r'^    (\w+)\{"(.*)"\}:::(\w+)$')
_CONTRACT_EDGE_LINE = re.compile(r"^    (\w+) (==>|-->|--o|-\.->)(?:\|(\w+)\|)? (\w+)$")
_CONTRACT_START_LINE = re.compile(r"^    (\w+)\(\((\w*)\)\)$")


@pytest.mark.parametrize("with_statuses", [False, True])
def test_generator_line_format_contract(with_statuses: bool) -> None:
    """Every line the generator emits is one of the shapes the frontend parser reads."""
    text = """
    flowchart TD
        A["fetch@2(limit=5, tag='a b')"]
        start((start)) -->|heavy| A
        R{"pick_branch(threshold=3)"}
        B["small"]
        C["large"]
        D["fallback"]
        E["on_fetch_failed"]
        X["process_item"]
        Y["collect"]
        A --> R
        R --> B
        R -->|heavy| C
        R -.-> D
        A -.-> E
        B ==> X
        X --o Y
    """
    spec = parse_mermaid_dag(text)[0].to_spec()
    statuses = {str(spec.id): TaskStatus.COMPLETED} if with_statuses else None
    diagram = dag_spec_to_mermaid(spec, task_statuses=statuses)

    lines = diagram.splitlines()
    assert lines[0] == "flowchart TD"
    kinds: dict[str, int] = {"task": 0, "router": 0, "start": 0, "edge": 0, "labelled": 0, "classDef": 0}
    for line in lines[1:]:
        if not line.strip():
            continue
        if _CONTRACT_TASK_LINE.match(line):
            kinds["task"] += 1
        elif _CONTRACT_ROUTER_LINE.match(line):
            kinds["router"] += 1
        elif _CONTRACT_START_LINE.match(line):
            kinds["start"] += 1
        elif edge := _CONTRACT_EDGE_LINE.match(line):
            kinds["edge"] += 1
            kinds["labelled"] += edge.group(3) is not None
        elif line.startswith("    classDef "):
            kinds["classDef"] += 1
        else:
            pytest.fail(f"generator line outside the frontend parser's contract: {line!r}")
    assert kinds["task"] == 7
    assert kinds["router"] == 1
    assert kinds["start"] == 1
    assert kinds["edge"] == 8  # seven, plus the start marker's
    assert kinds["labelled"] == 2  # the root's queue and C's
    assert kinds["classDef"] > 0

    # Labels lead with name[@version], which is what the parser matches tasks on; the
    # queue is never in a label, only on the edges into the node.
    first = next(m for line in lines if (m := _CONTRACT_TASK_LINE.match(line)))
    assert first.group(2).startswith("fetch@2(")
    assert f"    start -->|heavy| {spec.id}" in lines


# ── joins and error paths ─────────────────────────────────────────────────────


@pytest.mark.parametrize(
    "diagram",
    [
        pytest.param(
            'flowchart TD\n A["a"] --> B["b"]\n A -.-> E["e"]\n E --> C["c"]\n B --> C\n',
            id="error-path-and-success-path",
        ),
        pytest.param(
            'flowchart TD\n A["a"] --> B["b"]\n X["x"] --> Y["y"]\n A -.-> E["e"]\n X -.-> F["f"]\n'
            ' E --> C["c"]\n F --> C\n',
            id="two-different-failures",
        ),
    ],
)
def test_a_join_mixing_an_error_path_with_anything_else_is_rejected(diagram: str) -> None:
    """
    An error path runs only if its source fails, so a join over it cannot be sized.

    This used to parse, with the join's set silently sized to the other predecessors:
    the error path's close was a no-op and the join never ran on failure.
    """
    with pytest.raises(MermaidParseError, match="conditional predecessor"):
        parse_mermaid_dag(diagram)


def test_a_join_wholly_inside_one_error_path_is_accepted() -> None:
    (root,) = parse_mermaid_dag(
        'flowchart TD\n A["a"] --> B["b"]\n A -.-> E["e"]\n E --> E1["e1"]\n E --> E2["e2"]\n'
        ' E1 --> K["k"]\n E2 --> K\n'
    )
    (chain,) = root.to_spec().dag_callbacks
    assert chain.error_callback is not None
    branches = {c.task.name: c.task for c in chain.error_callback.dag_callbacks}
    assert set(branches) == {"e1", "e2"}
    assert all(isinstance(b.dag_callbacks[0], FanInCallback) for b in branches.values())
