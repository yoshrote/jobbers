"""Tests for the mermaid DAG parser and generator."""

from __future__ import annotations

import base64
import json
from typing import Annotated

import pytest
from ulid import ULID

from jobbers.models.dag import (
    DAGTaskSpec,
    DynamicFanOutCallback,
    FanInCallback,
    FanInCardinalityError,
    FromParent,
    SimpleCallback,
)
from jobbers.models.task_status import TaskStatus
from jobbers.registry import clear_registry, register_task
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
    clear_registry()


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
    name, version, queue, params = _parse_label("fetch_data")
    assert name == "fetch_data"
    assert version == 0
    assert queue == "default"
    assert params == {}


def test_parse_label_name_and_queue() -> None:
    name, version, queue, params = _parse_label("fetch_data:heavy")
    assert name == "fetch_data"
    assert version == 0
    assert queue == "heavy"


def test_parse_label_name_version_only() -> None:
    name, version, queue, params = _parse_label("fetch_data@3")
    assert name == "fetch_data"
    assert version == 3
    assert queue == "default"
    assert params == {}


def test_parse_label_name_version_queue() -> None:
    name, version, queue, params = _parse_label("fetch_data@2:heavy")
    assert name == "fetch_data"
    assert version == 2
    assert queue == "heavy"


def test_parse_label_name_queue_params() -> None:
    name, version, queue, params = _parse_label("fetch_data:heavy(url=https://example.com,limit=100)")
    assert name == "fetch_data"
    assert version == 0
    assert queue == "heavy"
    assert params == {"url": "https://example.com", "limit": 100}


def test_parse_label_version_queue_params() -> None:
    name, version, queue, params = _parse_label("fetch_data@5:heavy(limit=100)")
    assert name == "fetch_data"
    assert version == 5
    assert queue == "heavy"
    assert params == {"limit": 100}


def test_parse_label_strips_status_suffix() -> None:
    name, version, queue, params = _parse_label("fetch_data:default(limit=5){COMPLETED|2026-03-30}")
    assert name == "fetch_data"
    assert version == 0
    assert queue == "default"
    assert params == {"limit": 5}


def test_parse_label_bool_params() -> None:
    _, _, _, params = _parse_label("my_task(dry_run=true,verbose=false)")
    assert params == {"dry_run": True, "verbose": False}


def test_parse_label_invalid() -> None:
    with pytest.raises(MermaidParseError, match="Invalid node label"):
        _parse_label("123invalid")


# ── Dotted (application-namespaced) task names ───────────────────────────────


def test_parse_label_dotted_name_version_queue_params() -> None:
    name, version, queue, params = _parse_label("email.send@1:email(to=a)")
    assert name == "email.send"
    assert version == 1
    assert queue == "email"
    assert params == {"to": "a"}


def test_parse_label_multi_dot_name() -> None:
    name, version, queue, params = _parse_label("acme.reports.build")
    assert (name, version, queue, params) == ("acme.reports.build", 0, "default", {})


def test_parse_label_dotted_name_strips_status_suffix() -> None:
    name, version, queue, _ = _parse_label("csv.export@2:heavy{completed}")
    assert (name, version, queue) == ("csv.export", 2, "heavy")


@pytest.mark.parametrize("label", ["bad..name", ".lead", "trail.", "email.1send", "a.b.", "email.send.@1"])
def test_parse_label_rejects_malformed_dotted_names(label: str) -> None:
    with pytest.raises(MermaidParseError, match="Invalid node label"):
        _parse_label(label)


def test_round_trip_dotted_names_with_status() -> None:
    """Parse → render (with status annotations) → parse is stable for dotted names."""
    original = """
    flowchart TD
        A["csv.export@1:heavy(table=example_widgets, path=widgets.csv)"]
        B["email.send@1:email(to=ops@example.com)"]
        A --> B
    """
    roots = parse_mermaid_dag(original)
    spec = roots[0].to_spec()  # type: ignore[attr-defined]
    child = spec.dag_callbacks[0].task  # type: ignore[union-attr]
    statuses = {str(spec.id): TaskStatus.COMPLETED, str(child.id): TaskStatus.STARTED}
    diagram = dag_spec_to_mermaid(spec, task_statuses=statuses)
    assert "csv.export@1:heavy(" in diagram
    assert "{completed}" in diagram

    roots2 = parse_mermaid_dag(diagram)
    assert len(roots2) == 1
    root2 = roots2[0]
    assert root2._name == "csv.export"  # type: ignore[attr-defined]
    assert root2._version == 1  # type: ignore[attr-defined]
    assert root2._queue == "heavy"  # type: ignore[attr-defined]
    assert root2._parameters == {"table": "example_widgets", "path": "widgets.csv"}  # type: ignore[attr-defined]
    succ = root2._successors[0][0]  # type: ignore[attr-defined]
    assert (succ._name, succ._version, succ._queue) == ("email.send", 1, "email")
    assert succ._parameters == {"to": "ops@example.com"}

    # A second render of the re-parsed DAG is identical modulo node ids.
    spec2 = root2.to_spec()  # type: ignore[attr-defined]
    diagram2 = dag_spec_to_mermaid(spec2)
    assert parse_mermaid_dag(diagram2)[0]._name == "csv.export"  # type: ignore[attr-defined]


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
        A["fetch_data:heavy_queue(limit=50,dry_run=false)"]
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


def test_parse_version_with_queue_and_params() -> None:
    text = 'flowchart TD\n    A["my_task@2:heavy(limit=10)"]'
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
        01JXXX["fetch_data:heavy{COMPLETED|2026-03-30}"]:::completed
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
    assert ":default" not in diagram


def test_generator_queue_included_when_not_default() -> None:
    spec = _simple_spec("fetch_data", queue="heavy")
    diagram = dag_spec_to_mermaid(spec)
    assert ":heavy" in diagram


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
        A["fetch_data:heavy(limit=10)"]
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


# ── parse_mermaid_dag — dynamic fan-out (-->> / --o) ────────────────────────


def test_parse_fanout_single_step_arm() -> None:
    """A -->> B; B --o C wires a DynamicFanOutCallback onto A."""
    text = """
    flowchart TD
        A["fetch_records"]
        B["process_record"]
        C["aggregate_results"]
        A -->> B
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


def test_parse_fanout_custom_items_key() -> None:
    r"""A --\"batches\">> B; B --o C uses 'batches' as items_key."""
    text = """
    flowchart TD
        A["split_work"]
        B["process_batch"]
        C["merge_batches"]
        A --"batches">> B
        B --o C
    """
    roots = parse_mermaid_dag(text)
    spec = roots[0].to_spec()
    cb = spec.dag_callbacks[0]
    assert isinstance(cb, DynamicFanOutCallback)
    assert cb.items_key == "batches"


def test_parse_fanout_multi_step_arm() -> None:
    """A -->> B; B --> E; E --o C: arm chain B → E, terminal is E."""
    text = """
    flowchart TD
        A["fetch_records"]
        B["start_processing"]
        E["finish_processing"]
        C["aggregate_results"]
        A -->> B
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
    A-->>B; B-->C; B-->D; C-->E; D-->E; E-->G; G--oF: the arm itself contains a diamond.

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
        A -->> B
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
    """X --> A; A -->> B; B --o C: X is root, A is not."""
    text = """
    flowchart TD
        X["kickoff"]
        A["fetch_records"]
        B["process_record"]
        C["aggregate_results"]
        X --> A
        A -->> B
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
    """Two -->> edges from the same source node raise MermaidParseError."""
    text = """
    flowchart TD
        A["dispatch"]
        B["arm_type_1"]
        C["arm_type_2"]
        D["collector"]
        A -->> B
        A -->> C
        B --o D
        C --o D
    """
    with pytest.raises(MermaidParseError, match="multiple '-->>'"):
        parse_mermaid_dag(text)


def test_parse_fanout_missing_fanin_raises() -> None:
    """A -->> B with no --o edge raises MermaidParseError."""
    text = """
    flowchart TD
        A["dispatch"]
        B["process"]
        A -->> B
    """
    with pytest.raises(MermaidParseError, match="no '--o'"):
        parse_mermaid_dag(text)


def test_parse_nested_fanout_correct_collectors() -> None:
    """A -->> B; B -->> R; R --o D; D --o C: A gets collector=C, B gets collector=D."""
    text = """
    flowchart TD
        A["split_batches"]
        B["process_batch"]
        R["process_record"]
        D["aggregate_batch"]
        C["aggregate_all"]
        A -->> B
        B -->> R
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


# ── Generator — dynamic fan-out (-->> / --o) ────────────────────────────────


def test_generator_fanout_emits_fanout_and_fanin_edges() -> None:
    """dag_spec_to_mermaid emits -->> from dispatcher to arm root and --o from arm terminal to collector."""
    text = """
    flowchart TD
        A["fetch_records"]
        B["process_record"]
        C["aggregate_results"]
        A -->> B
        B --o C
    """
    roots = parse_mermaid_dag(text)
    spec = roots[0].to_spec()
    diagram = dag_spec_to_mermaid(spec)
    assert "-->>" in diagram
    assert "--o" in diagram
    # Should not emit --> between dispatcher and arm root
    lines = [ln.strip() for ln in diagram.splitlines()]
    # The arm root and collector ids
    cb = spec.dag_callbacks[0]
    assert isinstance(cb, DynamicFanOutCallback)
    arm_id = str(cb.arm_root.id)
    col_id = str(cb.collector.id)
    assert any("-->>" in ln and arm_id in ln for ln in lines)
    assert any("--o" in ln and col_id in ln for ln in lines)


def test_generator_fanout_expanded_multi_step_arm() -> None:
    """Expanded mode (default) walks the arm chain: internal --> edges and --o from the terminal leaf."""
    text = """
    flowchart TD
        A["fetch_records"]
        B["start_processing"]
        E["finish_processing"]
        C["aggregate_results"]
        A -->> B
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

    diagram = dag_spec_to_mermaid(spec, expand_fanouts=True)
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


def test_generator_fanout_compact_hides_arm_internals() -> None:
    """Compact mode (expand_fanouts=False) emits arm_root --o collector; arm internals are not shown."""
    text = """
    flowchart TD
        A["fetch_records"]
        B["start_processing"]
        E["finish_processing"]
        C["aggregate_results"]
        A -->> B
        B --> E
        E --o C
    """
    roots = parse_mermaid_dag(text)
    spec = roots[0].to_spec()
    cb = spec.dag_callbacks[0]
    assert isinstance(cb, DynamicFanOutCallback)
    arm_root_id = str(cb.arm_root.id)
    col_id = str(cb.collector.id)

    diagram = dag_spec_to_mermaid(spec, expand_fanouts=False)
    lines = [ln.strip() for ln in diagram.splitlines()]

    # dispatcher -->> arm_root
    assert any("-->>" in ln and arm_root_id in ln for ln in lines)
    # arm_root --o collector (compact shorthand)
    assert any(f"{arm_root_id} --o" in ln and col_id in ln for ln in lines)
    # Internal step must NOT appear in the diagram
    assert "finish_processing" not in diagram


def test_generator_fanout_single_step_compact_and_expanded_equal() -> None:
    """For a single-step arm, compact and expanded produce the same diagram structure."""
    text = """
    flowchart TD
        A["fetch_records"]
        B["process_record"]
        C["aggregate_results"]
        A -->> B
        B --o C
    """
    roots = parse_mermaid_dag(text)
    spec = roots[0].to_spec()
    cb = spec.dag_callbacks[0]
    assert isinstance(cb, DynamicFanOutCallback)
    arm_id = str(cb.arm_root.id)
    col_id = str(cb.collector.id)

    for expand in (True, False):
        diagram = dag_spec_to_mermaid(spec, expand_fanouts=expand)
        lines = [ln.strip() for ln in diagram.splitlines()]
        assert any("-->>" in ln and arm_id in ln for ln in lines)
        assert any(f"{arm_id} --o" in ln and col_id in ln for ln in lines)


def test_generator_fanout_compact_nested_shows_inner_fanout() -> None:
    """Compact mode walks nested DynamicFanOutCallback: inner -->> and --o are visible."""
    text = """
    flowchart TD
        A["split_batches"]
        B["process_batch"]
        R["process_record"]
        D["aggregate_batch"]
        C["aggregate_all"]
        A -->> B
        B -->> R
        R --o D
        D --o C
    """
    roots = parse_mermaid_dag(text)
    spec = roots[0].to_spec()
    diagram = dag_spec_to_mermaid(spec, expand_fanouts=False)
    lines = [ln.strip() for ln in diagram.splitlines()]

    outer_cb = spec.dag_callbacks[0]
    assert isinstance(outer_cb, DynamicFanOutCallback)
    _a_id = str(spec.id)
    b_id = str(outer_cb.arm_root.id)
    c_id = str(outer_cb.collector.id)
    inner_cb = outer_cb.arm_root.dag_callbacks[0]
    assert isinstance(inner_cb, DynamicFanOutCallback)
    r_id = str(inner_cb.arm_root.id)
    d_id = str(inner_cb.collector.id)

    # Outer: A -->> B; B --o C
    assert any("-->>" in ln and b_id in ln for ln in lines), "A -->> B missing"
    assert any(f"{b_id} --o" in ln and c_id in ln for ln in lines), "B --o C missing"
    # Inner: B -->> R; R --o D  (visible even in compact mode)
    assert any("-->>" in ln and r_id in ln for ln in lines), "B -->> R missing"
    assert any(f"{r_id} --o" in ln and d_id in ln for ln in lines), "R --o D missing"
    # process_batch node is present
    assert "process_batch" in diagram
    # process_record node is present (it's an arm root of the inner fanout)
    assert "process_record" in diagram


def test_generator_fanout_expanded_round_trip() -> None:
    """Expanded diagram of a multi-step arm round-trips through the parser correctly."""
    text = """
    flowchart TD
        A["fetch_records"]
        B["start_processing"]
        E["finish_processing"]
        C["aggregate_results"]
        A -->> B
        B --> E
        E --o C
    """
    roots = parse_mermaid_dag(text)
    spec = roots[0].to_spec()
    expanded_diagram = dag_spec_to_mermaid(spec, expand_fanouts=True)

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
        A -->> B
        B -->> R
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

    diagram = dag_spec_to_mermaid(spec, expand_fanouts=True)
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
