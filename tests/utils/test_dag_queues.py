"""Filling queues into a DAG template (``jobbers.utils.dag_queues``)."""

import pytest

from jobbers.models.dag import collect_queues
from jobbers.utils.dag_queues import (
    QueueFillError,
    fill_queues,
    fillable_queues,
    param_queue_refs,
)
from jobbers.utils.mermaid_dag import parse_mermaid_dag

ROUTED = """\
flowchart TD
    %% bulk goes to |sms_bulk|, see $sms_bulk
    start((start)) -->|default| P["sms.prepare@1(note='a -->|sms_bulk| b', cost='$sms_bulk each')"]
    P --> R{"sms.pick@1(bulk_queue=$sms_bulk, one = '$sms', n=50){COMPLETED}"}
    R -->|sms| S[sms.send@1]
    R -->| sms_bulk | B[sms.send@1]
"""


def _router(text: str):
    (root,) = parse_mermaid_dag(text)
    return root._router_callbacks[0].router


def test_a_queue_is_renamed_on_edges_and_in_parameters_together() -> None:
    filled = fill_queues(ROUTED, {"sms_bulk": "slow_lane"})
    router = _router(filled)
    assert router.parameters == {"bulk_queue": "slow_lane", "one": "sms", "n": 50}
    assert [c.queue for c in router.candidates] == ["sms", "slow_lane"]


def test_only_queue_references_change() -> None:
    """Comments, quoted text that looks like an edge, and part-value ``$`` stay as written."""
    expected = (
        ROUTED.replace("bulk_queue=$sms_bulk", "bulk_queue=slow_lane")
        .replace("'$sms'", "'sms'")
        .replace("-->| sms_bulk | B", "-->| slow_lane | B")
    )
    assert fill_queues(ROUTED, {"sms_bulk": "slow_lane"}) == expected


def test_queues_can_be_swapped() -> None:
    router = _router(fill_queues(ROUTED, {"sms": "sms_bulk", "sms_bulk": "sms"}))
    assert [c.queue for c in router.candidates] == ["sms_bulk", "sms"]
    assert router.parameters["bulk_queue"] == "sms"


def test_uses_are_listed_in_order() -> None:
    assert fillable_queues(ROUTED) == ["default", "sms", "sms_bulk"]
    assert param_queue_refs(ROUTED) == ["sms_bulk", "sms"]


def test_every_edge_kind_and_chained_edges_are_filled() -> None:
    text = "flowchart TD\n    s((s)) -->|a| A[t] ==>|b| B[t] -->|c| C[t]\n    C --o|d| D[t]\n"
    filled = fill_queues(text, {"a": "q1", "b": "q2", "c": "q3", "d": "q4"})
    (root,) = parse_mermaid_dag(filled)
    assert collect_queues(root.to_spec()) == {"q1", "q2", "q3", "q4"}


def test_candidates_that_differ_only_by_queue_cannot_share_one() -> None:
    with pytest.raises(QueueFillError, match="does not work with these queues.*two candidates"):
        fill_queues(ROUTED, {"sms": "one", "sms_bulk": "one"})


def test_different_tasks_can_share_a_queue() -> None:
    text = ROUTED.replace("B[sms.send@1]", "B[sms.send_bulk@1]")
    assert {c.queue for c in _router(fill_queues(text, {"sms": "one", "sms_bulk": "one"})).candidates} == {
        "one"
    }


@pytest.mark.parametrize(
    ("queues", "message"),
    [
        ({"nope": "x"}, "no queue to replace named nope"),
        ({"sms": "has-dash"}, "'has-dash'.*not a valid queue name"),
        ({"sms": "x| --> y"}, "not a valid queue name"),
        ({"sms": "x\n"}, "not a valid queue name"),
        ({"sms_bulk": "null"}, "parameter 'bulk_queue' would not read it as text"),
    ],
)
def test_bad_choices_are_refused(queues: dict[str, str], message: str) -> None:
    with pytest.raises(QueueFillError, match=message):
        fill_queues(ROUTED, queues)


def test_a_quoted_reference_takes_any_queue_name() -> None:
    assert _router(fill_queues(ROUTED, {"sms": "null"})).parameters["one"] == "null"


def test_default_is_not_replaceable_when_an_unlabelled_edge_also_means_it() -> None:
    labelled = "flowchart TD\n    s((s)) -->|default| A[t]\n    A -->|default| B[t]\n"
    assert fillable_queues(labelled) == ["default"]
    mixed = labelled.replace("A -->|default| B", "A --> B")
    assert fillable_queues(mixed) == []
    assert fill_queues(mixed, {}) == mixed
    with pytest.raises(QueueFillError, match="no queue to replace named default"):
        fill_queues(mixed, {"default": "other"})
