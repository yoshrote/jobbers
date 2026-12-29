"""
The status-transition rules: ``ALLOWED_TRANSITIONS`` and the single write path through it.

See .claude/plans/state-transition-refactor.md (phase 1). Every status change goes through
``StateManager.transition``, a compare-and-set on the stored status. These tests pin the
table, so a new transition is a deliberate change, and check that nothing in the package
writes a task record any other way outside a short allowlist.
"""

from __future__ import annotations

import ast
import pathlib

import pytest
from ulid import ULID

from jobbers.models.task import Task
from jobbers.models.task_status import ALLOWED_TRANSITIONS, TaskStatus

S = TaskStatus
STUCK = {S.FAILED, S.STALLED, S.CANCELLED, S.DROPPED, S.CONTINUATION_FAILED}

EXPECTED = {
    S.SUBMITTED: {S.SUBMITTED, S.STARTED, S.DROPPED, S.CANCELLED},
    S.SCHEDULED: {S.SUBMITTED, S.CANCELLED},
    S.UNSUBMITTED: set(),
    S.STARTED: {
        S.STARTED,
        S.COMPLETED,
        S.FAILED,
        S.SCHEDULED,
        S.SUBMITTED,
        S.CANCELLED,
        S.STALLED,
        S.CONTINUATION_FAILED,
    },
    S.COMPLETED: {S.COMPLETED, S.CONTINUATION_FAILED},
    **{status: {S.SUBMITTED} for status in STUCK},
}


def test_the_allowed_transitions_are_exactly_the_reviewed_ones():
    assert {k: set(v) for k, v in ALLOWED_TRANSITIONS.items()} == EXPECTED


def test_every_status_has_an_entry():
    assert set(ALLOWED_TRANSITIONS) == set(TaskStatus)


@pytest.mark.asyncio
async def test_transition_refuses_a_pair_not_in_the_table(state_manager_real_ta):
    task = Task(id=ULID(), name="t", queue="default", status=TaskStatus.COMPLETED)
    await state_manager_real_ta.task_state.save_task(task.model_copy(update={"status": TaskStatus.FAILED}))
    with pytest.raises(ValueError, match="not an allowed transition"):
        await state_manager_real_ta.transition(task, expected=TaskStatus.FAILED)


@pytest.mark.asyncio
async def test_transition_is_a_compare_and_set(state_manager_real_ta):
    sm = state_manager_real_ta
    task = Task(id=ULID(), name="t", queue="default", status=TaskStatus.STALLED)
    await sm.task_state.save_task(task)
    late = task.model_copy(update={"status": TaskStatus.COMPLETED})
    assert not await sm.transition(late, expected=TaskStatus.STARTED)
    stored = await sm.task_state.get_task(task.id)
    assert stored is not None
    assert stored.status == TaskStatus.STALLED


# ── enforcement: no task record is written outside transition, except these ─────────

# ``commit`` is ``_UnitOfWork.commit``: the staged writes with no status guard.
WRITERS = {
    "save_task",
    "stage_save",
    "atomic_save_if_status",
    "atomic_save_if_status_results",
    "commit",
}

# (module, function): why it may write a task record directly. Each writes a task that does
# not exist yet, or is the transition machinery itself.
ALLOWED_WRITERS = {
    ("state_manager.py", "transition"): "the compare-and-set itself",
    ("state_manager.py", "_record_terminal_and_close_atomic"): "the close's compare-and-set on COMPLETED",
    (
        "state_manager.py",
        "resubmit_dead_tasks",
    ): "a standalone DLQ entry whose record is gone: nothing to compare",
    ("state_manager.py", "create_task"): "a task's first write: the compare-and-set on its absence",
    ("state_manager.py", "submit_tasks_batch"): "new tasks (only_new goes through submit_tasks_if_new)",
    ("state_manager.py", "dispatch_fanout"): "a fan-out's new arms and pre-saved collector",
    ("state_manager.py", "_dispatch_cron_dag_locked"): "a cron run's new root task",
    ("state_manager.py", "record_terminal_task"): "a task terminal before it exists (a router placeholder)",
    ("state_manager.py", "save_task"): "the public helper tests and tooling use; never a status change",
    ("state_manager.py", "save_record"): "_UnitOfWork's staging: its commit or transition is what is checked",
    ("sql_transaction.py", "execute"): "SQLTransactionBatch.execute: commits what the adapters staged",
}


def test_nothing_writes_a_task_record_outside_transition_and_the_allowlist():
    root = pathlib.Path(__file__).parent.parent / "jobbers"
    found: set[tuple[str, str]] = set()
    for path in root.rglob("*.py"):
        if "adapters" in path.parts or path.name == "protocols.py":
            continue  # the adapters implement the writes; protocols declare them
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for fn in ast.walk(tree):
            if not isinstance(fn, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            for node in ast.walk(fn):
                if (
                    isinstance(node, ast.Call)
                    and isinstance(node.func, ast.Attribute)
                    and node.func.attr in WRITERS
                ):
                    found.add((path.name, fn.name))
    unexpected = found - set(ALLOWED_WRITERS)
    assert not unexpected, f"direct task writes outside StateManager.transition: {sorted(unexpected)}"
    assert set(ALLOWED_WRITERS) <= found, f"stale allowlist entries: {sorted(set(ALLOWED_WRITERS) - found)}"
