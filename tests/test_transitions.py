"""
The status-transition rules: ``ALLOWED_TRANSITIONS`` and the single write path through it.

See .claude/plans/2026-09-29-consistency-and-races.md (the race classes). Every status change goes through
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

# ``commit`` is ``UnitOfWork.commit``: the staged writes with no status guard.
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
    ("state_manager.py", "create_task"): "a task's first write: the compare-and-set on its absence",
    ("state_manager.py", "dispatch_fanout"): "a fan-out's pre-saved collector, in the dispatch's spawn",
    ("state_manager.py", "record_fanout"): "the same write: dispatch_fanout's staging function for spawn",
    ("state_manager.py", "_dispatch_cron_dag_locked"): "a cron run's new root task",
    ("unit_of_work.py", "save_record"): "UnitOfWork's staging: its commit or transition is what is checked",
    ("sql_transaction.py", "execute"): "SQLTransactionBatch.execute: commits what the adapters staged",
    (
        "migrations.py",
        "session",
    ): "an app migration ledger's own SQL transaction (conn.commit()); no task record",
    (
        "migrations.py",
        "_ensure_table",
    ): "creating the app migration ledger table (conn.commit()); no task record",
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


# ── enforcement: a task record is deleted only after a guarded read ──────────────────

# (module, function): why it may delete task records. Each judges the records under the
# delete's own guard (Redis WATCH, SQL row locks or one conditional statement), so a task
# requeued after the caller decided is kept.
ALLOWED_TASK_DELETES = {
    (
        "_shared.py",
        "_stage_delete_task_record",
    ): "staged only by delete_tasks_if and the run sweep, after a WATCHed read",
    ("task_state.py", "delete_tasks_if"): "SQL: deletes the rows it read and judged under FOR UPDATE",
    ("task_state.py", "clean_terminal_tasks"): "SQL: one DELETE whose WHERE is the whole decision",
}
ALLOWED_STAGED_DELETE_CALLERS = {"delete_tasks_if", "_stage_delete_dag_run"}


def _outer_functions(tree: ast.Module) -> list[ast.FunctionDef | ast.AsyncFunctionDef]:
    """Return the module functions and class methods: a nested function counts as part of the one holding it."""
    defs = (ast.FunctionDef, ast.AsyncFunctionDef)
    out = [n for n in tree.body if isinstance(n, defs)]
    for cls in (n for n in tree.body if isinstance(n, ast.ClassDef)):
        out.extend(n for n in cls.body if isinstance(n, defs))
    return out


def _task_deletes(tree: ast.Module) -> set[str]:
    """Return the functions in *tree* that delete a task record: ``x.delete(self.TASK_DETAILS(...))`` or ``delete(tasks)``."""
    found: set[str] = set()
    for fn in _outer_functions(tree):
        for node in ast.walk(fn):
            if not isinstance(node, ast.Call) or not node.args:
                continue
            first = node.args[0]
            redis_del = (
                isinstance(node.func, ast.Attribute)
                and node.func.attr == "delete"
                and isinstance(first, ast.Call)
                and isinstance(first.func, ast.Attribute)
                and first.func.attr == "TASK_DETAILS"
            )
            sql_del = (
                isinstance(node.func, ast.Name) and node.func.id == "delete" and isinstance(first, ast.Name)
            )
            if redis_del or (sql_del and first.id == "tasks"):
                found.add(fn.name)
    return found


def test_task_records_are_deleted_only_through_a_guarded_read():
    root = pathlib.Path(__file__).parent.parent / "jobbers"
    found: set[tuple[str, str]] = set()
    staged_callers: set[str] = set()
    for path in root.rglob("*.py"):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        found |= {(path.name, name) for name in _task_deletes(tree)}
        for fn in _outer_functions(tree):
            for node in ast.walk(fn):
                if (
                    isinstance(node, ast.Call)
                    and isinstance(node.func, ast.Attribute)
                    and node.func.attr == "_stage_delete_task_record"
                ):
                    staged_callers.add(fn.name)
    unexpected = found - set(ALLOWED_TASK_DELETES)
    assert not unexpected, f"task-record deletes outside delete_tasks_if: {sorted(unexpected)}"
    assert set(ALLOWED_TASK_DELETES) <= found, (
        f"stale allowlist entries: {sorted(set(ALLOWED_TASK_DELETES) - found)}"
    )
    assert staged_callers <= ALLOWED_STAGED_DELETE_CALLERS, sorted(
        staged_callers - ALLOWED_STAGED_DELETE_CALLERS
    )


# ── Spawn markers come from one module ───────────────────────────────────────
#
# A marker stops a spawn when it has a record, so every write of one step's output must
# carry the same markers; a call site that built its own once left a router placeholder
# beside a choice another attempt had already submitted. Every ``markers=`` in the
# package is either a parameter passed through unchanged or a call to a function of
# jobbers/spawn_markers.py, which states the rule once.


def _marker_functions() -> set[str]:
    path = pathlib.Path(__file__).parent.parent / "jobbers" / "spawn_markers.py"
    tree = ast.parse(path.read_text(encoding="utf-8"))
    return {
        node.name for node in tree.body if isinstance(node, ast.FunctionDef) and not node.name.startswith("_")
    }


def test_every_spawn_marker_comes_from_spawn_markers():
    allowed = _marker_functions()
    root = pathlib.Path(__file__).parent.parent / "jobbers"
    built_here: list[str] = []
    seen = 0
    for path in root.rglob("*.py"):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            for kw in node.keywords:
                if kw.arg != "markers":
                    continue
                seen += 1
                value = kw.value
                passed_through = isinstance(value, ast.Name) and value.id == "markers"
                from_module = (
                    isinstance(value, ast.Call)
                    and isinstance(value.func, ast.Name)
                    and value.func.id in allowed
                )
                if not (passed_through or from_module):
                    built_here.append(f"{path.name}:{node.lineno}: markers={ast.unparse(value)}")
    assert seen, "found no markers= arguments: the check is not looking at the right calls"
    assert not built_here, "markers built at a call site, not by jobbers/spawn_markers.py:\n" + "\n".join(
        built_here
    )
