"""
The markers each step of post-processing passes to ``StateManager.spawn``.

A marker is the id of a record whose existence proves that this step already happened,
or was halted, in another attempt of the same post-processing. If any marker has a
record, ``spawn`` writes nothing. Post-processing can run more than once (an inline
retry, a resume's redo, beside a first attempt the Cleaner marked frozen), so every
write of a step's output must carry the same markers, or one attempt's output lands
beside another's. They are chosen here, from the node the step acts on, and nowhere
else (``tests/test_transitions.py`` fails on a ``markers=`` built at a call site).

The rule, for each step:

- **Its output's own id**, where the output keeps an id from the spec: a fan-out's
  collector. (A router's choice keeps its candidate's id too, but ``spawn`` is
  create-only per task, so a choice already written is left alone without a marker.)
- **The placeholder that stands for its halt**: the router's id for a router's choice,
  the per-item router's id for a per-item fan-out. A placeholder there means the
  routing failed in another attempt, and the step is that placeholder's to retry.
  Except when the placeholder is the ``jobbers__rerun_router`` task re-driving the
  step (*rerunning*): its own record must not stop it.
- **For a placeholder, the step it stands in for**: every candidate of a router (a
  candidate with a record means another attempt routed), and a per-item fan-out's
  collector (a dispatched fan-out is not abandoned).
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from ulid import ULID

    from jobbers.models.dag import RouterSpec


def router_choice_markers(router: RouterSpec, *, rerunning: ULID | None = None) -> list[ULID]:
    """Markers for submitting a router's choice: the router's own id, unless that placeholder is *rerunning* it."""
    return [] if router.id == rerunning else [router.id]


def router_placeholder_markers(router: RouterSpec) -> list[ULID]:
    """Markers for a router's halt placeholder: every candidate, since a choice keeps its candidate's id."""
    return [candidate.id for candidate in router.candidates]


def fanout_markers(
    collector_id: ULID, arm_router: RouterSpec | None = None, *, rerunning: ULID | None = None
) -> list[ULID]:
    """
    Markers for dispatching a fan-out: its collector, and its per-item router's placeholder.

    The collector's record is written in the same transaction as the arms, so it is proof
    the whole fan-out was dispatched. A placeholder under the per-item router's id means
    the fan-out was abandoned, unless that placeholder is *rerunning* it.
    """
    markers = [collector_id]
    if arm_router is not None and arm_router.id != rerunning:
        markers.append(arm_router.id)
    return markers


def fanout_placeholder_markers(collector_id: ULID) -> list[ULID]:
    """Markers for an abandoned per-item fan-out's placeholder: the collector, so a dispatched one is not abandoned."""
    return [collector_id]
