"""
Startup schema check: verify the ledger has every migration this code expects.

Every process except ``jobbers_migrate`` runs it before the apps' startup hooks. The mode
comes from ``$JOBBERS_SCHEMA_CHECK`` or ``schema_check:`` in the config file (env wins):

- ``strict`` (default) — refuse to start if any app has pending migrations or its ledger
  can't be read; the error names the app, the missing ids and the command to run.
- ``warn`` — log the same problems and keep going.
- ``off`` — skip the check.

A ledger that is *ahead* of the code (ids the code doesn't know, e.g. mid-rollback) is
logged as a warning in every mode except ``off``.
"""

from __future__ import annotations

import logging
import os
from enum import StrEnum
from typing import TYPE_CHECKING

from jobbers.apps.app import AppError
from jobbers.apps.migrations import AppMigrationStatus, AppMigrationStatusKind

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from jobbers.apps.app import JobbersApp
    from jobbers.apps.migrations import AppMigrator

logger = logging.getLogger(__name__)

SCHEMA_CHECK_ENV_VAR = "JOBBERS_SCHEMA_CHECK"


class SchemaCheckMode(StrEnum):
    """How strictly a process enforces that app migrations have been applied."""

    STRICT = "strict"
    WARN = "warn"
    OFF = "off"


class SchemaCheckError(AppError):
    """``strict`` schema check failed: some app's migrations are not applied."""

    def __init__(self, problems: list[str]) -> None:
        self.problems = problems
        super().__init__("App schema check failed:\n" + "\n".join(f"  - {p}" for p in problems))


def parse_schema_check_mode(value: object, source: str) -> SchemaCheckMode:
    try:
        return SchemaCheckMode(str(value).strip().lower())
    except ValueError:
        choices = ", ".join(m.value for m in SchemaCheckMode)
        raise AppError(f"Invalid schema_check {value!r} in {source}: expected one of {choices}") from None


def resolve_schema_check_mode(
    config_value: object | None, environ: Mapping[str, str] | None = None
) -> SchemaCheckMode:
    """``$JOBBERS_SCHEMA_CHECK`` > config file ``schema_check`` > ``strict``."""
    env = os.environ if environ is None else environ
    if env.get(SCHEMA_CHECK_ENV_VAR, "").strip():
        return parse_schema_check_mode(env[SCHEMA_CHECK_ENV_VAR], SCHEMA_CHECK_ENV_VAR)
    if config_value is not None:
        return parse_schema_check_mode(config_value, "the Jobbers config file")
    return SchemaCheckMode.STRICT


def _ids(ids: Sequence[int]) -> str:
    return ", ".join(map(str, ids))


def describe_problem(st: AppMigrationStatus) -> str | None:
    """Describe in one line what's wrong with *st*, or ``None`` if nothing blocks startup."""
    fix = f"run `jobbers_migrate --app {st.app}`"
    if st.status == AppMigrationStatusKind.UNKNOWN:
        return f"app {st.app!r}: cannot read its migration ledger ({'; '.join(st.errors)}); check connectivity or {fix}"
    if st.status == AppMigrationStatusKind.PENDING:
        return (
            f"app {st.app!r} expects schema version {st.expected} but migration(s) "
            f"{_ids(st.pending_ids)} are not applied; {fix}"
        )
    return None


async def check_app_schemas(
    apps: Sequence[JobbersApp], migrator: AppMigrator, mode: SchemaCheckMode
) -> list[AppMigrationStatus]:
    """
    Compare each app's expected schema version with its ledger(s).

    Returns the statuses read (empty when ``mode`` is ``off``). Raises
    :class:`SchemaCheckError` in ``strict`` mode if anything is pending or unreadable.
    """
    if mode == SchemaCheckMode.OFF:
        return []
    statuses: list[AppMigrationStatus] = []
    problems: list[str] = []
    for app in apps:
        if not app.migrations:
            continue
        st = await migrator.status(app)
        statuses.append(st)
        if st.ahead_ids:
            logger.warning(
                "App %s: ledger has migration(s) %s that this code (version %s) doesn't know; "
                "the database is ahead of the code (rollback in progress?)",
                app.name,
                _ids(st.ahead_ids),
                app.version,
            )
        problem = describe_problem(st)
        if problem is not None:
            problems.append(problem)
    if problems:
        if mode == SchemaCheckMode.STRICT:
            raise SchemaCheckError(problems)
        for p in problems:
            logger.warning("Schema check (warn mode): %s", p)
    return statuses
