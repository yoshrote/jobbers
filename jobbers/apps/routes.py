"""
Manager API for loaded applications.

``GET /apps`` and ``GET /apps/{name}`` describe them; ``POST
/apps/{name}/sample-dags/{sample}/fill`` returns a sample DAG with the caller's queues in it.
Nothing here changes any state.
"""

from __future__ import annotations

import datetime as dt  # noqa: TC003  (pydantic resolves field annotations at runtime)
import logging
from typing import TYPE_CHECKING, Annotated, Any

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field

from jobbers.apps.loader import get_current_runtime
from jobbers.apps.migrations import AppMigrationStatusKind, AppMigrator, MigrationState
from jobbers.apps.settings import settings_json_schema
from jobbers.models.queue_config import QueueConfig  # noqa: TC001  (pydantic resolves it at runtime)
from jobbers.utils.dag_queues import QueueFillError

if TYPE_CHECKING:
    from jobbers.apps.app import SampleDag
    from jobbers.apps.loader import LoadedApp
    from jobbers.apps.migrations import AppMigrationStatus

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/apps", tags=["apps"])


class AppTaskInfo(BaseModel):
    """A task an app registers."""

    name: str = Field(description="Registered (namespaced) task name, e.g. 'email.send'.")
    version: int


class AppRouterInfo(BaseModel):
    """A router an app registers."""

    name: str = Field(description="Registered (namespaced) router name, e.g. 'email.pick_provider'.")
    version: int


class AppSummary(BaseModel):
    """One loaded application, as listed by ``GET /apps``."""

    name: str
    version: str = Field(description="App release version (PEP 440).")
    ref: str = Field(description="Where the app was loaded from: an entry point's 'module:attr' value.")
    description: str = ""
    tasks: list[AppTaskInfo]
    routers: list[AppRouterInfo]
    schema_version_expected: int = Field(description="Highest migration id this code declares (0 if none).")
    schema_version_applied: int | None = Field(
        description="Highest migration id recorded in the ledger; null when the ledger can't be read."
    )
    migration_status: AppMigrationStatusKind = Field(
        description="up_to_date | pending (migrations to run) | ahead (ledger has ids the code doesn't) | unknown (ledger unreadable)."
    )
    has_settings: bool = Field(description="Whether the app declares a settings model.")
    settings_editable: bool = Field(
        description="Whether settings can be overridden at runtime. Always false until a settings store is configured."
    )


class AppMigrationInfo(BaseModel):
    """One declared migration and whether it has been applied."""

    id: int
    name: str
    target: str = Field(description="sql | redis")
    state: MigrationState = Field(description="applied | pending | unknown (ledger unreadable)")
    applied_at: dt.datetime | None = None
    checksum_mismatch: bool = Field(description="The migration was edited after it was applied.")


class AppUnknownMigrationInfo(BaseModel):
    """A ledger entry whose id the running code doesn't declare (the database is ahead)."""

    id: int
    name: str
    applied_at: dt.datetime | None = None
    app_version: str = Field(description="App version that applied it.")


class AppSettingInfo(BaseModel):
    """The effective value of one setting and where it came from. Secrets are always redacted."""

    value: Any = Field(
        description=(
            "Effective value, shown only for a field that is neither secret nor deploy-only nor the "
            "app's migration database URL; otherwise '**********' when set. Null if unset."
        )
    )
    source: str = Field(description="default | config | env")
    env_var: str = Field(description="Environment variable that sets this field.")
    is_set: bool
    deploy_only: bool = Field(description="Can only come from the deploy config (always true for secrets).")
    restart_required: bool = Field(description="A change only takes effect after a restart.")
    secret: bool


class AppSampleQueueInfo(BaseModel):
    """A queue a sample DAG uses, for its user to replace with one of their own."""

    name: str = Field(description="The queue's name in the sample.")
    purpose: str = Field(description="What the app's author says it is for; empty if undescribed.")
    suggested_config: QueueConfig | None = Field(
        description="The config the author suggests for it; null if undescribed. No queue is created from it."
    )


class AppSampleDagInfo(BaseModel):
    """An example DAG the app ships. Jobbers never submits it."""

    name: str
    description: str = ""
    diagram: str = Field(
        description="Mermaid flowchart, with the sample's own queue names filled in. Fill in yours to run it."
    )
    queues: list[AppSampleQueueInfo] = Field(
        description="The queues you can choose your own for, in diagram order. An unlabelled edge means 'default'."
    )


class FillSampleDagRequest(BaseModel):
    """The queues to use in a sample DAG."""

    queues: dict[str, str] = Field(
        default_factory=dict,
        description="Sample queue name to the queue to use for it. One left out keeps its sample name.",
    )


class FilledSampleDag(BaseModel):
    """A sample DAG ready for ``POST /submit-dag`` or ``POST /cron-dags``."""

    diagram: str


class AppDetail(AppSummary):
    """Everything about one loaded application, as returned by ``GET /apps/{name}``."""

    requires_jobbers: str = Field(
        description="Jobbers version specifier, e.g. '>=0.1'; empty if unconstrained."
    )
    requires_apps: dict[str, str] = Field(description="Required apps and their version specifiers.")
    migrations: list[AppMigrationInfo]
    unknown_migrations: list[AppUnknownMigrationInfo]
    migration_errors: list[str] = Field(description="Why a ledger could not be read, if it couldn't.")
    migrate_command: str = Field(description="Command that applies this app's pending migrations.")
    settings_schema: dict[str, Any] | None = Field(
        description="JSON Schema of the settings model, with deploy_only / restart_required / secret on each property."
    )
    settings: dict[str, AppSettingInfo] | None = Field(description="Effective settings by field name.")
    sample_dags: list[AppSampleDagInfo] = Field(
        default_factory=list, description="Example DAGs showing how the app's tasks and routers fit together."
    )


_migrator: AppMigrator | None = None


def get_app_migrator() -> AppMigrator:
    """
    Return the Manager's migrator for reading ledgers (FastAPI dependency).

    Reuses the process's Redis client and SQL engine where they exist; otherwise creates an
    engine from ``SQL_PATH`` on first use (nothing connects until a ledger is read).
    """
    global _migrator
    if _migrator is None:
        from jobbers import db

        _migrator = AppMigrator(
            sql_engine=db._engine if db._engine is not None else db.build_sql_engine(),
            redis=db.get_client(),
        )
    return _migrator


MigratorDep = Annotated[AppMigrator, Depends(get_app_migrator)]


def _summary_fields(la: LoadedApp, st: AppMigrationStatus) -> dict[str, Any]:
    app = la.app
    return {
        "name": app.name,
        "version": app.version,
        "ref": la.ref,
        "description": app.description,
        "tasks": [AppTaskInfo(name=t.qualified_name, version=t.version) for t in app.tasks],
        "routers": [AppRouterInfo(name=r.qualified_name, version=r.version) for r in app.routers],
        "schema_version_expected": app.schema_version,
        "schema_version_applied": None if st.errors else st.applied_version,
        "migration_status": st.status,
        "has_settings": app.settings_model is not None,
        "settings_editable": False,
    }


def _loaded_apps() -> list[LoadedApp]:
    runtime = get_current_runtime()
    return runtime.loaded if runtime is not None else []


def _loaded_app(name: str) -> LoadedApp:
    la = next((la for la in _loaded_apps() if la.app.name == name), None)
    if la is None:
        raise HTTPException(status_code=404, detail=f"App {name!r} is not loaded")
    return la


def _sample_dag_info(sample: SampleDag) -> AppSampleDagInfo:
    queues = []
    for name in sample.queue_names():
        described = sample.queues.get(name)
        queues.append(
            AppSampleQueueInfo(
                name=name,
                purpose=described.purpose if described else "",
                suggested_config=described.suggested_config(name) if described else None,
            )
        )
    return AppSampleDagInfo(
        name=sample.name, description=sample.description, diagram=sample.fill(), queues=queues
    )


@router.get("")
async def list_apps(migrator: MigratorDep) -> list[AppSummary]:
    """List loaded applications with their migration status."""
    return [AppSummary(**_summary_fields(la, await migrator.status(la.app))) for la in _loaded_apps()]


@router.get("/{name}", responses={404: {"description": "No app with that name is loaded"}})
async def get_app(name: str, migrator: MigratorDep) -> AppDetail:
    """Return one application's metadata, migrations and effective (redacted) settings."""
    la = _loaded_app(name)
    app = la.app
    st = await migrator.status(app)
    described = app.describe_settings()
    return AppDetail(
        **_summary_fields(la, st),
        sample_dags=[_sample_dag_info(s) for s in app.sample_dags],
        requires_jobbers=str(app.requires_jobbers),
        requires_apps={dep: str(spec) for dep, spec in app.requires_apps.items()},
        migrations=[
            AppMigrationInfo(
                id=m.id,
                name=m.name,
                target=m.target,
                state=m.state,
                applied_at=m.applied_at,
                checksum_mismatch=m.checksum_mismatch,
            )
            for m in st.migrations
        ],
        unknown_migrations=[
            AppUnknownMigrationInfo(
                id=a.migration_id, name=a.name, applied_at=a.applied_at, app_version=a.app_version
            )
            for a in st.unknown_applied
        ],
        migration_errors=st.errors,
        migrate_command=f"jobbers_migrate --app {app.name}",
        settings_schema=settings_json_schema(app.settings_model) if app.settings_model is not None else None,
        settings=({k: AppSettingInfo(**v) for k, v in described.items()} if described is not None else None),
    )


@router.post(
    "/{name}/sample-dags/{sample_name}/fill",
    responses={
        400: {"description": "The diagram has no such queue, or does not work with the chosen ones"},
        404: {"description": "No such app is loaded, or it has no such sample DAG"},
    },
)
async def fill_sample_dag(name: str, sample_name: str, request: FillSampleDagRequest) -> FilledSampleDag:
    """
    Return a sample DAG with the caller's queues filled in. Submits and creates nothing.

    Whether the queues exist is checked when the diagram is submitted.
    """
    sample = next((s for s in _loaded_app(name).app.sample_dags if s.name == sample_name), None)
    if sample is None:
        raise HTTPException(status_code=404, detail=f"App {name!r} has no sample DAG {sample_name!r}")
    try:
        return FilledSampleDag(diagram=sample.fill(request.queues))
    except QueueFillError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
