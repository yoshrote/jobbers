"""Sample apps used by the loader tests (referenced as ``tests.apps._sample_apps:<attr>``)."""

from jobbers.apps import AppSettings, JobbersApp

events: list[str] = []

base = JobbersApp(name="base", version="1.2.0")


@base.task(name="ping", version=1)
async def ping() -> str:  # pragma: no cover
    return "pong"


@base.on_startup
async def _base_start() -> None:
    events.append("base:start")


@base.on_shutdown
async def _base_stop() -> None:
    events.append("base:stop")


dependent = JobbersApp(name="dependent", version="0.1.0", requires_apps={"base": ">=1.0"})


@dependent.task(name="pong", version=1)
async def pong() -> str:  # pragma: no cover
    return "ping"


@dependent.on_startup(processes={"worker"})
async def _dep_start() -> None:
    events.append("dependent:start")


@dependent.on_shutdown
async def _dep_stop() -> None:
    events.append("dependent:stop")


broken_start = JobbersApp(name="broken_start", version="1.0", requires_apps={"base": ""})


@broken_start.on_startup
async def _broken() -> None:
    raise RuntimeError("cannot connect")


@broken_start.on_shutdown
async def _broken_stop() -> None:  # pragma: no cover  (must not run: its startup failed)
    events.append("broken_start:stop")


needs_new_base = JobbersApp(name="needs_new_base", version="1.0", requires_apps={"base": ">=2"})
future = JobbersApp(name="future", version="1.0", requires_jobbers=">=99")
cyc_a = JobbersApp(name="cyc_a", version="1.0", requires_apps={"cyc_b": ""})
cyc_b = JobbersApp(name="cyc_b", version="1.0", requires_apps={"cyc_a": ""})
base_impostor = JobbersApp(name="base", version="9.0")
not_an_app = 42


class _OwnDbSettings(AppSettings):
    database_url: str | None = None


own_db = JobbersApp(name="own_db", version="1.0", settings=_OwnDbSettings, migration_engine="database_url")
