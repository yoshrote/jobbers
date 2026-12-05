"""The minimal example in docs/applications.md runs as written."""

import re
import sys
from pathlib import Path

import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from jobbers.adapters.sql import SQLRoutingBackend
from jobbers.apps.loader import JobbersConfig, load_apps
from jobbers.apps.migrations import AppMigrationStatusKind, AppMigrator
from jobbers.migrations.runner import run_migrations
from jobbers.registry import clear_registry, get_task_config

DOC = Path(__file__).resolve().parent.parent / "docs" / "applications.md"
EXAMPLE_RE = re.compile(r"<!-- example: (?P<file>[\w.]+) -->\s*```python\n(?P<code>.*?)```", re.DOTALL)


@pytest.fixture
def doc_examples(tmp_path, monkeypatch):
    examples = {m["file"]: m["code"] for m in EXAMPLE_RE.finditer(DOC.read_text(encoding="utf-8"))}
    assert set(examples) == {"hello_app.py", "test_hello_app.py"}
    for name, code in examples.items():
        (tmp_path / name).write_text(code, encoding="utf-8")
    monkeypatch.syspath_prepend(str(tmp_path))
    clear_registry()
    yield tmp_path
    clear_registry()
    for mod in ("hello_app", "test_hello_app"):
        sys.modules.pop(mod, None)


@pytest.mark.asyncio
async def test_minimal_example_runs_as_written(doc_examples, tmp_path) -> None:
    runtime = load_apps(
        "worker", ["hello_app:app"], config=JobbersConfig(), environ={"JOBBERS_APP_HELLO__SHOUT": "true"}
    )
    (app,) = runtime.apps
    assert app.settings.shout is True
    assert get_task_config("hello.greet", 1) is not None

    import test_hello_app

    await test_hello_app.test_greet()

    # Its RoutingDefaults migration applies cleanly against a real routing backend.
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'jobbers.db'}")
    try:
        await run_migrations(engine, features={"routing"})
        backend = SQLRoutingBackend(async_sessionmaker(engine, expire_on_commit=False))
        async with AppMigrator(sql_engine=engine, routing_backend=backend, routing_kind="sql") as migrator:
            await migrator.apply(app)
            assert (await migrator.status(app)).status == AppMigrationStatusKind.UP_TO_DATE
        assert (await backend.get_routing_config("hello.greet", 1)).queues == ["hello"]
        assert await backend.get_queues("default") == {"hello"}
    finally:
        await engine.dispose()
