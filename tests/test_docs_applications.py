"""The minimal example in docs/applications.md runs as written."""

import re
import sys
from pathlib import Path

import pytest

from jobbers.apps.loader import JobbersConfig, load_apps
from jobbers.registry import get_task_config, reset_registry

DOC = Path(__file__).resolve().parent.parent / "docs" / "applications.md"
EXAMPLE_RE = re.compile(r"<!-- example: (?P<file>[\w.]+) -->\s*```python\n(?P<code>.*?)```", re.DOTALL)


@pytest.fixture
def doc_examples(tmp_path, monkeypatch):
    examples = {m["file"]: m["code"] for m in EXAMPLE_RE.finditer(DOC.read_text(encoding="utf-8"))}
    assert set(examples) == {"hello_app.py", "test_hello_app.py"}
    for name, code in examples.items():
        (tmp_path / name).write_text(code, encoding="utf-8")
    monkeypatch.syspath_prepend(str(tmp_path))
    reset_registry()
    yield tmp_path
    reset_registry()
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
