import pytest

from jobbers import registry
from jobbers.apps import (
    AppCollisionError,
    AppDefinitionError,
    JobbersApp,
    get_installed_apps,
)
from jobbers.models.task_config import DeadLetterPolicy
from jobbers.registry import (
    TaskWrapper,
    get_router_config,
    get_task_config,
    register_router,
    register_task,
    reset_registry,
)


@pytest.fixture(autouse=True)
def _clean_registry():
    reset_registry()
    yield
    reset_registry()


def _make_app(name: str = "email") -> JobbersApp:
    app = JobbersApp(name=name, version="1.0.0")

    @app.task(name="send", version=1, max_retries=5, dead_letter_policy=DeadLetterPolicy.SAVE)
    async def send(to: str) -> str:  # pragma: no cover
        return to

    return app


# ── Definition / validation ─────────────────────────────────────────────────


@pytest.mark.parametrize("name", ["Email", "1email", "e-mail", "e.mail", "", "_email"])
def test_invalid_app_name_rejected(name: str) -> None:
    with pytest.raises(AppDefinitionError, match="Invalid app name"):
        JobbersApp(name=name, version="1.0")


@pytest.mark.parametrize("name", ["email", "csv", "my_app2"])
def test_valid_app_names(name: str) -> None:
    assert JobbersApp(name=name, version="1.0").name == name


def test_invalid_version_rejected() -> None:
    with pytest.raises(AppDefinitionError, match="invalid version"):
        JobbersApp(name="email", version="not a version")


def test_invalid_specifiers_rejected() -> None:
    with pytest.raises(AppDefinitionError, match="requires_jobbers"):
        JobbersApp(name="email", version="1.0", requires_jobbers="~~1")
    with pytest.raises(AppDefinitionError, match="requires_apps"):
        JobbersApp(name="email", version="1.0", requires_apps={"csv": "bogus!!"})
    with pytest.raises(AppDefinitionError, match="invalid required app name"):
        JobbersApp(name="email", version="1.0", requires_apps={"Bad": ">=1"})
    with pytest.raises(AppDefinitionError, match="cannot require itself"):
        JobbersApp(name="email", version="1.0", requires_apps={"email": ">=1"})


def test_specifiers_parsed() -> None:
    app = JobbersApp(name="email", version="1.2.0", requires_jobbers=">=0.0.1", requires_apps={"csv": ""})
    assert "0.0.1" in app.requires_jobbers
    assert "0.0.0" not in app.requires_jobbers
    assert "9.9" in app.requires_apps["csv"]


def test_invalid_task_name_rejected() -> None:
    app = JobbersApp(name="email", version="1.0")
    with pytest.raises(AppDefinitionError, match="invalid task name"):
        app.task(name="bad..name", version=1)


def test_duplicate_task_declaration_rejected() -> None:
    app = _make_app()

    async def other(to: str) -> None:  # pragma: no cover
        pass

    with pytest.raises(AppCollisionError, match="declared twice"):
        app.task(name="send", version=1)(other)


# ── Deferred registration ───────────────────────────────────────────────────


def test_declaring_tasks_registers_nothing() -> None:
    app = _make_app()
    assert list(registry.get_tasks()) == []
    assert not app.installed
    assert get_installed_apps() == {}
    assert [t.qualified_name for t in app.tasks] == ["email.send"]


def test_task_decorator_returns_namespaced_wrapper() -> None:
    app = JobbersApp(name="email", version="1.0")

    @app.task(name="send", version=2)
    async def send() -> None:  # pragma: no cover
        pass

    assert isinstance(send, TaskWrapper)
    node = send.node(queue="email")
    assert node._name == "email.send"
    assert node._version == 2


def test_install_registers_namespaced_tasks_with_options() -> None:
    app = _make_app()
    app.install()
    conf = get_task_config("email.send", 1)
    assert conf is not None
    assert conf.max_retries == 5
    assert conf.dead_letter_policy == DeadLetterPolicy.SAVE
    assert get_task_config("send", 1) is None
    assert app.installed
    assert get_installed_apps() == {"email": app}


def test_install_twice_is_idempotent(caplog: pytest.LogCaptureFixture) -> None:
    app = _make_app()
    app.install()
    app.install()
    assert list(registry.get_tasks()) == [("email.send", 1)]
    assert "Re-registering" not in caplog.text


def test_install_collides_with_other_app_of_same_name() -> None:
    _make_app().install()
    with pytest.raises(AppCollisionError, match="already installed"):
        _make_app().install()


def test_install_collides_with_legacy_task() -> None:
    @register_task(name="email.send", version=1)
    async def legacy() -> None:  # pragma: no cover
        pass

    app = _make_app()
    with pytest.raises(AppCollisionError, match="already registered"):
        app.install()
    assert not app.installed


def test_collision_leaves_registry_untouched() -> None:
    app = JobbersApp(name="email", version="1.0")

    @app.task(name="a", version=1)
    async def a() -> None:  # pragma: no cover
        pass

    @app.task(name="b", version=1)
    async def b() -> None:  # pragma: no cover
        pass

    @register_task(name="email.b", version=1)
    async def legacy() -> None:  # pragma: no cover
        pass

    with pytest.raises(AppCollisionError):
        app.install()
    assert get_task_config("email.a", 1) is None


def test_legacy_register_task_unchanged() -> None:
    @register_task(name="plain", version=1)
    async def plain() -> None:  # pragma: no cover
        pass

    assert get_task_config("plain", 1) is not None


# ── Lifecycle hooks ─────────────────────────────────────────────────────────


def test_hooks_bare_and_filtered() -> None:
    app = JobbersApp(name="email", version="1.0")

    @app.on_startup
    async def everywhere() -> None:  # pragma: no cover
        pass

    @app.on_startup(processes={"worker", "manager"})
    async def worker_only() -> None:  # pragma: no cover
        pass

    @app.on_shutdown(processes="worker")
    async def close() -> None:  # pragma: no cover
        pass

    assert app.startup_hooks("worker") == [everywhere, worker_only]
    assert app.startup_hooks("scheduler") == [everywhere]
    assert app.shutdown_hooks("worker") == [close]
    assert app.shutdown_hooks("cleaner") == []


def test_hook_unknown_process_rejected() -> None:
    app = JobbersApp(name="email", version="1.0")
    with pytest.raises(AppDefinitionError, match="unknown process"):
        app.on_startup(processes={"wroker"})


def test_unknown_task_option_rejected_at_declaration() -> None:
    app = JobbersApp(name="email", version="1.0")
    with pytest.raises(AppDefinitionError, match=r"unknown option\(s\) \['max_retires'\]"):
        app.task(name="b", version=1, max_retires=3)
    with pytest.raises(AppDefinitionError, match="unknown option"):
        app.task(name="b", version=1, warn_on_reregister=False)  # internal, not a task option


def test_all_register_task_options_accepted() -> None:
    import datetime as dt

    from jobbers.models.task_config import BackoffStrategy
    from jobbers.models.task_shutdown_policy import TaskShutdownPolicy

    app = JobbersApp(name="email", version="1.0")

    @app.task(
        name="send",
        version=1,
        max_concurrent=2,
        timeout=10,
        max_retries=1,
        retry_delay=5,
        max_retry_delay=60,
        expected_exceptions=(TimeoutError,),
        max_heartbeat_interval=dt.timedelta(minutes=1),
        backoff_strategy=BackoffStrategy.CONSTANT,
        dead_letter_policy=DeadLetterPolicy.SAVE,
        on_shutdown=TaskShutdownPolicy.CONTINUE,
    )
    async def send() -> None:  # pragma: no cover
        pass

    app.install()
    conf = get_task_config("email.send", 1)
    assert conf.timeout == 10
    assert conf.on_shutdown == TaskShutdownPolicy.CONTINUE


# ── Routers ─────────────────────────────────────────────────────────────────


def _routing_app(name: str = "email") -> JobbersApp:
    app = JobbersApp(name=name, version="1.0.0")

    @app.task(name="fast", version=1)
    async def fast() -> None:  # pragma: no cover
        pass

    @app.task(name="slow", version=1)
    async def slow() -> None:  # pragma: no cover
        pass

    @app.router(name="pick", version=1)
    def pick(results: dict) -> str:
        return "email.fast" if results.get("small") else "email.slow"

    return app


def test_router_decorator_returns_the_function_and_registers_nothing() -> None:
    app = JobbersApp(name="email", version="1.0")

    def pick(results: dict) -> None:
        return None

    assert app.router(name="pick", version=1)(pick) is pick
    assert [(r.qualified_name, r.version) for r in app.routers] == [("email.pick", 1)]
    assert list(registry.get_routers()) == []


def test_install_registers_namespaced_routers() -> None:
    app = _routing_app()
    app.install()
    conf = get_router_config("email.pick", 1)
    assert conf is not None
    assert conf.function({"small": True}) == "email.fast"
    assert get_router_config("pick", 1) is None


def test_install_twice_registers_routers_once(caplog: pytest.LogCaptureFixture) -> None:
    app = _routing_app()
    app.install()
    app.install()
    assert list(registry.get_routers()) == [("email.pick", 1)]
    assert "Re-registering" not in caplog.text


def test_async_router_rejected_at_declaration() -> None:
    app = JobbersApp(name="email", version="1.0")
    with pytest.raises(AppDefinitionError, match="plain 'def'"):

        @app.router(name="pick", version=1)
        async def pick(results: dict) -> None:  # pragma: no cover
            return None


@pytest.mark.parametrize("name", ["", "1pick", "pi-ck", "pick."])
def test_invalid_router_name_rejected(name: str) -> None:
    with pytest.raises(AppDefinitionError, match="invalid router name"):
        JobbersApp(name="email", version="1.0").router(name=name, version=1)


def test_duplicate_router_declaration_rejected() -> None:
    app = JobbersApp(name="email", version="1.0")
    app.router(name="pick", version=1)(lambda results: None)
    with pytest.raises(AppCollisionError, match="declared twice"):
        app.router(name="pick", version=1)(lambda results: None)


def test_router_collision_leaves_registry_untouched() -> None:
    @register_router(name="email.pick", version=1)
    def legacy(results: dict) -> None:  # pragma: no cover
        return None

    app = _routing_app()
    with pytest.raises(AppCollisionError, match="router 'email.pick' version 1 is already registered"):
        app.install()
    assert not app.installed
    assert get_task_config("email.fast", 1) is None
    assert get_router_config("email.pick", 1).function is legacy


def test_reset_registry_clears_app_routers() -> None:
    _routing_app().install()
    reset_registry()
    assert get_router_config("email.pick", 1) is None
    assert get_installed_apps() == {}


def test_dag_using_an_apps_router_passes_submit_validation() -> None:
    from jobbers.task_routes import _validate_dag_against_registry
    from jobbers.utils.mermaid_dag import parse_mermaid_dag

    app = _routing_app()

    @app.task(name="classify", version=1)
    async def classify() -> dict:  # pragma: no cover
        return {}

    app.install()
    roots = parse_mermaid_dag(
        """
        flowchart TD
            start((start)) -->|default| C[email.classify@1]
            C --> R{email.pick@1}
            R -->|default| F[email.fast@1]
            R -->|default| S[email.slow@1]
        """
    )
    (router_cb,) = roots[0]._router_callbacks
    assert router_cb.router.router == "email.pick"
    assert sorted(c.name for c in router_cb.router.candidates) == ["email.fast", "email.slow"]
    _validate_dag_against_registry(roots)


# ── reserved jobbers__ prefix ─────────────────────────────────────────────────


def test_app_name_with_reserved_prefix_rejected() -> None:
    with pytest.raises(AppDefinitionError, match="reserved 'jobbers__' prefix"):
        JobbersApp(name="jobbers__util", version="1.0")


def test_router_name_with_reserved_prefix_rejected() -> None:
    with pytest.raises(ValueError, match="reserved 'jobbers__' prefix"):
        register_router(name="jobbers__pick", version=1)


def test_bare_hooks_skip_migrate_and_named_ones_run_there() -> None:
    app = JobbersApp(name="email", version="1.0")

    @app.on_startup
    async def bare() -> None:  # pragma: no cover
        pass

    @app.on_startup(processes={"migrate"})
    async def prep() -> None:  # pragma: no cover
        pass

    assert app.startup_hooks("migrate") == [prep]
    assert app.startup_hooks("worker") == [bare]


# ── Sample DAGs ───────────────────────────────────────────────────────────────

_PICK_DAG = """
flowchart TD
    start((start)) -->|default| A["email.fast@1"]
    A --> R{"email.pick@1"}
    R -->|default| F["email.fast@1"]
    R -->|default| S["email.slow@1"]
"""


def test_sample_dags_accept_a_string_or_a_sample_dag() -> None:
    from jobbers.apps import SampleDag

    app = JobbersApp(
        name="email",
        version="1.0",
        sample_dags={"plain": _PICK_DAG, "described": SampleDag("ignored", _PICK_DAG, "Pick a speed")},
    )
    assert [(s.name, s.description) for s in app.sample_dags] == [
        ("plain", ""),
        ("described", "Pick a speed"),
    ]


def test_a_sample_dag_that_does_not_parse_is_refused_at_declaration() -> None:
    with pytest.raises(AppDefinitionError, match="sample DAG 'broken' does not parse"):
        JobbersApp(name="email", version="1.0", sample_dags={"broken": "flowchart TD\n    A -.-> B"})


@pytest.mark.parametrize(
    "node", ["A[email.fast@1]", "A['email.fast@1']", "A[email.fast(x=1)]", "A{email.pick@1}"]
)
def test_a_sample_dag_mermaid_cannot_draw_is_refused_at_declaration(node: str) -> None:
    dag = "flowchart TD\n    s((s)) -->|default| P[t]\n    P --> " + node + "\n"
    if node.startswith("A{"):  # a router needs a candidate
        dag += '    A --> F["email.fast@1"]\n'
    with pytest.raises(AppDefinitionError, match="sample DAG 'plain' cannot be drawn") as exc:
        JobbersApp(name="email", version="1.0", sample_dags={"plain": dag})
    assert str(exc.value).endswith(f": {node}")


@pytest.mark.parametrize("name", ["Has-Dash", "", "1st"])
def test_a_sample_dag_name_must_be_an_identifier(name: str) -> None:
    with pytest.raises(AppDefinitionError, match="invalid sample DAG name"):
        JobbersApp(name="email", version="1.0", sample_dags={name: _PICK_DAG})


def test_a_sample_dag_using_the_apps_own_tasks_and_routers_installs() -> None:
    app = JobbersApp(name="email", version="1.0", sample_dags={"pick": _PICK_DAG})
    _routing_app_tasks(app)
    app.install()
    assert get_router_config("email.pick", 1) is not None


def test_a_sample_dag_naming_an_unknown_task_installs_nothing() -> None:
    dag = 'flowchart TD\n    start((start)) -->|default| A["email.fast@1"]\n    A --> B["email.missing@2"]\n'
    app = JobbersApp(name="email", version="1.0", sample_dags={"bad": dag})
    _routing_app_tasks(app)
    with pytest.raises(AppDefinitionError, match=r"sample DAG 'bad' names task email\.missing@2"):
        app.install()
    assert get_task_config("email.fast", 1) is None
    assert not app.installed


def test_a_sample_dag_may_not_rely_on_a_task_from_an_app_it_does_not_require() -> None:
    other = JobbersApp(name="csv", version="1.0")

    @other.task(name="export", version=1)
    async def export() -> None:  # pragma: no cover
        pass

    other.install()
    dag = 'flowchart TD\n    start((start)) -->|default| E["csv.export@1"]\n    E --> S["email.fast@1"]\n'
    loose = JobbersApp(name="email", version="1.0", sample_dags={"demo": dag})
    _routing_app_tasks(loose)
    with pytest.raises(AppDefinitionError, match=r"names task csv\.export@1"):
        loose.install()

    reset_registry()
    other.install()
    strict = JobbersApp(name="email", version="1.0", requires_apps={"csv": ">=1"}, sample_dags={"demo": dag})
    _routing_app_tasks(strict)
    strict.install()


_QUEUES_DAG = """
flowchart TD
    start((start)) -->|quick| A["email.fast@1"]
    A --> R{"email.pick@1(slow_queue=$slow)"}
    R -->|quick| F["email.fast@1"]
    R -->|slow| S["email.slow@1"]
"""


def _queues_app(diagram: str = _QUEUES_DAG, **queues: object) -> JobbersApp:
    from jobbers.apps import SampleDag, SampleQueue

    described = queues or {"slow": SampleQueue("Big sends", max_concurrent=2)}
    return JobbersApp(
        name="email", version="1.0", sample_dags={"pick": SampleDag("pick", diagram, queues=described)}
    )


def test_a_sample_dag_fills_in_the_queues_it_describes() -> None:
    (sample,) = _queues_app().sample_dags
    assert sample.queue_names() == ["quick", "slow"]
    assert "slow_queue=slow)" in sample.fill()
    filled = sample.fill({"slow": "night"})
    assert "slow_queue=night)" in filled
    assert "R -->|night| S" in filled


def test_a_sample_queue_suggests_a_whole_queue_config() -> None:
    (sample,) = _queues_app().sample_dags
    config = sample.queues["slow"].suggested_config("slow")
    assert (config.name, config.max_concurrent, config.is_rate_limited()) == ("slow", 2, False)


def test_a_sample_dag_whose_queues_do_not_match_its_diagram_is_refused() -> None:
    from jobbers.apps import SampleQueue

    slow = SampleQueue("Big sends")
    with pytest.raises(AppDefinitionError, match="could not replace: extra"):
        _queues_app(slow=slow, extra=slow)
    with pytest.raises(AppDefinitionError, match=r"does not describe: \$slwo"):
        _queues_app(_QUEUES_DAG.replace("$slow", "$slwo"))
    with pytest.raises(AppDefinitionError, match="must be described by a SampleQueue"):
        _queues_app(slow="Big sends")
    with pytest.raises(AppDefinitionError, match="'slow' suggests an invalid config"):
        _queues_app(slow=SampleQueue("Big sends", rate_numerator=5))


def _routing_app_tasks(app: JobbersApp) -> None:
    @app.task(name="fast", version=1)
    async def fast() -> None:  # pragma: no cover
        pass

    @app.task(name="slow", version=1)
    async def slow() -> None:  # pragma: no cover
        pass

    @app.router(name="pick", version=1)
    def pick(results: dict) -> str:  # pragma: no cover
        return "email.fast"
