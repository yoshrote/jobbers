# Jobbers applications

An **application** ("app") packages task and router functions so that DAG authors can use
them: the tasks and routers themselves, typed settings, versioned migrations for the app's
own state, and startup/shutdown hooks. An app can live in your repository or be published as a pip
package. A deployment chooses which apps to load at startup.

An app defines no queues, roles or routing. Queues belong to the deployment: an operator
creates them (`PUT /queues/{name}`), and whoever submits a task names its queue, on a DAG
edge (`-->|queue|`), in `submit(queue=...)`, or through a router.

This guide covers writing an app, packaging it, configuring a deployment to load it,
applying its migrations, and testing it.

- [Minimal example](#minimal-example)
- [The app object](#the-app-object)
- [Tasks and namespacing](#tasks-and-namespacing)
- [Routers](#routers)
- [Settings](#settings)
- [Migrations](#migrations)
- [Lifecycle hooks](#lifecycle-hooks)
- [Packaging](#packaging)
- [Loading apps at startup](#loading-apps-at-startup)
- [Deploying: `jobbers_migrate` and the schema check](#deploying-jobbers_migrate-and-the-schema-check)
- [Inspecting loaded apps](#inspecting-loaded-apps)
- [Testing apps](#testing-apps)

## Minimal example

<!-- example: hello_app.py -->
```python
# hello_app.py
from typing import Annotated

from jobbers.apps import AppSettings, JobbersApp
from jobbers.utils.di import Depends


class HelloSettings(AppSettings):
    greeting: str = "Hello"
    shout: bool = False


app = JobbersApp(
    name="hello",
    version="1.0.0",
    requires_jobbers=">=0.0.1",
    settings=HelloSettings,
)


@app.task(name="greet", version=1, max_retries=0)
async def greet(name: str, *, settings: Annotated[HelloSettings, Depends(app.settings_dependency)]) -> dict:
    text = f"{settings.greeting}, {name}!"
    return {"text": text.upper() if settings.shout else text}
```

Run it:

```bash
JOBBERS_APP_HELLO__SHOUT=true jobbers_worker --app hello_app:app
jobbers_manager --app hello_app:app
```

and submit `{"name": "hello.greet", "version": 1, "queue": "default", "parameters": {"name": "Ada"}}`
to `POST /submit-task`. The task is registered as `hello.greet` and runs on the queue the
submission names; `default` always exists. In a DAG it runs on the queue its edge names:
`start((start)) -->|default| G[hello.greet]`.

A unit test for it:

<!-- example: test_hello_app.py -->
```python
# test_hello_app.py
from hello_app import HelloSettings, greet


async def test_greet() -> None:
    result = await greet(name="Ada", settings=HelloSettings(shout=True))
    assert result == {"text": "HELLO, ADA!"}
```

## The app object

```python
JobbersApp(
    name="email",                 # [a-z][a-z0-9_]*, unique per deployment; the task and router namespace
    version="1.0.0",              # the app's release version (PEP 440)
    requires_jobbers=">=0.1",     # optional version specifier, checked at load
    requires_apps={"csv": ">=1"}, # optional: other apps this one needs loaded
    settings=EmailSettings,       # optional AppSettings subclass
    migrations=[...],             # optional, forward-only, ordered by id
    migration_engine=None,        # optional: name of a settings field holding a DB URL
    description="Send email over SMTP",
)
```

Declaring an app registers nothing. Its tasks and routers only go into the registry when
the app is **installed**, which the loader does for each app the deployment configures.
Importing an app's package therefore has no side effects. An unused app's tasks are not
live, and two apps can't clash just by being installed in the same environment.

## Tasks and namespacing

`@app.task(name=..., version=..., **options)` takes the same options as
`@register_task` (`max_retries`, `retry_delay`, `expected_exceptions`, `dead_letter_policy`,
`on_shutdown`, and the rest; see the [task definition reference](task-definition-reference.md)).
The task is registered as **`<app name>.<task name>`**, for example `email.send`.

- Dotted names work everywhere task names do, including [Mermaid DAG labels](mermaid-dag-spec.md):
  `start((start)) -->|email| A["email.send@1(to=ops@example.com)"]`. The queue is the edge
  label, as for any task.
- The decorator returns the usual `TaskWrapper`, already bound to the namespaced name, so
  `send.submit(queue="email", ...)` and `send.node(...)` work once the app is loaded.
- An app never says which queue its tasks run on. The deployment owns its queues, and
  whoever submits a task names one: a DAG edge, `submit(queue=...)`, or a router's choice.
  Document the queues your tasks expect (for example, "run `send` on a rate-limited
  queue") so operators can create them.
- If a task name and version is already registered to a different function, by another
  app or by a legacy `@register_task` module, loading fails and registers nothing from
  that app.

## Routers

`@app.router(name=..., version=...)` packages a [router](mermaid-dag-spec.md#router-nodes)
the same way: it is registered as **`<app name>.<router name>`** when the app is installed,
and a DAG names it in a rhombus node. (This example is a made-up `sms` app.)

```python
from jobbers.models.router import RouteTo


@app.router(name="pick_provider", version=1)
def pick_provider(results: dict, *, bulk_queue: str, bulk_threshold: int = 100) -> str | RouteTo | None:
    if not results["recipients"]:
        return None                                  # end this path
    if len(results["recipients"]) >= bulk_threshold:
        return RouteTo("sms.send_bulk", queue=bulk_queue)
    return "sms.send"
```

```mermaid
flowchart TD
    start((start)) -->|default| P["sms.prepare@1"]
    P --> R{"sms.pick_provider@1(bulk_queue=sms_bulk, bulk_threshold=50)"}
    R -->|sms| S["sms.send@1"]
    R -->|sms_bulk| B["sms.send_bulk@1"]
```

- The rules are the ones for `@register_router`: a plain `def` that does no I/O (an
  `async def` is rejected when the app is declared), returning one of the node's
  candidates by name, a `RouteTo` selector over them, or `None`.
- The router chooses among the candidates the DAG gives it; the DAG author decides which
  queue each candidate runs on, on its edge. So don't write a queue name in the function:
  select by task name alone, or, to select by queue, take the queue as a parameter as
  `bulk_queue` does here. A name written in the function matches no candidate, and halts the
  run, in any DAG that calls its queue something else.
- The decorator returns the function unchanged, so a unit test can call it directly.
- A router name and version already registered to a different function fails the load,
  as for tasks, and registers nothing from that app.

## Sample DAGs

An app can ship example DAGs showing how its tasks and routers are meant to fit together.
`GET /apps/{name}` and the Apps page show them, and Jobbers never submits or schedules one.

A sample is also a template for its queues. The app can't know which queues a deployment
has, but its author knows how the work is best divided: describe each queue with a
`SampleQueue`, and whoever uses the sample picks one of their own for it.

```python
from jobbers.apps import JobbersApp, SampleDag, SampleQueue

BULK_OR_SINGLE = """
flowchart TD
    start((start)) -->|sms| P["sms.prepare@1"]
    P --> R{"sms.pick_provider@1(bulk_queue=$sms_bulk, bulk_threshold=50)"}
    R -->|sms| S["sms.send@1"]
    R -->|sms_bulk| B["sms.send_bulk@1"]
"""

app = JobbersApp(
    name="sms",
    version="1.0.0",
    sample_dags={
        "bulk_or_single": SampleDag(
            name="bulk_or_single",
            description="Send to one recipient, or to many through the bulk provider.",
            diagram=BULK_OR_SINGLE,
            queues={
                "sms": SampleQueue("One short API call per task.", max_concurrent=20),
                "sms_bulk": SampleQueue(
                    "Slow batches. Keep it apart from sms so they don't hold up single sends.",
                    max_concurrent=2,
                ),
            },
        ),
        "just_send": 'flowchart TD\n    start((start)) -->|sms| S["sms.send@1"]\n',
    },
)
```

- Put node labels in double quotes (`S["sms.send@1"]`). Declaring the app fails if a label
  containing `@` or parentheses isn't, because mermaid can't draw it.
- A value is a mermaid string, or a `SampleDag` to add a description. Names match
  `[a-z][a-z0-9_]*`.
- Each diagram must parse when the app is declared, and may name only the app's own tasks
  and routers and those of the apps in its `requires_apps`: installing the app checks
  that, before registering anything. Nothing else is sure to be loaded beside it.
- A `SampleQueue` is a purpose and, optionally, the [queue config](queue-operations.md) you
  suggest: `max_concurrent` (10 if you don't say), `rate_numerator`, `rate_denominator`,
  `rate_period` and `priority`. It is advice: Jobbers creates no queue from it.
- A task or router parameter refers to a described queue as `$name`, as `bulk_queue` does
  above, so it changes together with the edge label. The `$name` must be the whole value
  (`'Costs $5'` is only text), and one inside a base64 `~` value is not seen.
- Descriptions are optional, and a queue without one can still be replaced. Declaring the app
  fails if it describes a queue no edge label names, or if a `$name` has no description.
- An unlabelled edge means the `default` queue. If a sample has any, `default` can't be
  replaced in it; label those edges `|default|` if its user should be able to.

To use a sample, choose the queues on the Apps page and press **Open in Submit DAG**, or ask
the API for the filled-in diagram and pass that to `POST /submit-dag` or `POST /cron-dags`:

```bash
curl -X POST localhost:8000/apps/sms/sample-dags/bulk_or_single/fill \
  -H 'content-type: application/json' -d '{"queues": {"sms_bulk": "night_batch"}}'
```

A queue left out keeps the sample's name. Two of a sample's queues can share one of yours, unless
that leaves a router with two candidates it can't tell apart, which is an error. The queues
must exist, and be in a role some worker runs, by the time the DAG is submitted.

## Settings

Subclass `AppSettings`, a plain pydantic model that rejects unknown keys. Each field's
value is layered, lowest priority first:

1. the field's default
2. `app_settings.<app>.<field>` in the [config file](#loading-apps-at-startup)
3. the environment variable **`JOBBERS_APP_<APP>__<FIELD>`**, upper-cased, for example
   `JOBBERS_APP_EMAIL__SMTP_HOST`. List, dict, set, tuple and nested-model fields are
   JSON (`JOBBERS_APP_CSV__ALLOWED_TABLES='["widgets"]'`). Scalars are plain strings that
   pydantic coerces (`"587"` → `587`, `"true"` → `True`).

```python
from jobbers.apps import AppSettings, SecretStr, setting


class EmailSettings(AppSettings):
    smtp_host: str                                         # required
    smtp_port: int = 587
    password: SecretStr | None = None                      # secret: always deploy-only, always redacted
    pool_size: int = setting(4, restart_required=True)     # read once by a startup hook
    relay_token: str = setting("", deploy_only=True)       # never overridable at runtime
```

- **`deploy_only`**: the value can only come from the deploy tier (defaults, config file,
  env), never from a runtime override. `SecretStr` fields are always deploy-only.
- **`restart_required`**: the value is read once, for example by an `on_startup` hook that
  builds a connection pool, so a change takes effect only after a restart.
- Settings are validated when the app loads. A failure lists **every** missing or invalid
  field, each with the env var that sets it, and the process doesn't start:

  ```text
  Invalid settings for app 'email':
    - smtp_host: required (set JOBBERS_APP_EMAIL__SMTP_HOST or app_settings.email.smtp_host)
  ```

- Tasks receive settings through dependency injection:
  `settings: Annotated[EmailSettings, Depends(app.settings_dependency)]`. Outside a task,
  `app.settings` returns the same instance.
- Values the API should not show stay out of it. `GET /apps/{name}` shows a setting's value
  only when the field is neither secret nor `deploy_only`, and never for the field
  `migration_engine` names; any other set value is shown as `"**********"`. Type URLs,
  passwords and tokens as `SecretStr` anyway, so they are also masked in logs and reprs.

## Migrations

Migrations give an app's state a version. Each one has an `id` that is unique within the
app and **never reused**, a `name`, and a `target`. They run forward only, in id order.

| Class | Target | `up` receives |
| --- | --- | --- |
| `SQLMigration(id, name, up=...)` | `sql` | A sync callable gets a SQLAlchemy `Connection` (for `MetaData`/`Table` DDL). An `async` callable gets the `AsyncConnection`. It runs in one transaction with the ledger write. |
| `RedisMigration(id, name, up=...)` | `redis` | `async up(client)` gets the Redis client, for example to create a RediSearch index. |

```python
from sqlalchemy import Column, Integer, MetaData, Numeric, String, Table

from jobbers.apps.migrations import SQLMigration, create_table

meta = MetaData()
widgets = Table(
    "widgets", meta,
    Column("id", Integer, primary_key=True),
    Column("sku", String, unique=True),
    Column("price", Numeric(10, 2)),
)

migrations = [
    SQLMigration(1, "create widgets", up=create_table(widgets)),
    SQLMigration(2, "index skus", up=lambda conn: conn.exec_driver_sql("CREATE INDEX ix_sku ON widgets (sku)")),
]
```

- **Expected vs applied.** `app.schema_version` is the highest migration id: the schema
  version this code expects. The **ledger** records what has been applied, and it lives in
  the store the migration changed, so it moves with the data:
  - SQL: table `jobbers_app_migrations` on the migration's engine
  - Redis: hash `jobbers:app_migrations:<app>`
- **Which database.** SQL migrations run on the Jobbers `SQL_PATH` engine by default. If
  your app's data belongs in another database, add a settings field with its URL and pass
  `migration_engine="database_url"`. The migrations, and their ledger, then use that
  database. An app whose `migration_engine` field is unset refuses to load: there is no
  fallback to the Jobbers database, which would put the ledger there and apply every
  migration again once the URL is set.
- **Optional migrations.** `SQLMigration(1, "example table", up=..., when="install_example")` is
  part of the app only where the `bool` setting `when` names is on. Elsewhere nothing expects it
  or applies it. Turning the setting off later undoes nothing. `RedisMigration` takes it too.
- **Edited migrations.** The ledger stores a checksum of each migration's id, name and
  what its `up` does: its source, plus the data it captures (strings, numbers, and tables
  as their `CREATE TABLE` DDL, so a column added to a `create_table(widgets)` migration
  counts as an edit). Functions it calls are left out, so a library upgrade does not. Changing a migration after it has been applied logs a warning and shows
  `checksum_mismatch` in the API. Don't edit an applied migration; add a new one.
- **Concurrency.** Applying takes a lock first: a Postgres advisory lock, SQLite
  `BEGIN IMMEDIATE`, or Redis `SET NX` with a TTL. Two deploy jobs racing each other apply
  every migration exactly once.

## Lifecycle hooks

```python
pool = None


@app.on_startup(processes={"worker", "manager"})
async def open_pool() -> None:
    global pool
    pool = await create_pool(app.settings.database_url)


@app.on_shutdown(processes={"worker", "manager"})
async def close_pool() -> None:
    await pool.close()
```

Hooks are `async` functions that take no arguments. Used bare (`@app.on_startup`), a hook
runs in every process that runs the app (`manager`, `worker`, `scheduler`, `cleaner`) but
not in `jobbers_migrate`: that is the process that creates the app's state, so a hook that
reads it would fail before the migration that creates it ran. Filter with `processes=`, a
subset of those four and `migrate`. A hook that names `migrate` runs there before the
migrations are applied, for setup a migration needs. Startup hooks run in dependency order, after the
schema check. Shutdown hooks run in reverse order. If a startup hook fails, the apps that
already started are shut down and the process exits.

## Packaging

Publish an app by exposing it in the `jobbers.apps` entry-point group:

```toml
# pyproject.toml of your package
[project]
name = "jobbers-sms"
dependencies = ["jobbers>=0.1", "httpx"]

[project.entry-points."jobbers.apps"]
sms = "jobbers_sms:app"
```

After `pip install jobbers-sms`, a deployment loads it by name: `--app sms`. Entry-point
names are app names, so they are unique per deployment: Jobbers' own reference apps take
theirs (see [Reference apps](#reference-apps)). Declare
compatibility on the app itself. `requires_jobbers` is checked against the installed
Jobbers. `requires_apps` makes loading fail with a clear error if a required app isn't
loaded, or is loaded at the wrong version. Apps are installed and started in dependency
order, and a dependency cycle is an error.

## Loading apps at startup

Every runner (`jobbers_manager`, `jobbers_worker`, `jobbers_scheduler`, `jobbers_cleaner`,
`jobbers_migrate`) resolves the same app list. The first of these that is set wins:

1. `--app NAME_OR_REF`, repeatable: `--app email --app my_pkg.apps:app`
2. `JOBBERS_APPS=email,csv`
3. the `apps:` list in the file named by `JOBBERS_CONFIG` (JSON, or YAML with PyYAML)

A reference is an entry-point name (`email`) or an explicit `module.path:attr`, for apps
that aren't published as packages.

A worker given no apps and no task module refuses to start, since it would drop every task
it popped as an unknown task type. The other processes start with no apps.

```yaml
# /etc/jobbers.yaml  (JOBBERS_CONFIG=/etc/jobbers.yaml)
apps:
  - email
  - name: csv
    ref: my_company.csv_app:app     # an explicit ref beats the entry point, even for --app csv
app_settings:
  email:
    smtp_host: smtp.example.com
    default_from: noreply@example.com
    # the password comes from the environment: JOBBERS_APP_EMAIL__PASSWORD
schema_check: strict                 # strict | warn | off
```

The old single-module form still works: `jobbers_worker my_tasks` imports `my_tasks`, as
before, alongside any apps. The positional module is now optional.

## Deploying: `jobbers_migrate` and the schema check

Apply migrations from a deploy job, before rolling out new workers:

```bash
jobbers_migrate --app email --app csv            # core tables, then app migrations in dependency order
jobbers_migrate --app email --app csv --status   # what's applied and what's pending; changes nothing;
                                                 #   exits 1 if any app is pending or unknown
jobbers_migrate --app email --app csv --dry-run  # what would be applied; changes nothing
```

```text
APP    EXPECTED  APPLIED  PENDING  STATUS
csv    2         1        2        pending
email  1         1        -        up_to_date
```

Every other process checks at startup that each app's ledger has all the migrations its
code expects. The mode comes from `JOBBERS_SCHEMA_CHECK`, or `schema_check:` in the config
file; the env var wins:

| Mode | Pending migrations, or ledger unreadable | Ledger ahead of the code |
| --- | --- | --- |
| `strict` (default) | Refuse to start. The error names the app, the missing ids and `jobbers_migrate --app <name>`. | Warning |
| `warn` | Log the same problem, and keep running | Warning |
| `off` | Not checked | Not checked |

"Ahead" means the ledger has ids the running code doesn't declare. This is expected
during a rollback to an older release.

`--status` works as a deploy gate (`jobbers_migrate --app email --status && deploy`): it
exits 1 when any app is pending or unknown, the strict check's rule (a ledger ahead of the
code, as during a rollback, passes). An unreadable ledger shows `?` under
APPLIED, with the error below the table.

## Reference apps

Jobbers ships apps under `jobbers/contrib/`, loaded by name like any packaged app, with
their dependencies in an extra of the same name:

| App | Install | What it does |
| --- | --- | --- |
| `email` | `pip install "jobbers[email]"` | `email.send`: send email over SMTP, retrying deferrals. See [the email app](email-app.md). |
| `csv` | `pip install "jobbers[csv]"` | `csv.export` and `csv.import`: write a database table to a CSV file on local disk or an object store, and load one into a table. See [the csv app](csv-app.md). |

## Inspecting loaded apps

The Manager exposes what it loaded:

- `GET /apps` returns, for each app: version, ref, tasks, routers, expected and applied schema
  version, `migration_status` (`up_to_date`, `pending`, `ahead` or `unknown`), and whether
  it has settings.
- `GET /apps/{name}` adds every migration with its state, `applied_at` and
  `checksum_mismatch`; ledger entries the code doesn't know; the settings JSON Schema; and
  each setting's effective value, its source (`default`, `config` or `env`) and its env var;
  and the app's sample DAGs with the queues each uses. Secret and deploy-only values are redacted.
- The admin UI's **Apps** page shows the same, read-only: each app's tasks, routers,
  migration status (with the `jobbers_migrate` command when something is pending), settings,
  and its sample DAGs drawn as diagrams, each with a choice of queue for every one it names
  and a button that opens it in Submit DAG. A queue you don't have yet links to the new-queue
  form, filled in with the author's suggested config.

## Testing apps

- **Unit tests** call the task function directly and pass settings in, as in the
  [minimal example](#minimal-example).
- **Through the task pipeline**, replace the settings provider with `dependency_overrides`:

  ```python
  from jobbers.utils.di import dependency_overrides
  from hello_app import HelloSettings, app, greet

  async def test_greet_through_worker() -> None:
      app.install()
      with dependency_overrides({app.settings_dependency: lambda: HelloSettings(greeting="Hi")}):
          await greet.submit(queue="default", name="Ada")
  ```

  To build settings the way a deployment would, call
  `app.configure_settings({...config values...}, environ={...})`.
- **Migrations** can be tested against real stores without a deployment:

  ```python
  from sqlalchemy.ext.asyncio import create_async_engine
  from jobbers.apps.migrations import AppMigrator

  async def test_migrations(tmp_path) -> None:
      engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'test.db'}")
      async with AppMigrator(sql_engine=engine) as migrator:
          await migrator.apply(my_app)
          assert (await migrator.status(my_app)).status == "up_to_date"
      await engine.dispose()
  ```

  For Redis migrations, pass `redis=` a client on a real Redis (a local or CI container),
  as Jobbers' own suite does. fakeredis needs its Lua extra (`fakeredis[lua]`) for the
  ledger's lock, and on RESP3 does not return the reply shapes redis-py 8 expects, so it
  can pass where a real Redis would fail.
- Call `jobbers.registry.reset_registry()` between tests that install apps. It resets both
  registered tasks and installed apps.
