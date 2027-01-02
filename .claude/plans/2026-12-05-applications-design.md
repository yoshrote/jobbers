# Jobbers Applications — Design Proposal & Implementation Plan

Status: **Phase A built** on `plan/applications`, rebuilt on `main` after decision-nodes (see
§13). Apps package tasks and routers only; they define no queues, roles or routing.

## 1. Problem

Today a deployment extends Jobbers by pointing the Manager and Worker at a single
Python module (`jobbers_worker my_tasks`, `jobbers_manager my_tasks`) whose import
side-effect calls `@register_task`. That works for one team's private tasks, but it
gives no structure for anything that needs to travel with those tasks:

- **Settings** — e.g. SMTP host/credentials for an email task. Each task author
  invents their own env-var reading, with no validation, no redaction, and no way for
  an operator to see what is configured.
- **State / schema** — a task that writes to `widgets` needs that table to exist. The
  only migration mechanism (`jobbers/migrations/runner.py`) is
  `metadata.create_all` over Jobbers' own tables; there is no ledger of *which*
  migrations have run, so nothing can tell a worker "you are running code that expects
  schema v3 but the DB is at v2".
- **Routers** — a DAG author who wants to reuse a shared routing decision has to copy
  the router into their own task module. (An earlier draft also had apps seed their own
  queues and task routing; that was dropped, see §13.)
- **Composition / sharing** — two task modules can't declare a dependency on each
  other or on a Jobbers version, and there is no packaging convention that would let a
  third party publish `pip install jobbers-email`.

## 2. Current state (what we build on)

| Concern | Where | Notes |
| --- | --- | --- |
| Task registration | `jobbers/registry.py` | Global `_task_function_map[(name, version)]`, populated at import time by `@register_task`. |
| Loading user code | `runners/manager_proc.py:20`, `runners/worker_proc.py:139` | Duplicated `_load_task_module`; one positional module arg. Scheduler/Cleaner load nothing. |
| DI | `jobbers/utils/di.py` | `Annotated[T, Depends(fn)]`, sync/async generators, `dependency_overrides()` for tests. |
| SQL schema | `jobbers/migrations/schema.py`, `runner.py` | `TABLE_GROUPS` + `create_all`; `needed_sql_features()` in `db.py`. No versions. |
| Redis schema | `adapters/redis_json/_helpers.py` | `_get/_set_schema_version` per adapter (`schema_version:dlq_json`, …). |
| DAG grammar | `utils/mermaid_dag.py:183` | `_LABEL_RE` name = `[a-zA-Z_][a-zA-Z0-9_]*` — **no dots**. |
| Param validation | `models/task.py:126` | Shallow `isinstance` on type hints. |
| Version | `jobbers/__init__.py` | `__version__ = "0.0.1"`. `packaging` is a build dep only. |

## 3. Goals / non-goals

**Goals**

1. A first-class **Application** unit: tasks + routers + settings schema + migrations
   for the app's own state + lifecycle hooks + compatibility metadata, distributable as
   a pip package. Its job is to make task and router functions available to DAG authors.
   It defines no queues, roles or routing.
2. **Startup configuration** that says which apps to load, in every process.
3. **Versioned, per-app migrations** with a ledger, and a startup check comparing the
   app's *expected* schema version to what has been *applied*.
4. Two reference apps: **email** (SMTP send) and **csv** (generic table ↔ CSV
   import/export, with an example `widgets` model).
5. An **Apps page** in the admin UI: loaded apps, versions, migration status, and
   editing settings at runtime wherever the settings store can be written to.
6. Full backward compatibility: `jobbers_worker my_tasks` keeps working unchanged.

**Non-goals (v1)**

- Hot-loading/unloading apps without restarting a process.
- App-provided frontend pages. Our own Apps page renders every app from metadata.
  Apps can't ship their own UI code.
- Running migrations from the UI. Migrations are applied by a deploy job
  (`jobbers_migrate`). The page shows status and the command to run.
- Sandboxing untrusted app code — an app is trusted Python, same as a task module today.
- Replacing Jobbers' core `create_all` with the new ledger (proposed as a follow-up, §9).

## 4. The Application object

```python
# jobbers_email/__init__.py
from jobbers.apps import JobbersApp, AppSettings, SecretStr

class EmailSettings(AppSettings):
    smtp_host: str
    smtp_port: int = 587
    username: str | None = None
    password: SecretStr | None = None
    security: Literal["starttls", "tls", "none"] = "starttls"
    default_from: str
    timeout_seconds: float = 30.0

app = JobbersApp(
    name="email",                       # namespace; tasks become "email.<name>"
    version="1.0.0",                    # app release version (PEP 440)
    requires_jobbers=">=0.1",           # specifier checked at load
    requires_apps={},                   # {"csv": ">=1.0"}
    settings=EmailSettings,
)

@app.task(name="send", version=1, max_retries=5, retry_delay=30,
          expected_exceptions=(TransientSMTPError,))
async def send(to: list[str], subject: str, text_body: str | None = None,
               html_body: str | None = None, *,
               settings: Annotated[EmailSettings, Depends(app.settings_dependency)]):
    ...
```

Key decisions:

- **Deferred registration.** `@app.task` records the task on the app object; nothing
  touches the global registry until the loader calls `app.install()`. This is what
  makes "load only the apps in config" possible — importing a package no longer means
  its tasks are live. `@register_task` is unchanged for legacy modules.
- **Namespacing.** App tasks are registered as `"{app.name}.{task}"`. Requires
  extending `_LABEL_RE` to accept dotted names (ticket A1). App names are
  `[a-z][a-z0-9_]*`, unique per deployment; collision is a startup error.
- **Lifecycle hooks.** `@app.on_startup` / `@app.on_shutdown`, async, optionally
  filtered by process (`processes={"worker", "manager"}`). Used for connection pools
  (e.g. the csv app's target engine).
- **Optional API router.** `app.router: APIRouter | None`, mounted by the Manager at
  `/apps/{name}/`. Ticket C5; not required by the reference apps.

## 5. Discovery & startup configuration

**Discovery** — two ways to reference an app:

1. Entry-point name from the `jobbers.apps` group (the ecosystem path):

   ```toml
   [project.entry-points."jobbers.apps"]
   email = "jobbers_email:app"
   ```

2. Explicit `module.path:attr` (local / unpublished apps).

**Which apps to load** — resolved once per process, highest priority first:

1. CLI: `--app email --app csv` (repeatable) on every runner, incl. `jobbers_migrate`.
2. Env: `JOBBERS_APPS=email,csv`.
3. Config file: `JOBBERS_CONFIG=/etc/jobbers.yaml` (reuses the existing JSON/YAML
   loading pattern from `StaticRoutingBackend.from_file`):

   ```yaml
   apps:
     - email
     - name: csv
       ref: jobbers.contrib.csv:app   # optional explicit ref
   app_settings:
     email:
       smtp_host: smtp.example.com
       default_from: noreply@example.com
       # password comes from env: JOBBERS_APP_EMAIL__PASSWORD
   schema_check: strict   # strict | warn | off
   ```

The legacy positional `task_module` becomes optional and is loaded *in addition* to
apps. All four runners load apps (Scheduler/Cleaner need it for hooks and the
schema check, even if they never execute tasks). The duplicated `_load_task_module`
moves into `jobbers/apps/loader.py`.

**Load sequence** (`jobbers.apps.loader.load_apps(refs, config)`):

1. Resolve refs → `JobbersApp` objects.
2. Check `requires_jobbers` against `jobbers.__version__` (add `packaging` as a runtime dep).
3. Check `requires_apps`; topologically sort by dependency; fail on missing/cycle.
4. Build each app's settings (see §6); fail fast on validation error, listing *all*
   missing fields with their env-var names.
5. Schema check against the ledger (see §7).
6. `app.install()` → register tasks into the global registry.
7. Run `on_startup` hooks in dependency order (shutdown in reverse).

## 6. Settings

Two tiers, because "SMTP password" and "default batch size" have different owners:

| Tier | Source | Mutable at runtime? | v1? |
| --- | --- | --- | --- |
| **Deploy settings** | Defaults ← config file `app_settings.<app>` ← env `JOBBERS_APP_<APP>__<FIELD>` | No (restart) | Yes |
| **Operational overrides** | Stored via a new `AppSettingsStoreProtocol`, edited via the Apps page / `PUT /apps/{name}/settings` | Yes, picked up via a refresh tag like routing's | Phase C (the Apps page needs it) |

Effective value = defaults ← config file ← env ← operational override.

- `AppSettings` is a plain pydantic `BaseModel` subclass with **hand-rolled** env
  parsing: `JOBBERS_APP_<APP>__<FIELD>`, JSON-decoded for list and dict fields.
  No `pydantic-settings` for now.
- Per-field metadata via `Field(json_schema_extra=...)`:
  - `deploy_only`: always true for `SecretStr`. Overrides can never set these
    fields, so secrets never land in Redis or SQL.
  - `restart_required`: for values read once by an `on_startup` hook, such as the
    csv app's `database_url` building an engine. An override is stored, but it
    only takes effect when the process restarts. The UI says so.
- Tasks receive settings through the existing DI:
  `settings: Annotated[EmailSettings, Depends(app.settings_dependency)]`.
  Tests override with `dependency_overrides()` — no new test machinery needed.
- **Store backends** follow the adapter conventions: `SQLAppSettingsStore`,
  `RedisAppSettingsStore`, `RedisJSONAppSettingsStore`, `StaticAppSettingsStore`.
  Selected by `APP_SETTINGS_BACKEND`, which defaults to the `ROUTING_BACKEND` value,
  so a static-routing deployment gets read-only settings automatically. Static
  raises a `ReadOnly` error on writes, the same way `StaticRoutingBackend` does.
- **Propagation:** a write bumps a per-app refresh tag and publishes on
  `app-settings-refresh:{app}`, mirroring `queue-config-refresh:{role}`. Workers
  drop their cached effective settings. New task executions see the new values.
  Tasks already running keep the values they started with.

### 6.1 API surface

- `GET /apps` returns, for each app: name, version, ref, task names,
  `schema_version` expected and applied, `migration_status`
  (`up_to_date | pending | ahead | unknown`) and `settings_editable`.
- `GET /apps/{name}` adds the full migration list (id, name, target, applied_at,
  checksum_mismatch) and the settings:
  - `settings_schema`: from pydantic's `model_json_schema()`, including the
    `deploy_only` and `restart_required` extras. The UI builds its form from this.
  - `settings`: each field's effective value, with secrets redacted, and its
    `source` (`default | config | env | override`). For env-sourced fields it also
    gives the env var name.
- `PUT /apps/{name}/settings` takes `{"overrides": {field: value | null}}`. A `null`
  removes that override. The values are validated against the model merged with
  the deploy tier. Errors come back as a 422 listing each bad field. Writing a
  `deploy_only` field is also a 422. The static store returns 405.

## 7. Migrations & the ledger

### 7.1 Migration model

```python
class Migration(Protocol):
    id: int            # monotonically increasing within an app, never reused
    name: str
    target: str        # "sql" | "redis"
    async def up(self, ctx: MigrationContext) -> None: ...
```

Built-ins:

- `SQLMigration(id, name, up=callable(conn))` — runs in a transaction on the app's
  target engine. Helpers for SQLAlchemy `Table` DDL so apps can write
  `create_table(widgets)`.
- `RedisMigration(id, name, up=callable(client))` — e.g. create a RediSearch index.
- (`RoutingDefaults`, a third built-in that seeded queues and task routing, was dropped:
  see §13.)

No down-migrations in v1 (forward-only, like the existing RedisJSON versioning).

### 7.2 Expected vs applied

- An app's **expected schema version** = `max(m.id for m in app.migrations)`; exposed
  as `app.schema_version`. This is the metadata that says "this code expects these
  migrations applied".
- The **ledger** records what has been applied, *in the store the migration targets*
  (so it moves with the data, like `alembic_version`):
  - SQL: table `jobbers_app_migrations(app, migration_id, name, checksum, applied_at,
    app_version)`, PK `(app, migration_id)`.
  - Redis: hash `jobbers:app_migrations:{app}` → `{migration_id: json}`.
- `checksum` = hash of migration `name` + `id` (+ source of `up` where available) to
  catch an edited-after-release migration (warn, not fail).

### 7.3 Where does an app's SQL live?

Default: the Jobbers `SQL_PATH` engine. An app may declare a settings field
`database_url` and `migration_engine = "database_url"`, in which case `MigrationContext`
builds/uses that engine — the csv app needs this, since the data it imports usually
belongs to the user's application DB, not Jobbers' bookkeeping DB.

### 7.4 Startup check (`schema_check`, default **`strict`**)

For each loaded app, read applied ids from the ledger(s):

- all expected ids applied → OK
- missing ids → `strict` (the default): refuse to start, naming the app, missing ids and
  `jobbers_migrate --app <name>`; `warn`: log and continue; `off`: skip
- applied ids the code doesn't know about (DB is *ahead* of code, e.g. mid-rollback)
  → warning in all modes

### 7.5 CLI

`jobbers_migrate` gains: `--app` (repeatable, or uses the same config resolution),
`--status` (table of app / expected / applied / pending), `--dry-run`. Core tables keep
using `create_all` first, then app migrations run in dependency order. Concurrency:
take a lock before applying (Postgres advisory lock / SQLite is single-writer /
Redis `SET NX` with TTL) so two deploy jobs can't double-apply.

## 8. Reference apps

Ship in-repo under `jobbers/contrib/<app>/`, registered as `jobbers.apps` entry points
in the main `pyproject.toml`, with extras for third-party deps (`jobbers[email]`,
`jobbers[csv]`). That exercises the exact packaging path a third-party app would use
without managing extra distributions yet. Splitting them out into separate
distributions later is a packaging-only change.

### 8.1 `email` app

- **Task `email.send` v1** — params: `to: list[str]`, `subject: str`,
  `text_body: str | None`, `html_body: str | None` (at least one required),
  `cc`, `bcc`, `reply_to`, `from_addr` (defaults to `settings.default_from`),
  `headers: dict[str, str]`. Attachments deferred (needs a file-reference story).
- **Settings** — as in §4.
- **Implementation** — `aiosmtplib` (async, extra `jobbers[email]`); build with stdlib
  `email.message.EmailMessage`.
- **Retry semantics** — connection / timeout / 4xx → retry (`expected_exceptions`);
  5xx and `SMTPRecipientsRefused` → fail permanently. `dead_letter_policy=SAVE`.
- **Idempotency** — SMTP isn't idempotent; set `Message-ID` deterministically from the
  task id + attempt-independent hash so downstream dedupe is possible, and
  `on_shutdown=CONTINUE` (sends are short) to avoid send-then-killed-then-resent.
- **Queues** — none. The app's docs say `email.send` should run on a rate-limited queue;
  the operator creates it, and DAG edges name it.
- **Tests** — `aiosmtpd` in-process server (test extra) for happy path and
  refusal; DI override for settings.

### 8.2 `csv` app — generic, with an example model

Generic table ↔ CSV via SQLAlchemy reflection, made safe with allowlists. Files go
through **fsspec** from the start, so local disk, S3, GCS and others all work through
one code path. The example model gives the migration system a real job and gives
tests a fixture.

- **Settings**
  - `database_url`: the target DB. `restart_required`; defaults to `SQL_PATH`.
  - `allowed_tables: list[str]`: a **required allowlist**. Reflection never touches
    a table that isn't listed.
  - `storage_url`: an fsspec URL root, e.g. `file:///data/csv` or
    `s3://bucket/exports`. `restart_required`.
  - `storage_options: dict`: passed to `fsspec.filesystem()` (credentials, endpoint
    URL). `deploy_only`, because it often holds secrets.
  - `batch_size: int = 1000` and `max_rows: int | None`. These two can be
    overridden at runtime.
- **Path sandboxing.** Task `path` params are always *relative* keys under
  `storage_url`. A path is rejected if it is absolute, carries a protocol
  (`s3://`, `file://`, …) or contains a `..` segment. The resolved path must
  still start with the root. A small `FileStore` wrapper around one
  `AbstractFileSystem` handles this, plus `open_read`, `open_write` and `commit`.
- **Dependencies.** `jobbers[csv]` pulls in `fsspec`. Backend packages (`s3fs`,
  `gcsfs`, `adlfs`) are installed by the deployer. A protocol whose package is
  missing fails at app load with a clear message, not on the first task.
- **I/O model.** fsspec's file API is synchronous. CSV encode/decode and file I/O
  run in `asyncio.to_thread`, a batch at a time. DB writes and heartbeats stay on
  the event loop.
- **Task `csv.export` v1** — `table`, `path`, `columns: list[str] | None`,
  `filters: dict[str, Any] | None` (equality only — no raw SQL `WHERE`),
  `order_by: list[str] | None`. Streams rows in batches, heartbeats per batch.
  Commit is atomic: on local filesystems it writes `path.tmp-<task_id>` and
  renames. On object stores, the single upload made when the file closes is
  already atomic. Returns `{url, rows, columns}`.
- **Task `csv.import` v1** — `table`, `path`,
  `mode: "insert" | "upsert" | "replace"`, `key_columns` (required for upsert),
  `column_map: dict[csv_header, column]`, `atomic: bool = False`. Coerces values via
  the reflected column types; bad rows go to `<path>.rejects.csv` (written through
  the same `FileStore`) with a reason column. Returns `{rows_read, rows_written, rows_rejected, rejects_path}`.
  Per-batch commit by default with heartbeat; `atomic=True` = one transaction.
  Retry-safe only in `upsert` mode — documented, and `insert` mode sets
  `max_retries=0` semantics via a guard.
- **Optional row model** — `CsvMapping(table="example_widgets", model=WidgetRow)`
  registered on the app lets a typed pydantic model validate rows instead of
  reflection-based coercion. This is the extension point other apps use to say "here
  is my object; make it CSV-able" (`requires_apps={"csv": ">=1.0"}`).
- **Example model** — `example_widgets(id pk, sku unique, name, price numeric(10,2),
  quantity int, active bool, created_at timestamptz)` created by
  `SQLMigration(id=1)`, *opt-in* via setting `install_example_model: bool = False`
  so production deployments don't get a stray table.
- **Tests** use fsspec's built-in `memory://` filesystem, so there's no temp-dir
  cleanup and the sandboxing tests run against a non-local protocol. One `file://`
  test covers the temp-file-and-rename commit.
- **Demo DAG** (docs + end2end test), showing two apps composing:

  ```mermaid
  flowchart TD
      A["csv.export(table=example_widgets, path=widgets.csv)"]
      B["email.send(to=ops@example.com, subject=Widget export ready)"]
      A --> B
  ```

## 9. Apps page (frontend)

Follows `frontend/CLAUDE.md`: one page per route, all I/O through
`src/api/client.js`, local state only, plain CSS. Every call matches `openapi.json`,
which A9 and C3 update first.

### 9.1 List view: `/apps` (`src/pages/Apps.jsx`)

Add an "Apps" link to the nav in `App.jsx`. The page shows one table row per loaded app:

| Column | Source |
| --- | --- |
| Name (links to detail) | `name` |
| Version | `version` |
| Tasks | count of `tasks`; expands to show the names |
| Migrations | `<MigrationStatusBadge>`: green **Up to date**, amber **N pending**, red **Ahead of code**, grey **Unknown** (ledger unreadable) |
| Settings | **Editable**, **Read-only** (static store), or **None** (app has no settings model) |

Empty state: "No applications loaded", with a one-line pointer to `JOBBERS_APPS` /
`--app`. Pending or ahead migrations also show a banner at the top of the page.
This matters most in `warn` mode, where processes keep running anyway.

### 9.2 Detail view: `/apps/:name` (`src/pages/AppDetail.jsx`)

1. **Header**: name, version, ref (entry point or `module:attr`), declared
   `requires_jobbers` / `requires_apps`.
2. **Tasks**: name@version list. Each links to `/submit` with the task preselected
   (reuses `TaskNameSelect`).
3. **Migrations**: a table of id, name, target (`sql` / `redis`), applied
   at, and status (applied / pending / unknown-to-code), plus a checksum-mismatch
   warning icon. When anything is pending, it shows a copyable
   `jobbers_migrate --app <name>` command. There is no run button (see non-goals).
4. **Settings**: `<SettingsForm>` (`src/components/SettingsForm.jsx`), built from
   `settings_schema`:
   - Field widgets come from the JSON Schema type: string → text input,
     integer/number → number input, boolean → checkbox, `enum` / `Literal` → select,
     `array` of scalars → one item per line in a textarea. Objects and anything
     else get a JSON textarea that is checked when you save.
   - Each field shows its effective value and a **source chip**
     (`default` / `config` / `env` / `override`). Env-sourced fields show the env
     var name on hover.
   - `deploy_only` fields, including every secret, are always disabled. Secrets
     show as `•••••• set via JOBBERS_APP_EMAIL__PASSWORD` or "not set".
   - `restart_required` fields carry a "takes effect after restart" note, which
     also appears in the save confirmation.
   - Overridden fields get a **Revert** action, which sends that field as `null`.
   - **Save** sends only the fields that changed. A 422 is mapped back onto the
     fields as inline errors. On success the page reloads the app so the source
     chips update.
   - When `settings_editable` is false (static store), the form renders read-only,
     with a banner: "Settings are managed by the deployment config (static
     backend)". The page also handles a 405 the same way, in case the backend
     changes underneath it.

### 9.3 Client and tests

- `client.js`: `getApps()`, `getApp(name)`, `updateAppSettings(name, overrides)`,
  each with JSDoc that mirrors the spec.
- Vitest tests in `frontend/tests/`, following the existing page and component
  tests:
  - list rendering for each migration status
  - read-only mode
  - widget choice for each schema type
  - secret redaction
  - only changed fields sent on save
  - 422 inline errors
  - revert sends `null`

## 10. Follow-ups (not in this plan's tickets)

- Make Jobbers core an app named `jobbers` on the same ledger; fold the RedisJSON
  `schema_version:*` keys into it.
- Separate distributions under `contrib/` once the API stabilises; an
  "awesome-jobbers" index.
- Down-migrations / Alembic bridge for apps that want autogenerate.
- Settings change history (who changed what, when) on the Apps page.

## 11. Resolved decisions

| # | Question | Decision |
| --- | --- | --- |
| 1 | Task namespacing | **Dotted names** (`email.send`). The DAG grammar is extended (A1). |
| 2 | Settings library | **Hand-rolled** env parsing on plain pydantic. No `pydantic-settings` for now. |
| 3 | Default `schema_check` | **`strict`**. |
| 4 | csv file storage | **fsspec from the start**, behind a sandboxing `FileStore` wrapper. |

## 12. Ticket breakdown

Each ticket is sized to be one PR. Dependencies in brackets.

### Phase A — Core application framework

- **A1. Allow dotted task names in the DAG grammar** — change the name part of
  `_LABEL_RE` (`utils/mermaid_dag.py:183`) to
  `[a-zA-Z_][a-zA-Z0-9_]*(?:\.[a-zA-Z_][a-zA-Z0-9_]*)*`, and update any other
  task-name validation to match. Add round-trip tests for parse and render with
  `@version`, `:queue`, params and status annotations. Update
  `docs/mermaid-dag-spec.md`.
- **A2. `JobbersApp` model + deferred task registration** [A1] — `jobbers/apps/__init__.py`:
  `JobbersApp`, `@app.task`, `install()`, namespacing, collision errors,
  `requires_jobbers`/`requires_apps` fields; add `packaging` as a runtime dep.
  Unit tests: install registers `name.task`, double install idempotent, collision raises.
- **A3. App loader & startup configuration** [A2] — `jobbers/apps/loader.py`:
  entry-point + `module:attr` resolution, `--app`/`JOBBERS_APPS`/`JOBBERS_CONFIG`
  precedence, dependency sort, version checks, lifecycle hooks. Move
  `_load_task_module` here; make the positional arg optional in all runners; wire
  into Manager, Worker, Scheduler, Cleaner. Backward-compat test for the legacy
  positional module.
- **A4. App settings (deploy tier)** [A2] — `AppSettings` on plain pydantic, with
  hand-rolled layering of config file and env (`JOBBERS_APP_<APP>__<FIELD>`, JSON
  for list and dict fields). Also: `deploy_only` and `restart_required` field
  metadata, `SecretStr` redaction, per-field source tracking,
  `app.settings_dependency` for DI, and a fail-fast error that lists each missing
  env var.
- **A5. Migration model + ledger** [A2] — `Migration`, `SQLMigration`,
  `RedisMigration`, `MigrationContext` (incl. per-app engine), SQL ledger table and
  Redis ledger hash, apply-with-lock, checksum. Real-backend tests (SQLite + FakeRedis).
- **A6. ~~`RoutingDefaults` migration~~** — **dropped** (§13); its advice to the user came
  back as sample DAG queue templates (§13.3).
- **A11. `@app.router`** [A2] — record routers on the app, register them as
  `<app>.<router>` at install with the tasks' collision check, list them in `/apps`.
  **Built.**
- **A7. `jobbers_migrate` app support** [A3, A5] — `--app`, `--status`, `--dry-run`;
  dependency-ordered apply after core `create_all`.
- **A8. Startup schema check** [A3, A5] — `schema_check: strict|warn|off`,
  **defaulting to `strict`**. Detects behind / ahead, and the error message names
  the fix command.
- **A9. Manager read-only `/apps` endpoints** [A3, A4, A5] — `GET /apps` and
  `GET /apps/{name}` with the shapes in §6.1: migration status, `settings_schema`,
  effective settings with sources, and `settings_editable`, which is `false` until
  C1 lands. Update `openapi.json`.
- **A10. Docs** [A3–A8] — `docs/applications.md`: writing an app, packaging with entry
  points, config, migrations, testing with `dependency_overrides`; README section.

### Phase B — Reference apps

- **B1. `email` app** [A2–A6] — `jobbers/contrib/email`, `jobbers[email]` extra
  (`aiosmtplib`), `email.send` v1, settings, retry classification, deterministic
  Message-ID; `aiosmtpd`-based tests.
- **B2. `csv` app: `FileStore` + export** [A2–A5] — `jobbers/contrib/csv`,
  `jobbers[csv]` extra (`fsspec`). Covers:
  - the `FileStore` wrapper, with `storage_url` / `storage_options` and relative-key
    sandboxing that rejects absolute paths, protocols and `..`
  - a clear error at load time when a protocol's package is missing
  - `allowed_tables`, reflection, and streaming batched export via `to_thread`
  - atomic commit (temp file plus rename locally; a single upload on object stores)
  - heartbeats
  - tests on `memory://`, plus one on `file://`
- **B3. `csv` app: import** [B2] — insert/upsert/replace, column map, type
  coercion, a rejects file through `FileStore`, per-batch vs atomic, and the
  retry-safety guard. Tests on SQLite, plus the Postgres upsert dialect path.
- **B4. `csv` example model + `CsvMapping` extension point** [B3] — opt-in
  `example_widgets` migration, pydantic row-model hook, round-trip test
  export → import == identity.
- **B5. Two-app demo DAG** [B1, B4] — end2end test + doc example: export widgets →
  email notification.

### Phase C — Runtime settings & Apps page

- **C1. `AppSettingsStoreProtocol` + adapters** [A4] — `SQLAppSettingsStore`,
  `RedisAppSettingsStore`, `RedisJSONAppSettingsStore`, `StaticAppSettingsStore`
  (read-only). Selected by `APP_SETTINGS_BACKEND`, defaulting to `ROUTING_BACKEND`.
  Includes an `app_settings_store` contract-test fixture parametrized over the
  writable backends, static read-only tests, and `deploy_only` enforcement.
- **C2. Override merge + propagation** [C1] — override layer in the effective-
  settings merge; refresh tag + `app-settings-refresh:{app}` pub/sub; worker-side
  cache invalidation; real-backend test that a new task execution sees an
  override while an in-flight one keeps its values.
- **C3. `PUT /apps/{name}/settings`** [C1, C2, A9] — partial overrides, `null` to
  revert, 422 per field (including `deploy_only` writes), 405 on the static
  store, `settings_editable` wired to the store. Update `openapi.json`.
- **C4. Frontend Apps page** [A9, C3] — `Apps.jsx`, `AppDetail.jsx`,
  `MigrationStatusBadge.jsx`, `SettingsForm.jsx`, nav link, routes, client
  functions, and the Vitest coverage listed in §9.3. Can start as soon as A9 lands
  and render read-only, with editing switched on once C3 merges.
- **C5. App-mounted HTTP routes** (optional) — mount an app's FastAPI `APIRouter` under
  `/apps/{name}/`. Needs a name other than `app.router`, which is the DAG-router decorator.

## 13. Rebuilt on main after decision-nodes (2026-12)

`main` (decision-nodes) removed the layer that mapped a task to its queue(s):
`RoutingConfig`, `get_routing_config`, `save_routing_config` and the routing version are
gone. A queue is named directly, on a DAG edge (`-->|queue|`), by `submit(queue=...)`, or
by a router's choice. So A6's `RoutingDefaults(routing={"email.send": ["email"]})` had
nothing to write to, and the branch was rebuilt on `main` rather than rebased:

- **Apps define no queues, roles or routing.** Queues belong to the deployment. An app
  documents the queues its tasks expect; the operator creates them, and the DAG author
  names them on edges. Dropped with it: `RoutingDefaults`/`QueueDefault` (A6), the
  `routing` migration target and its ledger, `MigrationContext.routing_backend`,
  `AppMigrator(routing_backend=, routing_kind=)`, the "untracked target" path for the
  static backend, and the routing-kind mapping (`c60b270`). A migration targets `sql` or
  `redis` only.
- **Apps package routers too** (A11): `@app.router(name, version)`, registered as
  `<app>.<router>`, so a DAG uses it as `R{email.pick_provider@1}`.
- **Sample DAGs: later.** An app could ship example diagrams showing how its tasks and
  routers are meant to fit together, e.g. `JobbersApp(sample_dags={"name": mermaid})`,
  checked at install to parse and to name only registered tasks and routers, shown by
  `GET /apps/{name}`, and never submitted or scheduled automatically. Built: §13.2, §13.3.
- **Adjustments for main:** A1's labels keep main's rejection of the retired `:queue`
  segment (queues go on edges); `load_apps` registers the `jobbers__` system tasks, as
  the runners' old `_load_task_module` did; `db.build_sql_engine` (pool URL params) builds
  on `jobbers.utils.sql_engine.create_sql_engine` (SQLite `BEGIN IMMEDIATE`, foreign
  keys), and the SQL ledger's session lets such an engine send its own `BEGIN`.

### 13.1 Review fixes (by cause, not one per finding)

A review of the rebuilt branch found ten issues; most shared four causes, each fixed once:

- **Fail closed at load** (`check_deployment` in `load_apps`): a worker with no app and no
  task module refuses to start instead of idling; an app whose `migration_engine` setting
  is unset refuses to load instead of migrating into Jobbers' own database. `--status` is
  a deploy gate with the strict check's rule (exit 1 when pending or unknown; `?` for an
  unreadable ledger), so a script cannot read a broken ledger as "nothing to do".
- **One process-order rule** (`RUNTIME_PROCESSES`): a hook with no `processes=` runs in
  the four runtime processes only. A hook naming `migrate` runs before the migrations
  apply; startup hooks used to run first in `jobbers_migrate`, against tables not yet made.
- **Shared setup under a shared lock:** the SQL ledger table is created once, under a lock
  over every app, before any per-app lock is taken. Two apps migrating at once on Postgres
  used to race on `CREATE TABLE` (10 of 10 runs failed).
- **Checksum what a migration does, not its text:** `inspect.getsource` missed what a
  function captures, so an edited `create_table` column list or SQL constant kept its
  checksum. The material now adds captured data (`checksum_material_of`; a `Table` as its
  DDL), or an explicit `__jobbers_checksum__`.
- Smaller: one reserved-name check (`registry.check_not_reserved`) for tasks, routers and
  apps; `GET /apps/{name}` redacts `deploy_only` settings and the `migration_engine` URL as
  well as secrets; `tests/apps` uses the real Redis fixture instead of fakeredis.

### 13.2 Sample DAGs, the email app and the read-only Apps page

Built after the review fixes; the `csv` app (B2–B4), runtime settings (C1–C3) and
app-mounted routes (C5) are not.

- **Sample DAGs:** `JobbersApp(sample_dags={name: mermaid | SampleDag})`. Parsed when the
  app is declared; at install, refused (before anything registers) if a diagram names a
  task or router that is neither the app's own nor a `requires_apps` app's. Only those are
  sure to be loaded beside it: a legacy task module loads after apps. Queues are not
  checked. The walk over a DAG's names is now `jobbers.utils.dag_names`, shared with
  `/submit-dag`, which used to have its own three walkers.
- **`email` app (B1):** `jobbers/contrib/email`, entry point `email`, extra `jobbers[email]`
  (aiosmtplib). As §8.1, with: `to` accepts a string or a list (a list in a mermaid label
  needs base64); a recipients refusal where every code is 4xx (greylisting) retries rather
  than failing; `local_hostname` and `message_id_domain` settings; caller headers may not
  set the ones the task writes. Sample DAG `notify`. The made-up examples in
  `docs/applications.md` that used `email` for things the real app lacks (a router, a
  `jobbers-email` package) now use `sms`, so no doc implies a second `email` entry point.
- **Apps page (C4, read-only part):** `Apps.jsx`, `AppDetail.jsx`, `MigrationStatusBadge`,
  `getApps`/`getApp`. Sample DAGs render as diagrams with "Open in Submit DAG". Settings
  show value, source, env var and flags; there is no settings form until runtime settings
  exist. Tasks are listed, not linked: `SubmitTask` has no preselect yet.
- **Found, not changed:** submit-time parameter validation (`Task.valid_task_params`)
  skips missing parameters and any union containing a generic (`str | list[str]`), so
  `email.send` with no `to` passes `/submit-task` and fails in the worker.

### 13.3 Sample DAGs as queue templates

Dropping A6 (`RoutingDefaults`) also dropped the author's advice on how to divide an app's
work, which matters most for a complex app. It comes back as documentation the user acts
on, not config the app writes: the rule that apps define no queues stands.

- **What an author writes:** `SampleDag(queues={name: SampleQueue(purpose, max_concurrent=...,
  rate..., priority=...)})`. Edge labels stay ordinary queue names, so the diagram is valid
  mermaid with no new syntax.
- **What a user does:** picks one of their queues for each on the Apps page, or calls `POST
  /apps/{name}/sample-dags/{sample}/fill`, and submits the diagram that comes back. A missing
  queue links to the new-queue form with the suggested config. Nothing is created for them.
- **Routers:** a router that returns `RouteTo(queue="sms_bulk")` breaks when the user renames
  that queue. So a parameter can refer to a queue as `$sms_bulk`, and the label and parameter
  are filled in together. A name hardcoded in the function can't be detected; the docs say to
  take it as a parameter.
- **`$` in parameters only, whole values only.** A label can only be a queue, so it needs no
  marker. A `$name` with no description is refused when the app is declared, which catches a
  typo.
- **`default` with unlabelled edges is not offered.** Replacing it would move only the tasks
  whose edges say `|default|`. Refusing such samples was tried first and was too strict: a
  labelled start marker followed by unlabelled edges is an ordinary diagram.
- **A label containing `@` or parentheses must be in double quotes**, or declaring the app fails. Jobbers'
  parser reads `S[sms.send@1]`, but mermaid can't draw it, so its author would only have found
  out on the Apps page.
- **Not built:** filling in task parameters (`to='ops@example.com'`). They need types and
  validation; the user edits them in Submit DAG.

### 13.4 The `csv` app: `FileStore` and export (B2)

As §8.2, in `jobbers/contrib/csv` (`files.py` holds `FileStore`), with these decisions. Import
(B3), the example model and `CsvMapping` (B4) and the two-app demo (B5) are not built.

- **`max_rows` fails the export** and writes no file. A truncated file would look complete.
- **`allowed_tables` may not be empty**, and entries may be `schema.table`. Reflection uses
  `resolve_fks=False`: by default SQLAlchemy also reflects every table a foreign key names.
- **SQLite reads everything, then writes.** Jobbers' SQLite engine sends `BEGIN IMMEDIATE`, so
  streaming inside the transaction locked out the task's own heartbeat (`database is locked`)
  when the tables and the task state share a file, as the default `database_url` makes them.
- **Aborting an upload never closes it:** fsspec publishes on close, and closes on garbage
  collection. Only S3, GCS and Azure are written under their final name; every other protocol
  uses a temporary file and a rename.
- **The temporary name has a random part** after the task id, so an attempt the Cleaner gave up
  on cannot write into the next attempt's file. A killed worker's leftover is not cleaned up.
- **The sandbox also refuses** any `:`, backslash or glob character, names Windows would trim
  (`'.. '`), and a local link that leads out of `storage_url`.
- **For B3/B4:** NULL and an empty string are both an empty cell, so importing an export cannot
  tell them apart without a convention. An app whose `migration_engine` is unset refuses to
  load, so B4 needs `database_url` to resolve to `SQL_PATH` itself instead of staying `None`.

### 13.4.1 Review fixes to the export (by cause)

A review found eleven issues, most with four causes:

- **Any fsspec protocol was accepted**, though replacing a file safely depends on the protocol: a
  WebHDFS rename onto an existing file does nothing and reports no error, SMB's fails, SFTP hands out a cached
  dead connection, and most lose the host from a file's URL. `storage_url` now takes `file`,
  `memory`, S3, GCS and Azure only. `adlfs` before 2024.12.0 deleted the old blob when an upload
  started, so it is refused too.
- **Lost connections were recognised by class.** asyncpg's own errors can arrive unwrapped, so
  `is_transient` also goes by SQLSTATE.
- **Heartbeats were tied to batches**, so a slow sort, read or upload looked stalled. They are on a
  timer now.
- **Column values were left to the driver.** SQLAlchemy reads a SQLite `NUMERIC` through a float;
  SQLite drops a UTC offset; asyncpg reads a time without one in the worker's own zone.

Also: the export held SQLite's write lock while it opened the file, and `storage_options` showed in
the settings' repr.

The import had the same problems, so it got the same fixes in the merge: one `_running` for both tasks,
offsets checked in cells too, and on SQLite no storage read or written inside a transaction.

### 13.5 The `csv` app: import (B3)

As §8.2 (`importing.py`), with these decisions:

- **`writable_tables`**, empty by default and a subset of `allowed_tables`. One list would have
  made every table a deployment lets tasks export open to being overwritten.
- **`null_value` on both tasks** settles NULL against an empty string: by default both are an empty
  cell, and a marker such as `\N` makes a round trip exact.
- **`replace` is always one transaction**, so a failure cannot leave the table emptied.
- **The insert guard** is not `max_retries=0`: a connection lost before anything was written is
  still retried. After that, `insert` fails (`InterruptedImportError`). `on_shutdown` is `STOP`, since
  the policy is per task and `RESUBMIT` would rerun an insert. A person may still resume one.
- **Rejected rows never stop an import**, `atomic` included, unless every row is rejected. A batch the
  database refuses is written again row by row, each in a savepoint, to find the bad ones.
- **Upsert keys** must be a primary key or unique constraint, checked first: SQLite reports a
  wrong one as an `OperationalError`, which would look like a lost connection and be retried.

### 13.5.1 Review fixes to the import (by cause)

A second review found eleven more issues, with four causes:

- **Errors were sorted in three places, by class.** Any database error that wasn't a lost connection
  counted against the row, so a statement timeout or deadlock dropped good rows. `errors.py` now
  decides for both tasks: a row is rejected only for an error that blames the data.
- **Cells were converted by Python type, separately in each direction.** JSON strings lost their
  quotes, `20270101` was read as a Unix time, and arrays, `bit` and `point` came out as Python
  reprs. `codecs.py` has one codec per column for export, import and filters. Types that aren't basic are
  PostgreSQL's own text, cast by the server, rather than a Python form for each.
- **An import that stopped part-way** could be retried (the worker retries `TimeoutError` whatever
  `expected_exceptions` says) and lost its rejects file. Any error in an `insert` that may have
  written rows is now an `InterruptedImportError`, and the rejects are published.
- **Effects of the SQL outside the rows named**: a `replace` could cascade into a table not in
  `writable_tables`, and is refused. An `upsert` lacking a required column rejected every row; it
  now fails first, naming the column. Updating by key instead was passed over, since a file mixing
  new and existing rows would still need the column.

### 13.5.2 A third review: one way into a column

Eleven more, seven of them one cause: a cell, a filter and a `CsvMapping` model's value each reached
the column by a path of its own, with different conversions and checks. All three now go through
`Codec.convert`, so a cell copied from an export works as a filter, and a model's value gets the
same checks. Decisions:

- A model is given binary cells decoded and JSON cells parsed, and its fields are read directly, not
  through `model_dump`, whose aliases and serializers changed them.
- A filter compares with the type's bare name on PostgreSQL (the column's own rounded the value) and by
  the parts of the time on SQLite, where what wrote a time chose its text.
- SQLite refuses a decimal it would change.
- An import ignores generated columns, so a table's own export imports. An `ALWAYS` identity is
  refused instead, since ignoring ids would lose what other tables refer to.

Separately: a row refused with an empty message was counted as written; `_running` leaked its
heartbeat if the engine could not be built; permanent SQLite errors were retried, as `sqlite3` calls
nearly everything an `OperationalError` (its error code decides now); and `check_keys` missed some
SQLite constraints.

### 13.5.3 A fourth review: text all the way to PostgreSQL

Ten more. Half were values changed between `Codec.convert` and the table, or on the way back: asyncpg
swaps `infinity` and 9999-12-31, a cast to a domain cuts to its length, a SQLite column may hold
another type than it declares, and JSON and `tsvector` text has rules of its own. Basic types no longer go
through asyncpg's types. The server reads text as the column's base type and the column checks the
length, and dates come back as `to_json` text.

Separately: `replace` is refused on a table others inherit from; `PendingFile` remembers a failed commit,
since fsspec reports such a file as closed; a model sees empty cells of NOT NULL columns; parameter
names avoid the table's columns; and an arithmetic error in a model's validator rejects the row.

### 13.5.4 A fifth review, and the app's complexity

`import_` had grown to a complexity of 20 with seven levels of nesting, and most methods of the codecs branched
on both the database and the type. Most findings of the last reviews were in those two places, so they
were taken apart: `ImportRun`, `Rejects` and `ImportRequest` in `importing.py`, and one codec class per
kind of column, with the database's part (`_as_column`) in one place. `values.py` has the types and text
functions below them.

The six findings: PostgreSQL reads the text of a time itself once it is plainly ISO 8601, since it knows
times Python doesn't; a failed write to a rejects file can no longer be followed by a commit; deferred
constraints are checked per savepoint on PostgreSQL (foreign keys from a table to itself are left to the commit in a
one-transaction import, and SQLite cannot do it); a float out of range and a document nested too deeply
are rejected; and a mapping is found whether or not its table is written with the schema.

### 13.5.5 A sixth review

- **What a write touches or depends on.** An `upsert` could change another table through `ON UPDATE`, as a
  `replace` could through `ON DELETE`; one check, `check_no_side_effects`, now covers both. Foreign keys
  from a table to itself are their own kind (`Deferrable.to_itself`): a batch the database refuses is written
  row by row with them deferred and checked together, and only if that fails is each row tried alone,
  in passes. A group of rows that refer to each other is then refused along with a broken one in the same batch.
- **A model hid what its cell was**: a bare number became a 1970 date, and `1e400` infinity. `for_model`
  refuses those before the model runs.
- **SQLAlchemy's additions**: a `RETURNING` on single-row inserts, and `NUMERIC` for any SQLite type it
  doesn't know, such as UUID. Those columns are refused up front (`UNKNOWN_TYPE`) rather than carried
  as text: SQLite gives them numeric affinity, so it can change the text in them. A table that needs such a
  type on both databases declares it per dialect (`with_variant`), with a text type on SQLite.

### 13.5.6 A seventh review

- **What SQLAlchemy reads into a SQLite type.** It passes the numbers after a type on to its own, so
  `DATETIME(6)` got a time zone and `FLOAT(10,2)` rounded its values. `_note_sqlite_types` now settles every
  such type in one place. SQLite also gives a `JSON` column numeric affinity, so a document that is a number is
  checked like a decimal (`exact_sqlite_number`).
- **Order among rows of one batch.** Trying refused rows again in passes could write an older row over
  a newer one with its key, and refused rows that refer to each other. `references.py` now works the order
  out from the rows: each after those it needs, those that need each other together, and rows with one
  key in file order. This replaces the passes of 13.5.5. Values are compared as they are bound, so `1`
  and `1.0` in a `numeric` key count as different there.
- **PostgreSQL's own ways**: a cast to `"char"` or `name` cuts its text, so both are refused, and a foreign
  key from a partitioned table to itself is recorded for each partition, which are not other tables.

### 13.5.7 Simplified

No change in behaviour. `exporting.py` holds the export as `importing.py` does the import; `constraints.py`
came out of `tables.py` and `writing.py` out of `importing.py`. `RowWriter` has one way to write rows, in
groups, and is told which constraints to leave unchecked instead of working it out from two flags.

### 13.5.8 JSON as text

The app no longer parses JSON: reviews kept finding values that a parser changed on the way (digits, null,
strings of objects). A JSON column is carried as its text in exports, imports and filters. A `CsvMapping` model
that wants the document declares the field `Json`, or brings its own serializer.

The same (eighth) review found two more ways a value changed unseen. On SQLite, SQLAlchemy read `'f'` in a
BOOLEAN column as true and cut a time's seventh decimal, so those columns are now read as stored
(`Codec._as_stored`) and checked. The words for a boolean that an import takes are taken from a SQLite column
and in a filter too (`BooleanCodec.WORDS`). Foreign keys refer to a view's table and not to the view, so the check for
side effects found none: `upsert` and `replace` now need a table.

### 13.6 The `csv` example, `CsvMapping` and the two-app DAG (B4, B5)

Phase B is complete.

- **Optional migrations** (`when=`, naming a bool setting) are new in the framework. An
  unconditional `example_widgets` migration would have made every `csv` deployment run
  `jobbers_migrate`; one that did nothing when opted out would still be recorded as applied, so
  opting in later would never create the table.
- **`database_url` defaults to `SQL_PATH` itself** rather than to `None`, because it is now the app's
  `migration_engine`, which may not be unset.
- **`CsvMapping`** is added with `add_mapping`, from a startup hook: importing an app's package must
  have no side effects, and `requires_apps` orders the hooks. It applies to imports only.
- **The two-app DAG** is in `docs/csv-app.md`, and its test runs the diagram from there.
