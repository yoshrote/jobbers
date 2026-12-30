"""Sample apps for the jobbers_migrate tests (``tests.apps._migrate_apps:<attr>``)."""

from sqlalchemy import Column, Integer, MetaData, String, Table, text

from jobbers.apps import JobbersApp
from jobbers.apps.migrations import SQLMigration, create_table

meta = MetaData()
widgets = Table("widgets", meta, Column("id", Integer, primary_key=True), Column("sku", String))

order: list[str] = []


def _seed(conn) -> None:
    order.append("inventory")
    conn.execute(text("INSERT INTO widgets (sku) VALUES ('w1')"))


def _create(conn) -> None:
    order.append("catalog")
    create_table(widgets)(conn)


catalog = JobbersApp(
    name="catalog",
    version="1.0",
    migrations=[SQLMigration(1, "create widgets", up=_create)],
)

inventory = JobbersApp(
    name="inventory",
    version="1.0",
    requires_apps={"catalog": ">=1"},
    migrations=[SQLMigration(1, "seed widgets", up=_seed)],
)


@catalog.on_startup
async def _warm_cache() -> None:
    # A bare hook: runtime processes only. In jobbers_migrate it would run before the
    # migration that creates "widgets", so it must not run there at all.
    order.append("catalog:bare-hook")


@inventory.on_startup(processes={"migrate"})
async def _migrate_prep() -> None:
    order.append("inventory:migrate-hook")


hook_events: list[str] = []


@catalog.on_startup(processes={"migrate"})
async def _catalog_start() -> None:
    hook_events.append("start")


@catalog.on_shutdown(processes={"migrate"})
async def _catalog_stop() -> None:
    hook_events.append("stop")
