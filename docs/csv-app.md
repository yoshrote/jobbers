# The `csv` app

`csv` is a [Jobbers application](applications.md) that Jobbers ships, with two
tasks: `csv.export` writes a database table to a CSV file on local disk or an object store, and
`csv.import` loads one into a table.

## Install and load

```bash
pip install "jobbers[csv]"            # adds fsspec
pip install s3fs                      # only for s3://; see storage_url below
jobbers_worker --app csv              # or JOBBERS_APPS=csv
```

Load it in every process that should know the task: the worker that runs it, and the
Manager, so `/submit-task` and `/submit-dag` accept the tasks. `jobbers_migrate`
has nothing to apply for it unless you turn on `install_example_model`.

## Settings

`allowed_tables` and `storage_url` are required: a process loading the app without them
refuses to start, naming the missing fields.

| Setting | Default | Meaning |
| --- | --- | --- |
| `allowed_tables` | (required) | Tables a task may name, as `table` or `schema.table`. The app looks at no other table, not even one a foreign key points to. |
| `writable_tables` | `[]` | Tables `csv.import` may write to. Each must be in `allowed_tables` too. |
| `storage_url` | (required) | [fsspec](https://filesystem-spec.readthedocs.io/) URL that every file goes under, such as `file:///data/csv` or `s3://bucket/exports`. The protocol must be one of those below. |
| `storage_options` | `{}` | Arguments for the fsspec filesystem, such as credentials or an endpoint URL. Redacted by the API and the Apps page. |
| `database_url` | `SQL_PATH` | SQLAlchemy async URL of the database holding the tables. A secret, so redacted too. |
| `batch_size` | `1000` | Rows read and written at a time. |
| `max_rows` | unset | Fail an export of more rows than this, writing no file. |
| `install_example_model` | `false` | Add the [example table](#the-example-table). |

```yaml
# JOBBERS_CONFIG
apps: [csv]
app_settings:
  csv:
    allowed_tables: [widgets, sales.orders]
    writable_tables: [widgets]
    storage_url: s3://my-bucket/exports
    # credentials come from the environment:
    # JOBBERS_APP_CSV__STORAGE_OPTIONS='{"key": "...", "secret": "..."}'
```

| Storage | `storage_url` | Package to install |
| --- | --- | --- |
| Local disk or a mount | `file:///data/csv` | none |
| Amazon S3 and compatible | `s3://bucket/exports` | `s3fs` |
| Google Cloud Storage | `gs://bucket/exports` | `gcsfs` |
| Azure Blob Storage | `abfs://container/exports` | `adlfs` 2024.12.0 or later |
| Memory, for tests | `memory://exports` | none |

Other fsspec protocols (SFTP, SMB, WebHDFS and so on) are refused, because replacing a file there
can fail or do nothing without an error. Mount such a server and use `file://`. If a package is
missing or too old, the process refuses to start and names it; that includes the Manager.

Put credentials in `storage_options`, not in `storage_url`, which the API shows.

Anyone who can submit a task can export any table in `allowed_tables`, with every column, and can
change or delete any row of a table in `writable_tables`. An import that would change another table
through a foreign key is refused, but the app doesn't look at triggers: one on a writable table can
change anything its owner allows.

## `csv.export` version 1

| Parameter | Type | Meaning |
| --- | --- | --- |
| `table` | `str` | The table, written as it is in `allowed_tables`. |
| `path` | `str` | Where to write, relative to `storage_url`, such as `2027/widgets.csv`. An existing file is replaced. |
| `columns` | `list[str]` | Columns to write, in order. Defaults to all of them. |
| `filters` | `dict` | Keep only rows whose columns equal these values; `null` matches NULL. Write a value as the export writes it: dates as ISO strings, binary values as base64. A JSON column takes the text of its document and matches only that text, so a JSON string needs its own quotes: `"\"abc\""`. |
| `order_by` | `list[str]` | Columns to sort by, ascending. Without it, the order is whatever the database gives. |
| `null_value` | `str` | What to write for NULL. Defaults to an empty cell. |

It returns the file's `url`, the number of `rows` (without the header) and the `columns` written.

`path` must be a plain relative path. An absolute path, a protocol, a `.` or `..` segment, and
any of `: \ * ? [ ] " < > |` are refused, as is a local path that follows a link out of
`storage_url`.

### The file

UTF-8 with a header row. NULL is an empty cell, and so is an empty string; set
`null_value` (to `\N`, say) to tell them apart. Booleans are `true` and `false`, dates and times
ISO 8601, binary values base64, and JSON columns
the text of their documents: a JSON string keeps its quotes, and JSON's own null is `null`. The app
doesn't look into that text. PostgreSQL rejects what isn't JSON, but SQLite stores it.

Every other PostgreSQL type (arrays, intervals, ranges, `inet`, `bit`, `point` and so on) is written
as PostgreSQL's own text for it, such as `{1,2}` or `1 mon 2 days`, and an import reads that text
back. Its internal types `"char"` and `name` are refused, because PostgreSQL cuts a text that is too long
for one without an error.

A column the app can't carry fails the task by name; leave it out with `columns`, or from the file
you import. On SQLite that is a column:

- declared without a type, or with a name that has no meaning there, such as `UUID` or `STRING`.
  SQLite may store such a column's text as a number, so declare it `TEXT` or `CHAR(32)` instead.
- that holds binary values among others, as an import couldn't tell them apart.
- that holds something its type can't, such as `2` in a `BOOLEAN` column.
  Nor can a time with more than six decimals of a second be written.

PostgreSQL's infinite dates are `infinity` and `-infinity`. Its times with a time zone have the
offset of the server's `TimeZone` setting. An export of a PostgreSQL table that others inherit from
includes their rows, as any query of it does.

Cells hold exactly what the table does. A value that starts with `=`, `+`, `-` or `@` is a
formula to a spreadsheet program, so take care opening an export of text that users typed.

The file appears under its name only once it is complete. Locally it is written beside its
final name as `<path>.tmp-<task id>-<random>` and renamed; S3, Google Cloud Storage and Azure
publish an upload only when it finishes. A worker killed outright can leave a temporary file,
or an unfinished upload, behind. Delete old `.tmp-` files yourself, and give a bucket a
lifecycle rule for incomplete multipart uploads.

## `csv.import` version 1

| Parameter | Type | Meaning |
| --- | --- | --- |
| `table` | `str` | The table, written as it is in `writable_tables`. |
| `path` | `str` | The file, relative to `storage_url`, with the same rules as for an export. |
| `mode` | `str` | `insert` (the default) adds rows. `upsert` updates the rows whose `key_columns` match and adds the rest; it is refused if it would update a column that another table follows with a foreign key (`ON UPDATE CASCADE`, `SET NULL` or `SET DEFAULT`). `replace` deletes the table's rows first; it is refused if another table's foreign key would delete or change that table's rows too (`ON DELETE CASCADE`, `SET NULL` or `SET DEFAULT`), or if other tables inherit from it. Neither `upsert` nor `replace` works on a view, whose own table others may refer to. |
| `key_columns` | `list[str]` | For `upsert` only, and required there: the primary key, or the columns of a unique constraint. |
| `column_map` | `dict` | The column for each header that isn't named after one, as in `{"SKU code": "sku"}`. `null` ignores that header. |
| `atomic` | `bool` | Import in one transaction. By default each batch of `batch_size` rows is committed on its own. `replace` is always one transaction. |
| `null_value` | `str` | The cell that means NULL. Defaults to an empty one. |

It returns `rows_read`, `rows_written`, `rows_rejected` and `rejects_path`, which is `null` if no
row was rejected.

The file is UTF-8 with a header row, and its values are written as an export writes them. A time
needs a UTC offset if its column has a time zone, and may not have one if it doesn't. A bare
number, such as `20270101`, is not a date or time, and nor are `tomorrow` and `01/02/2027`. One finer than a
microsecond is refused. A boolean may be `true`, `t`, `yes`, `y`, `on` or `1`, or `false`, `f`, `no`, `n`,
`off` or `0`, in any case, here and in an export's `filters`, and is stored as a boolean. An export writes
`true` or `false` even for a SQLite column that holds one of those words as text. A number with more decimal places than a
PostgreSQL column keeps is rounded by PostgreSQL. SQLite can't store `NaN`, or more than about 15
digits of a decimal, so a value that would change there is refused, as is a JSON cell
that is only a number SQLite would write another way, such as `1.0`. Every
header must be a column or be in `column_map`, or the import fails before it changes anything.
Columns the file leaves out get their default, or in an `upsert` keep their value. With the
default `null_value`, an empty cell is NULL, or an empty string in a text column that can't be
NULL.

An export includes generated columns, and an import ignores them, since the database works them out
again. PostgreSQL refuses a value for a `GENERATED ALWAYS AS IDENTITY` column, so the import does too:
map that header to `null`, or make the column `GENERATED BY DEFAULT`.

`upsert` works on PostgreSQL and SQLite. Its file must have every column that can't be NULL and has
no default, even to update rows that exist, because the database checks each row as a new one first.

### Rejected rows

A row that doesn't fit the table (a bad value, the wrong number of cells, a duplicate, a broken
constraint) doesn't stop the import. It goes to `<path>.rejects.csv`, as it was, with a
`reject_reason` column after it. Correct the file and import it with `reject_reason` mapped to
`null`.

Only an error that blames the data rejects a row. Anything else the database reports, such as a
timeout, a deadlock, a full disk or no permission, stops the import. So does a row that breaks a
constraint checked only at the commit, where the database doesn't say which row it was: a deferred
foreign key on SQLite, or on PostgreSQL a deferrable one from the table to itself in an `atomic` or
`replace` import, whose rows may refer to any later one. In other imports they may refer to later
rows of the same batch, which are then written first.

The task completes even so: check `rows_rejected`, in a router for example, if that matters. It
fails only if every row was rejected, and then `replace` leaves the table as it was. An import
with no rejected rows doesn't remove a rejects file left by an earlier one, so go by
`rejects_path`.

### Running an import again

`upsert` and `replace` can safely run again. `insert` can't once it has written something: the rows
would be added twice, or rejected as duplicates. So:

- A lost database connection or a deadlock is retried. But an `insert` that may already have written
  rows is never retried, whatever stopped it: it fails with `InterruptedImportError`, which says how
  many rows it wrote.
- An import that stops after writing rows still leaves its rejects file, holding the rows rejected
  up to then. If the file can't be saved, the error says so.
- A worker shutting down stops an import, whatever its mode, and leaves it `STALLED`.
- Resuming or resubmitting a stopped or failed import starts it from the top of the file. For an
  `insert`, look at the table first. With `atomic` it holds all of the rows or none.

Prefer `upsert` wherever the table has a key.

Imported key values don't advance a PostgreSQL sequence, so after importing explicit ids you may
need to call `setval`. A cell may hold at most 131,072 characters, the limit of Python's CSV
reader.

## Typed rows for your own tables

By default a row is checked against the table's column types. An app that owns a table can give
a pydantic model instead, for rules the types don't express:

```python
from jobbers.apps import JobbersApp
from jobbers.contrib.csv import CsvMapping, add_mapping
from pydantic import BaseModel, Field


class OrderRow(BaseModel):
    id: int
    reference: str = Field(pattern=r"^ORD-\d+$")
    quantity: int = Field(ge=1)


app = JobbersApp(name="shop", version="1.0.0", requires_apps={"csv": ">=1.0"})


@app.on_startup(processes={"worker"})
async def make_orders_importable() -> None:
    add_mapping(CsvMapping(table="orders", model=OrderRow))
```

- The model's field names are column names. Aliases are ignored.
- A time the model returns must match the column: with a UTC offset if it has a time zone, without
  one if not. SQLite has no time zones, so there a time in UTC is fine too.
- For a PostgreSQL array, interval or network address the model may return a list, a `timedelta` or
  an `ipaddress` object. For other types without a Python equivalent, return PostgreSQL's text.
- Each cell arrives as text, or `None` for NULL, and pydantic converts it. Binary cells arrive decoded,
  so declare those fields as `bytes`, not as `Base64Bytes`. An empty cell reaches the model even if the column can't be
  NULL, so a validator can fill it in. A row the model refuses is rejected with its message.
- A JSON cell is text, and the model must give text back. A `str` field keeps the document to the
  letter. To check what is in it, declare the field as pydantic's `Json`, as in `details: Json[Details]`:
  the document is parsed for the model and written back from it, so numbers, spacing and JSON's null
  become what the model makes of them. A `field_serializer` that returns a string works too.
- A bare number in a date or time column, or one too big for a float column, is rejected before the
  model sees it.
- What the other fields hold is stored, whatever `model_dump` would give, and is checked against the
  column just as a cell is without a model. A key column may not become `None`.
- Only the columns in the file are written. A model's default for a column the file lacks is not.
- The mapping applies however the deployment spells the table, `orders` or `public.orders`.
- A table has one mapping; a second, different one stops the worker from starting, or fails the
  import if the two spell the table differently. The deployment
  still has to list the table in `writable_tables`.
- Exports don't use the model.

## The example table

To try the app, set `install_example_model: true` and run `jobbers_migrate --app csv`. It creates
`example_widgets` in the `database_url` database, with a mapping that insists on things like a
price of at least 0. List the table in `allowed_tables` and `writable_tables` to use it. Its code,
`jobbers/contrib/csv/example.py`, is a model to copy for your own.

Every process that loads the app then checks at startup that the migration has been applied.
Turning the setting off again leaves the table in place.

## Queues

The app defines no queues. Run the tasks on a queue of your own, named on the DAG edge into
each or in `submit(queue=...)`. They can run for a long time, and each holds a database
connection until it ends, so keep it off the queue your short tasks use.

## Retries and failures of an export

| What happened | Outcome |
| --- | --- |
| The database can't be reached, has no free connection or is starting up, the connection drops, or a deadlock or lock timeout stops it | Retried, up to 3 times, backing off from 30 s |
| Storage can't be reached | Retried the same way if the fsspec package raises Python's `ConnectionError`. Some, such as `s3fs`, retry by themselves and then raise an error of their own, which fails the task |
| A table that isn't allowed or doesn't exist, an unknown column, a bad `path` or filter value, or more than `max_rows` rows | Fails at once (`ValueError`) |
| Any other storage or database error, such as no permission | Fails at once |
| The worker shuts down | Goes back in its queue and starts again |

A failed export leaves any earlier file as it was. The task is kept in the dead letter queue
(`dead_letter_policy=SAVE`), so it can be resubmitted once the cause is fixed.

The task heartbeats once a minute for as long as it runs, so a slow query or upload doesn't make
it look stalled. Nor does a query that never returns: cancel the task if one hangs.

## SQLite

On SQLite the app reads the whole result into memory before writing any of it, because an open
read would block every other writer to the file, and by default that file is Jobbers' own. Set
`max_rows` if a table could be too big for that. An `atomic` or `replace` import reads the whole
file into memory first, for the same reason. Other databases stream a batch at a time.

## Sample DAG

The app ships one [sample DAG](applications.md#sample-dags), `export_table`, shown on the Apps
page:

```mermaid
flowchart TD
    E["csv.export@1(table='widgets', path='widgets.csv')"]
    start((start)) -->|csv| E
```

Choose which of your queues to use for `csv` there; it suggests one that runs 2 exports at a
time. A task after it reads the file's `url` from the export's results.

## Exporting, then emailing

With the [`email` app](email-app.md) loaded too, one DAG can export a table and say so:

```mermaid
flowchart TD
    E["csv.export@1(table='example_widgets', path='widgets.csv')"]
    N["email.send@1(to='ops@example.com', subject='Widget export ready', text_body='The file is widgets.csv.')"]
    start((start)) -->|csv| E
    E -->|email| N
```

Create the `csv` and `email` queues first. The email goes out only once the file is complete: if
the export fails, the run stops there, and resuming it tries the export again.

## Testing a DAG that uses it

Set `storage_url` to `memory://exports`, which fsspec keeps in the process. Jobbers' own tests
do this (`tests/contrib/test_csv_app.py`).
