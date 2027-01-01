# The `email` app

`email` is a [Jobbers application](applications.md) that Jobbers ships: one task,
`email.send`, that sends an email over SMTP. Use it as a step in a DAG (tell someone a
run finished), or submit it on its own.

## Install and load

```bash
pip install "jobbers[email]"          # adds aiosmtplib
jobbers_worker --app email            # or JOBBERS_APPS=email
```

Load it in every process that should know the task: the worker that runs it, and the
Manager, so `/submit-task` and `/submit-dag` accept `email.send`. The app has no
migrations, so `jobbers_migrate` has nothing to apply for it.

## Settings

`smtp_host` and `default_from` are required: a process loading the app without them
refuses to start, naming the missing fields.

| Setting | Default | Meaning |
| --- | --- | --- |
| `smtp_host` | (required) | SMTP server host. |
| `smtp_port` | `587` | SMTP server port. |
| `security` | `starttls` | `starttls` (usually port 587), `tls` (implicit TLS, usually port 465), or `none` (local relays only). |
| `username` | unset | SMTP login, if the server needs one. |
| `password` | unset | SMTP password. A secret: redacted by the API and the Apps page. |
| `default_from` | (required) | From address when a send gives no `from_addr`, e.g. `Jobbers <jobs@example.com>`. |
| `timeout_seconds` | `30.0` | Connection and command timeout. |
| `local_hostname` | this host's FQDN | Name this host gives in `EHLO`. Set it where the FQDN is wrong or slow to look up (some containers). |
| `message_id_domain` | `default_from`'s domain | Domain of the generated `Message-ID`. |

Set them in the deploy config or the environment:

```yaml
# JOBBERS_CONFIG
apps: [email]
app_settings:
  email:
    smtp_host: smtp.example.com
    default_from: "Jobbers <jobs@example.com>"
    username: jobs
    # the password comes from the environment: JOBBERS_APP_EMAIL__PASSWORD
```

## `email.send` version 1

| Parameter | Type | Meaning |
| --- | --- | --- |
| `to` | `str` or `list[str]` | Recipients. At least one. |
| `subject` | `str` | Subject line. |
| `text_body` | `str` | Plain-text body. |
| `html_body` | `str` | HTML body. With `text_body` too, the email carries both as alternatives. At least one body is required. |
| `cc`, `bcc` | `list[str]` | More recipients. `bcc` goes in the SMTP envelope only, never in a header. |
| `reply_to` | `str` | `Reply-To` header. |
| `from_addr` | `str` | From address; defaults to `default_from`. |
| `headers` | `dict[str, str]` | Extra headers. It may not set the ones the task writes itself (`From`, `To`, `Cc`, `Bcc`, `Reply-To`, `Subject`, `Date`, `Message-ID`). |

It returns `message_id`, the `accepted` recipients and `refused`: each recipient the
server turned down, with its reply. A send the server accepted for some recipients and not
others completes, because it reached the rest.

## Queues

The app defines no queues. Run `email.send` on a queue of your own, named on the DAG edge
into it or in `submit(queue=...)`. A [rate-limited queue](resource-management.md) keeps a
burst of sends inside what your provider accepts.

## Retries and failures

| What happened | Outcome |
| --- | --- |
| The server can't be reached, drops the connection or times out | Retried (`TransientEmailError`) |
| A 4xx reply ("try again later"), or every recipient deferred with 4xx (greylisting) | Retried (`TransientEmailError`) |
| A 5xx reply, a refused sender, or every recipient refused with a 5xx | Fails at once (`PermanentEmailError`) |
| No body, no recipient, or a header the task sets itself | Fails at once (`ValueError`) |

Retries back off exponentially from 30 s, up to 5 times. A task that fails is kept in the
dead letter queue (`dead_letter_policy=SAVE`), so it can be resubmitted once the cause is
fixed.

**Duplicates.** SMTP is not idempotent: if the server accepted the email and the worker
died before saving the result, the retry sends it again. Two things limit this:

- The `Message-ID` is the same on every attempt of one task (`<jobbers.<task id>@<domain>>`),
  so a receiver or downstream system can recognise the resend.
- A worker shutting down lets a send finish (`on_shutdown=CONTINUE`) rather than stopping
  it partway.

## Sample DAG

The app ships one [sample DAG](applications.md#sample-dags), `notify`, shown on the Apps
page:

```mermaid
flowchart TD
    N["email.send@1(to='ops@example.com', subject='Nightly export finished', text_body='The export ran.')"]
    start((start)) -->|email| N
```

Choose which of your queues to use for `email` there; it suggests one that runs 5 sends at a
time. To be told when your own task finishes, put the send after it: `your_task -->|email| N`.

## Testing a DAG that sends email

Point the settings at a local SMTP server, for example `aiosmtpd`'s `Controller`, with
`security: none`. Jobbers' own tests do this (`tests/contrib/test_email_app.py`).
