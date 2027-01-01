"""
The ``email`` app: send email over SMTP from a task.

Load it with ``--app email`` (or ``JOBBERS_APPS=email``) after ``pip install "jobbers[email]"``.
It defines one task, ``email.send`` version 1, and no queues: run it on a queue of your own,
named on the DAG edge into it or in ``submit(queue=...)``. A rate-limited queue keeps a
burst of sends inside what your SMTP provider accepts.

Settings come from the deploy config (``app_settings.email``) or the environment
(``JOBBERS_APP_EMAIL__SMTP_HOST`` and so on); ``smtp_host`` and ``default_from`` are
required, so the app refuses to load without them.

Retries: a connection failure, a timeout or a 4xx reply (try again later) raises
:class:`TransientEmailError`, which the task retries with backoff. A 5xx reply (the server
refused for good), a refused sender or a bad message raises :class:`PermanentEmailError`
or ``ValueError``, which fails the task at once; its dead-letter policy keeps it in the DLQ.

SMTP is not idempotent: a send the server accepted, followed by a crash before the result
was saved, is sent again on retry. The ``Message-ID`` header is derived from the task id
(the same for every attempt), so a receiver can drop the duplicate, and the task finishes
on shutdown (``on_shutdown=CONTINUE``) rather than stopping mid-send.
"""

from __future__ import annotations

from email.message import EmailMessage
from email.utils import formatdate, getaddresses
from typing import TYPE_CHECKING, Annotated, Any, Literal

from jobbers.apps import AppSettings, JobbersApp, SampleDag, SampleQueue, SecretStr, setting
from jobbers.context import get_current_task
from jobbers.models.task_config import BackoffStrategy, DeadLetterPolicy
from jobbers.models.task_shutdown_policy import TaskShutdownPolicy
from jobbers.utils.di import Depends

try:
    import aiosmtplib
except ImportError as exc:  # pragma: no cover - exercised only without the extra
    raise ImportError('The email app needs aiosmtplib: pip install "jobbers[email]"') from exc

if TYPE_CHECKING:
    from collections.abc import Sequence

__all__ = ["EmailSettings", "PermanentEmailError", "TransientEmailError", "app", "build_message", "send"]


class EmailSettings(AppSettings):
    """How the app reaches the SMTP server."""

    smtp_host: str
    smtp_port: int = 587
    username: str | None = None
    password: SecretStr | None = None
    security: Literal["starttls", "tls", "none"] = setting(
        "starttls",
        description="starttls (port 587), tls (implicit TLS, port 465) or none (local relays only).",
    )
    default_from: str = setting(description="From address when a send gives no from_addr.")
    timeout_seconds: float = 30.0
    local_hostname: str | None = setting(
        None, description="Name this host gives in EHLO; defaults to its fully qualified domain name."
    )
    message_id_domain: str | None = setting(
        None, description="Domain for generated Message-IDs; defaults to default_from's domain."
    )


#: Headers the task writes itself; a caller's ``headers`` may not set them.
_OWN_HEADERS = frozenset({"from", "to", "cc", "bcc", "reply-to", "subject", "date", "message-id"})


class TransientEmailError(Exception):
    """A send that may succeed if tried again: the task retries it."""


class PermanentEmailError(Exception):
    """A send the server refused for good: the task fails without retrying."""


app = JobbersApp(
    name="email",
    version="1.0.0",
    requires_jobbers=">=0.0.1",
    settings=EmailSettings,
    description="Send email over SMTP.",
    sample_dags={
        "notify": SampleDag(
            name="notify",
            description=(
                "Send one email. Put it after your own task (your_task -->|email| N) to be told "
                "when that task finishes."
            ),
            queues={
                "email": SampleQueue(
                    "Sending mail. Give it a queue of its own, with a rate limit that matches what "
                    "your SMTP provider accepts, so a burst of sends does not hold up other work.",
                    max_concurrent=5,
                )
            },
            diagram=(
                "flowchart TD\n"
                "    N[\"email.send@1(to='ops@example.com', subject='Nightly export finished', "
                "text_body='The export ran.')\"]\n"
                "    start((start)) -->|email| N\n"
            ),
        ),
    },
)


def build_message(
    *,
    sender: str,
    to: Sequence[str],
    subject: str,
    text_body: str | None,
    html_body: str | None,
    cc: Sequence[str],
    reply_to: str | None,
    headers: dict[str, str],
    message_id: str,
) -> EmailMessage:
    """Build the message ``email.send`` sends (Bcc recipients go in the envelope only)."""
    if not text_body and not html_body:
        raise ValueError("email.send needs text_body, html_body or both")
    if not to:
        raise ValueError("email.send needs at least one recipient in to")
    clashing = sorted(name for name in headers if name.lower() in _OWN_HEADERS)
    if clashing:
        raise ValueError(f"email.send sets {', '.join(clashing)} itself; pass them as arguments, not headers")
    msg = EmailMessage()
    for name, value in headers.items():
        msg[name] = value
    msg["From"] = sender
    msg["To"] = ", ".join(to)
    if cc:
        msg["Cc"] = ", ".join(cc)
    if reply_to:
        msg["Reply-To"] = reply_to
    msg["Subject"] = subject
    msg["Date"] = formatdate(localtime=False, usegmt=True)
    msg["Message-ID"] = message_id
    if text_body:
        msg.set_content(text_body)
        if html_body:
            msg.add_alternative(html_body, subtype="html")
    else:
        msg.set_content(html_body or "", subtype="html")
    return msg


def _message_id(task_id: str, settings: EmailSettings) -> str:
    """Return one Message-ID for every attempt of a task, so a receiver can drop a resend."""
    domain = settings.message_id_domain
    if not domain:
        addresses = getaddresses([settings.default_from])
        domain = addresses[0][1].rpartition("@")[2] if addresses and "@" in addresses[0][1] else "localhost"
    return f"<jobbers.{task_id}@{domain}>"


def _classify(exc: aiosmtplib.SMTPException) -> Exception:
    """Map an SMTP failure to the error that decides between retrying and failing."""
    if isinstance(exc, aiosmtplib.SMTPRecipientsRefused):
        codes = [r.code for r in exc.recipients]
        if codes and all(400 <= c < 500 for c in codes):
            return TransientEmailError(f"every recipient was deferred: {exc}")
        return PermanentEmailError(f"recipients refused: {exc}")
    if isinstance(exc, aiosmtplib.SMTPResponseException):
        if 400 <= exc.code < 500:
            return TransientEmailError(f"SMTP {exc.code}: {exc.message}")
        return PermanentEmailError(f"SMTP {exc.code}: {exc.message}")
    if isinstance(
        exc, (aiosmtplib.SMTPConnectError, aiosmtplib.SMTPServerDisconnected, aiosmtplib.SMTPTimeoutError)
    ):
        return TransientEmailError(str(exc))
    return PermanentEmailError(str(exc))


@app.task(
    name="send",
    version=1,
    max_retries=5,
    retry_delay=30,
    backoff_strategy=BackoffStrategy.EXPONENTIAL,
    expected_exceptions=(TransientEmailError,),
    dead_letter_policy=DeadLetterPolicy.SAVE,
    on_shutdown=TaskShutdownPolicy.CONTINUE,
)
async def send(
    to: str | list[str],
    subject: str,
    text_body: str | None = None,
    html_body: str | None = None,
    cc: list[str] | None = None,
    bcc: list[str] | None = None,
    reply_to: str | None = None,
    from_addr: str | None = None,
    headers: dict[str, str] | None = None,
    *,
    settings: Annotated[EmailSettings, Depends(app.settings_dependency)],
) -> dict[str, Any]:
    """
    Send one email.

    Returns ``message_id``, the ``accepted`` recipients and any ``refused`` (recipient to
    the server's reply), which happens when the server accepts some recipients and not
    others: the email was sent to the rest, so the task completes.
    """
    recipients_to = [to] if isinstance(to, str) else list(to)
    recipients = recipients_to + list(cc or []) + list(bcc or [])
    message_id = _message_id(str(get_current_task().id), settings)
    sender = from_addr or settings.default_from
    msg = build_message(
        sender=sender,
        to=recipients_to,
        subject=subject,
        text_body=text_body,
        html_body=html_body,
        cc=list(cc or []),
        reply_to=reply_to,
        headers=dict(headers or {}),
        message_id=message_id,
    )
    password = settings.password.get_secret_value() if settings.password is not None else None
    try:
        refused, _reply = await aiosmtplib.send(
            msg,
            sender=sender,
            recipients=recipients,
            hostname=settings.smtp_host,
            port=settings.smtp_port,
            username=settings.username,
            password=password,
            use_tls=settings.security == "tls",
            start_tls=settings.security == "starttls",
            timeout=settings.timeout_seconds,
            local_hostname=settings.local_hostname,
        )
    except aiosmtplib.SMTPException as exc:
        raise _classify(exc) from exc
    refused_by_addr = {addr: f"{r.code} {r.message}" for addr, r in refused.items()}
    return {
        "message_id": message_id,
        "accepted": [r for r in recipients if r not in refused_by_addr],
        "refused": refused_by_addr,
    }
