"""The ``email`` reference app, against an in-process SMTP server (aiosmtpd)."""

from __future__ import annotations

import contextlib
import socket
from email import message_from_bytes
from typing import TYPE_CHECKING

import pytest
from aiosmtpd.controller import Controller
from ulid import ULID

from jobbers.apps import AppSettingsError
from jobbers.apps.loader import load_apps
from jobbers.context import _current_task
from jobbers.contrib.email import (
    EmailSettings,
    PermanentEmailError,
    TransientEmailError,
    app,
)
from jobbers.contrib.email import send as _send
from jobbers.models.task import Task
from jobbers.models.task_config import DeadLetterPolicy
from jobbers.models.task_shutdown_policy import TaskShutdownPolicy
from jobbers.registry import get_task_config, reset_registry

if TYPE_CHECKING:
    from email.message import Message


class _Handler:
    """Accepts mail unless told otherwise; records what it accepted."""

    def __init__(self) -> None:
        self.envelopes: list = []
        self.rcpt_replies: dict[str, str] = {}
        self.data_reply: str | None = None

    async def handle_RCPT(self, server, session, envelope, address, rcpt_options):
        reply = self.rcpt_replies.get(address)
        if reply:
            return reply
        envelope.rcpt_tos.append(address)
        return "250 OK"

    async def handle_DATA(self, server, session, envelope):
        if self.data_reply:
            return self.data_reply
        self.envelopes.append(envelope)
        return "250 Message accepted for delivery"


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture(autouse=True)
def _clean_registry():
    reset_registry()
    yield
    reset_registry()


@pytest.fixture
def smtp():
    handler = _Handler()
    # Name the server: aiosmtpd otherwise looks up this host's FQDN on every connection.
    controller = Controller(handler, hostname="127.0.0.1", port=_free_port(), server_hostname="smtp.test")
    controller.start()
    try:
        yield handler, controller.port
    finally:
        controller.stop()


def _settings(port: int, **kw) -> EmailSettings:
    return EmailSettings(
        smtp_host="127.0.0.1",
        smtp_port=port,
        security="none",
        default_from="Jobbers <jobs@example.com>",
        local_hostname="client.test",
        **kw,
    )


@contextlib.contextmanager
def _running(task_id: ULID | None = None):
    token = _current_task.set(Task(id=task_id or ULID(), name="email.send", version=1, queue="email"))
    try:
        yield
    finally:
        _current_task.reset(token)


def _only_message(handler: _Handler) -> tuple[object, Message]:
    (envelope,) = handler.envelopes
    return envelope, message_from_bytes(envelope.original_content)


# ── Sending ───────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_sends_a_text_email(smtp) -> None:
    handler, port = smtp
    with _running():
        result = await _send(
            to="ops@example.com",
            subject="Done",
            text_body="It ran.",
            cc=["lead@example.com"],
            bcc=["audit@example.com"],
            reply_to="noreply@example.com",
            headers={"X-Run": "42"},
            settings=_settings(port),
        )
    envelope, msg = _only_message(handler)
    assert envelope.mail_from == "jobs@example.com"
    assert msg["From"] == "Jobbers <jobs@example.com>"
    assert sorted(envelope.rcpt_tos) == ["audit@example.com", "lead@example.com", "ops@example.com"]
    assert msg["To"] == "ops@example.com"
    assert msg["Cc"] == "lead@example.com"
    assert msg["Bcc"] is None  # Bcc goes in the envelope only
    assert msg["Reply-To"] == "noreply@example.com"
    assert msg["Subject"] == "Done"
    assert msg["X-Run"] == "42"
    assert msg.get_payload(decode=True).decode().strip() == "It ran."
    assert result == {
        "message_id": msg["Message-ID"],
        "accepted": ["ops@example.com", "lead@example.com", "audit@example.com"],
        "refused": {},
    }


@pytest.mark.asyncio
async def test_text_and_html_send_as_alternatives(smtp) -> None:
    handler, port = smtp
    with _running():
        await _send(
            to=["a@example.com"],
            subject="Hi",
            text_body="plain",
            html_body="<b>rich</b>",
            settings=_settings(port),
        )
    _, msg = _only_message(handler)
    assert msg.get_content_type() == "multipart/alternative"
    assert [p.get_content_type() for p in msg.get_payload()] == ["text/plain", "text/html"]


@pytest.mark.asyncio
async def test_the_message_id_is_the_same_on_every_attempt_of_one_task(smtp) -> None:
    handler, port = smtp
    task_id = ULID()
    for _ in range(2):
        with _running(task_id):
            await _send(to="a@example.com", subject="Hi", text_body="x", settings=_settings(port))
    with _running():
        await _send(to="a@example.com", subject="Hi", text_body="x", settings=_settings(port))
    ids = [message_from_bytes(e.original_content)["Message-ID"] for e in handler.envelopes]
    assert ids[0] == ids[1] == f"<jobbers.{task_id}@example.com>"
    assert ids[2] != ids[0]


@pytest.mark.asyncio
async def test_message_id_domain_overrides_the_from_domain(smtp) -> None:
    handler, port = smtp
    with _running():
        result = await _send(
            to="a@example.com",
            subject="Hi",
            text_body="x",
            settings=_settings(port, message_id_domain="mail.test"),
        )
    assert result["message_id"].endswith("@mail.test>")


@pytest.mark.asyncio
async def test_some_recipients_refused_still_completes(smtp) -> None:
    handler, port = smtp
    handler.rcpt_replies["gone@example.com"] = "550 5.1.1 No such user"
    with _running():
        result = await _send(
            to=["ok@example.com", "gone@example.com"], subject="Hi", text_body="x", settings=_settings(port)
        )
    assert result["accepted"] == ["ok@example.com"]
    assert result["refused"] == {"gone@example.com": "550 5.1.1 No such user"}


# ── Retry or fail ─────────────────────────────────────────────────────────────


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("rcpt_reply", "data_reply", "expected"),
    [
        ("451 4.7.1 Greylisted, try later", None, TransientEmailError),
        ("550 5.1.1 No such user", None, PermanentEmailError),
        (None, "421 4.3.2 Service shutting down", TransientEmailError),
        (None, "554 5.7.1 Rejected as spam", PermanentEmailError),
    ],
    ids=["all-deferred", "all-refused", "data-4xx", "data-5xx"],
)
async def test_server_replies_decide_retry_or_fail(smtp, rcpt_reply, data_reply, expected) -> None:
    handler, port = smtp
    if rcpt_reply:
        handler.rcpt_replies["a@example.com"] = rcpt_reply
    handler.data_reply = data_reply
    with _running(), pytest.raises(expected):
        await _send(to="a@example.com", subject="Hi", text_body="x", settings=_settings(port))


@pytest.mark.asyncio
async def test_an_unreachable_server_is_retried() -> None:
    with _running(), pytest.raises(TransientEmailError):
        await _send(
            to="a@example.com",
            subject="Hi",
            text_body="x",
            settings=_settings(_free_port(), timeout_seconds=5),
        )


def test_transient_errors_retry_and_failures_go_to_the_dlq() -> None:
    app.install()
    config = get_task_config("email.send", 1)
    assert config is not None
    assert config.expected_exceptions == (TransientEmailError,)
    assert config.max_retries == 5
    assert config.dead_letter_policy == DeadLetterPolicy.SAVE
    assert config.on_shutdown == TaskShutdownPolicy.CONTINUE


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("kwargs", "match"),
    [
        ({"subject": "Hi"}, "needs text_body, html_body or both"),
        ({"subject": "Hi", "text_body": "x", "headers": {"subject": "sneaky"}}, "sets subject itself"),
        ({"subject": "Hi", "text_body": "x", "to": []}, "at least one recipient"),
    ],
    ids=["no-body", "own-header", "no-recipient"],
)
async def test_a_bad_message_fails_without_sending(smtp, kwargs, match) -> None:
    handler, port = smtp
    kwargs = {"to": "a@example.com", **kwargs}
    with _running(), pytest.raises(ValueError, match=match):
        await _send(settings=_settings(port), **kwargs)
    assert handler.envelopes == []


# ── Loading ───────────────────────────────────────────────────────────────────


def test_loads_by_name_with_settings_from_the_environment() -> None:
    runtime = load_apps(
        "worker",
        ["email"],
        environ={
            "JOBBERS_APP_EMAIL__SMTP_HOST": "smtp.example.com",
            "JOBBERS_APP_EMAIL__DEFAULT_FROM": "a@b.c",
        },
    )
    assert [a.name for a in runtime.apps] == ["email"]
    assert get_task_config("email.send", 1) is not None
    settings = app.settings_dependency()
    assert (settings.smtp_host, settings.smtp_port, settings.security) == (
        "smtp.example.com",
        587,
        "starttls",
    )


def test_refuses_to_load_without_its_required_settings() -> None:
    with pytest.raises(AppSettingsError, match="smtp_host"):
        load_apps("worker", ["email"], environ={})


def test_the_password_is_redacted() -> None:
    load_apps(
        "manager",
        ["email"],
        environ={
            "JOBBERS_APP_EMAIL__SMTP_HOST": "smtp.example.com",
            "JOBBERS_APP_EMAIL__DEFAULT_FROM": "a@b.c",
            "JOBBERS_APP_EMAIL__PASSWORD": "hunter2",
        },
    )
    described = app.describe_settings()
    assert described is not None
    assert described["password"]["value"] == "**********"
    assert "hunter2" not in repr(described)


def test_the_sample_dag_passes_submit_validation() -> None:
    from jobbers.task_routes import _validate_dag_against_registry
    from jobbers.utils.mermaid_dag import parse_mermaid_dag

    app.install()
    (sample,) = app.sample_dags
    _validate_dag_against_registry(parse_mermaid_dag(sample.diagram))
