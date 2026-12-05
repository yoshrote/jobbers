from unittest.mock import MagicMock

import pytest

from jobbers import db
from jobbers.adapters.redis import RedisRoutingBackend
from jobbers.adapters.redis_json import RedisJSONRoutingBackend
from jobbers.adapters.sql import SQLRoutingBackend
from jobbers.adapters.static import StaticRoutingBackend
from jobbers.apps.environment import routing_kind


@pytest.mark.parametrize(
    ("backend", "kind"),
    [
        (StaticRoutingBackend(), "static"),
        (RedisRoutingBackend(MagicMock()), "redis"),
        (RedisJSONRoutingBackend(MagicMock()), "redis_json"),
        (SQLRoutingBackend(MagicMock()), "sql"),
        (object(), "object"),
    ],
)
def test_pre_registered_backend_maps_to_its_kind(monkeypatch, backend, kind) -> None:
    monkeypatch.setattr(db, "_pre_registered_routing_backend", backend)
    assert routing_kind() == kind


def test_env_kind_when_nothing_registered(monkeypatch) -> None:
    monkeypatch.setattr(db, "_pre_registered_routing_backend", None)
    monkeypatch.setenv("ROUTING_BACKEND", "redis_json")
    assert routing_kind() == "redis_json"
