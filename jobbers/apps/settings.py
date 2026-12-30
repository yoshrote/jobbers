"""
Typed per-app settings: the deploy tier (defaults ← config file ← environment).

Values are layered, lowest priority first:

1. the field's default on the :class:`AppSettings` model
2. ``app_settings.<app>.<field>`` in the ``JOBBERS_CONFIG`` file
3. the environment variable ``JOBBERS_APP_<APP>__<FIELD>`` (upper-cased). List, dict,
   set, tuple and nested-model fields are JSON-decoded; scalars are passed as strings
   and coerced by pydantic (``"5"`` → ``5``, ``"true"`` → ``True``).

Field metadata, set with :func:`setting` or ``Field(json_schema_extra={...})``:

- ``deploy_only`` — may only come from the deploy tier, never a runtime override.
  Always true for ``SecretStr`` fields, so secrets never land in Redis or SQL.
- ``restart_required`` — the value is read once (e.g. by an ``on_startup`` hook), so a
  change only takes effect after the process restarts.
"""

from __future__ import annotations

import collections.abc
import json
import types
from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING, Any, Literal, Union, get_args, get_origin

from pydantic import BaseModel, ConfigDict, Field, SecretBytes, SecretStr, ValidationError

from jobbers.apps.app import AppError

if TYPE_CHECKING:
    from collections.abc import Collection, Mapping

__all__ = [
    "AppSettings",
    "AppSettingsError",
    "ResolvedSettings",
    "SecretStr",
    "SettingSource",
    "build_settings",
    "env_var_name",
    "field_flags",
    "setting",
    "settings_json_schema",
]

ENV_PREFIX = "JOBBERS_APP_"
REDACTED = "**********"


class AppSettingsError(AppError):
    """App settings failed validation; the message lists every bad field."""

    def __init__(self, app: str, problems: list[str]) -> None:
        self.app = app
        self.problems = problems
        lines = "\n".join(f"  - {p}" for p in problems)
        super().__init__(f"Invalid settings for app {app!r}:\n{lines}")


class SettingSource(StrEnum):
    """Which layer of the deploy tier a setting's effective value came from."""

    DEFAULT = "default"
    CONFIG = "config"
    ENV = "env"


class AppSettings(BaseModel):
    """
    Base class for an app's settings model.

    A plain pydantic model: unknown keys are rejected (so a typo in the config file is
    an error, not silently ignored) and instances are immutable.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)


def setting(
    default: Any = ...,
    *,
    deploy_only: bool = False,
    restart_required: bool = False,
    description: str | None = None,
    **kwargs: Any,
) -> Any:
    """``Field(...)`` with the ``deploy_only`` / ``restart_required`` flags set."""
    extra: dict[str, Any] = dict(kwargs.pop("json_schema_extra", None) or {})
    if deploy_only:
        extra["deploy_only"] = True
    if restart_required:
        extra["restart_required"] = True
    return Field(default, description=description, json_schema_extra=extra or None, **kwargs)


def env_var_name(app: str, field: str) -> str:
    return f"{ENV_PREFIX}{app.upper()}__{field.upper()}"


def _strip_optional(annotation: Any) -> list[Any]:
    origin = get_origin(annotation)
    if origin is Union or origin is types.UnionType:
        return [a for a in get_args(annotation) if a is not type(None)]
    return [annotation]


def _is_secret(annotation: Any) -> bool:
    return any(
        isinstance(a, type) and issubclass(a, (SecretStr, SecretBytes)) for a in _strip_optional(annotation)
    )


def _is_json_typed(annotation: Any) -> bool:
    for a in _strip_optional(annotation):
        origin = get_origin(a) or a
        if origin is Literal:
            continue
        if not isinstance(origin, type):
            continue
        if issubclass(origin, BaseModel):
            return True
        # Concrete and abstract collections alike: list, dict, set, tuple, but also
        # Sequence, Mapping, AbstractSet, Iterable (their origin is the collections.abc class).
        if issubclass(origin, collections.abc.Iterable) and not issubclass(origin, (str, bytes, bytearray)):
            return True
    return False


def field_flags(model: type[BaseModel], name: str) -> dict[str, bool]:
    """Return ``{"deploy_only": ..., "restart_required": ..., "secret": ...}`` for a field."""
    info = model.model_fields[name]
    extra = info.json_schema_extra if isinstance(info.json_schema_extra, dict) else {}
    secret = _is_secret(info.annotation)
    return {
        "deploy_only": bool(extra.get("deploy_only")) or secret,
        "restart_required": bool(extra.get("restart_required")),
        "secret": secret,
    }


def settings_json_schema(model: type[BaseModel]) -> dict[str, Any]:
    """Pydantic JSON Schema for *model*, with ``deploy_only`` / ``restart_required`` / ``secret`` on every property."""
    schema = model.model_json_schema()
    props = schema.get("properties", {})
    for name in model.model_fields:
        key = model.model_fields[name].alias or name
        if key in props:
            props[key].update(field_flags(model, name))
    return schema


@dataclass(frozen=True)
class ResolvedSettings:
    """A validated settings instance plus where each field's value came from."""

    app: str
    values: BaseModel
    sources: dict[str, SettingSource]

    def env_var(self, field: str) -> str:
        return env_var_name(self.app, field)

    def describe(self, hidden_fields: Collection[str] = ()) -> dict[str, dict[str, Any]]:
        """
        Per-field ``{value, source, env_var, is_set, deploy_only, restart_required, secret}``.

        Redacted unless shown on purpose: ``value`` is the effective value only for a field
        that is neither secret nor ``deploy_only`` nor in *hidden_fields*; otherwise it is
        ``"**********"`` when set, ``None`` when not. A ``str`` URL or token an author forgot
        to type ``SecretStr`` still stays out of the API as long as it is deploy-only.
        Safe to serialise and return from an API.
        """
        model = type(self.values)
        dumped = self.values.model_dump(mode="json")
        out: dict[str, dict[str, Any]] = {}
        for name in model.model_fields:
            flags = field_flags(model, name)
            raw = getattr(self.values, name)
            value: Any = dumped.get(name)
            if flags["secret"] or flags["deploy_only"] or name in hidden_fields:
                value = REDACTED if raw is not None else None
            source = self.sources[name]
            out[name] = {
                "value": value,
                "source": source.value,
                "env_var": self.env_var(name),
                "is_set": raw is not None,
                **flags,
            }
        return out

    def __repr__(self) -> str:
        # model repr already masks SecretStr; spelled out so nothing ever leaks via logging.
        return f"ResolvedSettings(app={self.app!r}, values={self.values!r})"


def _decode_env(
    app: str, model: type[BaseModel], environ: Mapping[str, str]
) -> tuple[dict[str, Any], list[str]]:
    values: dict[str, Any] = {}
    problems: list[str] = []
    for name, info in model.model_fields.items():
        var = env_var_name(app, name)
        if var not in environ:
            continue
        raw = environ[var]
        if _is_json_typed(info.annotation):
            try:
                values[name] = json.loads(raw)
            except json.JSONDecodeError as exc:
                problems.append(f"{name}: {var} must be JSON for this field type ({exc.msg})")
                continue
        else:
            values[name] = raw
    return values, problems


def _field_for_error(loc: tuple[Any, ...]) -> str:
    return ".".join(str(p) for p in loc) if loc else "(model)"


def build_settings(
    app: str,
    model: type[BaseModel],
    config_values: Mapping[str, Any] | None = None,
    environ: Mapping[str, str] | None = None,
) -> ResolvedSettings:
    """
    Layer defaults ← *config_values* ← *environ* and validate against *model*.

    Raises :class:`AppSettingsError` listing *every* missing or invalid field, each with
    the env var that would set it.
    """
    import os

    env = os.environ if environ is None else environ
    config_values = dict(config_values or {})
    env_values, problems = _decode_env(app, model, env)
    merged = {**config_values, **env_values}
    try:
        values = model.model_validate(merged)
    except ValidationError as exc:
        for err in exc.errors():
            loc = err.get("loc", ())
            field = str(loc[0]) if loc else ""
            where = f" (set {env_var_name(app, field)} or app_settings.{app}.{field})" if field else ""
            if err["type"] == "missing":
                problems.append(f"{_field_for_error(loc)}: required{where}")
            elif err["type"] == "extra_forbidden":
                src = "env" if field in env_values else "config file"
                problems.append(f"{_field_for_error(loc)}: unknown setting (from {src})")
            else:
                problems.append(f"{_field_for_error(loc)}: {err['msg']}{where}")
    if problems:
        raise AppSettingsError(app, problems)

    sources = {
        name: SettingSource.ENV
        if name in env_values
        else SettingSource.CONFIG
        if name in config_values
        else SettingSource.DEFAULT
        for name in model.model_fields
    }
    return ResolvedSettings(app, values, sources)
