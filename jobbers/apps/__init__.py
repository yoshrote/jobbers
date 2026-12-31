"""
Jobbers applications: distributable bundles of tasks, settings and migrations.

See ``docs/applications.md``.
"""

from jobbers.apps.app import (
    APP_NAME_RE,
    PROCESS_NAMES,
    AppCollisionError,
    AppDefinitionError,
    AppError,
    AppRouter,
    AppSettingsNotConfiguredError,
    AppTask,
    JobbersApp,
    LifecycleHook,
    SampleDag,
    SampleQueue,
    get_installed_apps,
)
from jobbers.apps.settings import (
    AppSettings,
    AppSettingsError,
    ResolvedSettings,
    SecretStr,
    SettingSource,
    setting,
)

__all__ = [
    "APP_NAME_RE",
    "PROCESS_NAMES",
    "AppCollisionError",
    "AppDefinitionError",
    "AppError",
    "AppSettings",
    "AppSettingsError",
    "AppSettingsNotConfiguredError",
    "AppRouter",
    "AppTask",
    "JobbersApp",
    "LifecycleHook",
    "ResolvedSettings",
    "SampleDag",
    "SampleQueue",
    "SecretStr",
    "SettingSource",
    "get_installed_apps",
    "setting",
]
