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
    AppTask,
    JobbersApp,
    LifecycleHook,
    get_installed_apps,
)

__all__ = [
    "APP_NAME_RE",
    "PROCESS_NAMES",
    "AppCollisionError",
    "AppDefinitionError",
    "AppError",
    "AppTask",
    "JobbersApp",
    "LifecycleHook",
    "get_installed_apps",
]
