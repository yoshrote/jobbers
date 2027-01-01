"""
Reference applications shipped with Jobbers.

Each subpackage is a :class:`jobbers.apps.JobbersApp` registered as a ``jobbers.apps``
entry point, so it is loaded by name (``--app email``) exactly as a third-party app is.
Its third-party dependencies are an extra of the same name (``pip install "jobbers[email]"``).
"""
