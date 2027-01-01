"""
What a failure means to the ``csv`` app: a bad row, a reason to try again, or neither.

The one place that decides, because each wrong answer loses data quietly: a passing fault taken
for a bad row drops the row, and a permanent one retried runs an import twice.
"""

from __future__ import annotations

import errno
import socket
import sqlite3

from sqlalchemy.exc import DataError, DBAPIError, IntegrityError, OperationalError

__all__ = ["InterruptedImportError", "TransientCsvError", "is_row_fault", "is_transient", "reason"]


class TransientCsvError(Exception):
    """A lost or refused connection, or a lost race for a lock: the task retries it."""


class InterruptedImportError(Exception):
    """An ``insert`` import stopped after it may have written rows: retrying could write them twice."""


#: SQLSTATEs that may not happen again, besides class 08 (connection): serialization failure,
#: deadlock, too many connections, lock not available, and a server shut down, crashed or starting.
_TRANSIENT_STATES = frozenset({"40001", "40P01", "53300", "55P03", "57P01", "57P02", "57P03"})

#: What SQLSTATEs that blame the data start with: bad value, broken constraint, view check, a
#: value too large (for an index, say), a trigger's RAISE EXCEPTION, and a syntax error, which is
#: how a malformed tsvector or jsonpath is reported (the app's own SQL does not vary with the data).
_ROW_STATES = ("22", "23", "44", "54000", "P0001", "42601")

_UNREACHABLE = frozenset(
    getattr(errno, name)
    for name in ("EHOSTUNREACH", "EHOSTDOWN", "ENETUNREACH", "ENETDOWN", "ENETRESET")
    if hasattr(errno, name)
)


def _sqlstate(exc: BaseException) -> str:
    """Return the SQLSTATE of *exc* or of the driver's error inside it, or ''."""
    inner = exc.orig if isinstance(exc, DBAPIError) else exc
    return str(getattr(inner, "sqlstate", None) or "")


def is_transient(exc: BaseException) -> bool:
    """
    Whether *exc* may not happen again, so that trying again is worth it.

    A SQLSTATE decides where there is one: a driver's own exceptions can arrive unwrapped
    (SQLAlchemy does not translate what asyncpg raises on connecting or while streaming).
    """
    if state := _sqlstate(exc):
        return state.startswith("08") or state in _TRANSIENT_STATES
    inner = exc.orig if isinstance(exc, DBAPIError) else exc
    if isinstance(inner, sqlite3.Error):
        # Its OperationalError covers everything from a locked file to a missing table. The low
        # byte is the error; the rest says which kind of it.
        return (getattr(inner, "sqlite_errorcode", 0) & 0xFF) in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)
    if isinstance(exc, DBAPIError):
        return (
            exc.connection_invalidated
            or isinstance(exc, OperationalError)
            or isinstance(exc.orig, (ConnectionError, socket.gaierror))
        )
    if isinstance(exc, (ConnectionError, socket.gaierror)):
        return True
    if not isinstance(exc, OSError):
        return False
    # asyncio's error when a host has several addresses and each one failed has no errno.
    several = type(exc) is OSError and exc.errno is None and str(exc).startswith("Multiple exceptions")
    return several or exc.errno in _UNREACHABLE


def is_row_fault(exc: BaseException) -> bool:
    """Whether the database refused the data itself, so that another row may still be accepted."""
    if state := _sqlstate(exc):
        return state.startswith(_ROW_STATES)
    if isinstance(exc, DBAPIError):
        # asyncpg checks values before sending them; its error for a bad one is a ValueError too.
        cause = exc.orig.__cause__ if exc.orig is not None else None
        return isinstance(exc, (IntegrityError, DataError)) or isinstance(cause, ValueError)
    return isinstance(exc, OverflowError)  # sqlite3, for an integer over 64 bits


def reason(exc: BaseException) -> str:
    """Return the database's own message for *exc*, on one line; its type if it has none."""
    inner: BaseException = exc
    if isinstance(exc, DBAPIError) and exc.orig is not None:
        inner = exc.orig.__cause__ or exc.orig
    return " ".join(str(inner).split()) or type(inner).__name__
