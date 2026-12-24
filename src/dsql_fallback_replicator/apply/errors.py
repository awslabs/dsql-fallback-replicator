# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""One classifier for every error on the apply path (requirements 8-1, 8-3; design §4).

Four classes:
- ``transient``: retry the whole batch after a backoff. Lost target connections retry
  without limit (the Kinesis retention period is the real limit); other transient errors
  are promoted to ``permanent`` after ``retry.max_retries``.
- ``hold``: a non-PK UNIQUE conflict that another record will resolve (design §3.9).
- ``permanent``: this record cannot be applied; isolate it and dead-letter it.
- ``fatal``: stop ``run``.

Unknown errors are ``transient`` and therefore promoted after ``max_retries``.
The rules are tables so tests can walk every entry.

``explain()`` turns a driver or file error that reached the command line into one the operator
can act on (a lost connection, a missing privilege, a file the command could not read or write);
anything else is a real bug, and the CLI says so. The classifier's codes (``pg:connection``,
``mysql:2013``) stay out of the verdict line: a MySQL error number goes in why, as ``(MySQL error
2013)``; a missing file is not an owner-and-mode problem (the 2026-12-07 output review, E16).
"""

from __future__ import annotations

import os
from dataclasses import dataclass, replace
from enum import Enum
from typing import Optional

import mysql.connector
import psycopg

from ..errors import ReplicatorError, TargetUnavailable
from ..mapping.pk import PkError
from ..record.decode import DecodeError
from ..record.envelope import EnvelopeError
from ..runnable import dfr
from ..source.kinesis import KinesisError
from .encoding import EncodeError


class ErrorClass(str, Enum):
    TRANSIENT = "transient"
    HOLD = "hold"
    PERMANENT = "permanent"
    FATAL = "fatal"


@dataclass(frozen=True)
class Classified:
    cls: ErrorClass
    code: str                    # "pg:23505", "mysql:1062", or an application code
    message: str
    connection: bool = False     # the connection is gone: retry without limit, drop the connection
    failover: bool = False       # the server is read-only or shutting down: drop every pooled connection
    catalog_refresh: bool = False  # a column or table is unknown: re-read the target catalog (17-11-2)

    def promoted(self) -> "Classified":
        return replace(self, cls=ErrorClass.PERMANENT, message=f"{self.message} (still failing after retries)")


@dataclass(frozen=True)
class Rule:
    cls: ErrorClass
    connection: bool = False
    failover: bool = False
    catalog_refresh: bool = False


T = Rule(ErrorClass.TRANSIENT)
T_CONN = Rule(ErrorClass.TRANSIENT, connection=True)
T_FAILOVER = Rule(ErrorClass.TRANSIENT, connection=True, failover=True)
HOLD = Rule(ErrorClass.HOLD)
P = Rule(ErrorClass.PERMANENT)
P_REFRESH = Rule(ErrorClass.PERMANENT, catalog_refresh=True)
F = Rule(ErrorClass.FATAL)
F_REFRESH = Rule(ErrorClass.FATAL, catalog_refresh=True)

# SQLSTATE: exact codes first, then two-character classes.
PG_CODES: dict[str, Rule] = {
    "40001": T,            # serialization failure
    "40P01": T,            # deadlock
    "55P03": T,            # lock not available
    "57014": T,            # statement timeout / cancel
    "57P01": T_FAILOVER,   # admin shutdown (failover)
    "57P02": T_FAILOVER,   # crash shutdown
    "57P03": T_FAILOVER,   # cannot connect now
    "25006": T_FAILOVER,   # read-only transaction: connected to a reader during failover
    "25P03": T_CONN,       # idle_in_transaction_session_timeout ended the session (7-11)
    "57P05": T_CONN,       # idle_session_timeout ended the session
    "23505": HOLD,         # unique violation
    "23502": P,            # not null
    "23514": P,            # check
    "23503": F,            # foreign key: FK checks should be off, so the session is misconfigured
    "42703": P_REFRESH,    # undefined column
    "42P01": F_REFRESH,    # undefined table
    "42501": F,            # insufficient privilege
    "42804": P,            # datatype mismatch
}
PG_CLASSES: dict[str, Rule] = {
    "08": T_CONN,          # connection exception
    "53": T,               # insufficient resources
    "22": P,               # data exception
    "28": F,               # invalid authorization
    "3D": F,               # invalid catalog name (database)
    "XX": T,               # internal error
}

MYSQL_CODES: dict[int, Rule] = {
    1040: T_CONN,          # too many connections
    1053: T_FAILOVER,      # server shutdown in progress
    1205: T,               # lock wait timeout
    1213: T,               # deadlock
    3024: T,               # max_execution_time exceeded
    1290: T_FAILOVER,      # --read-only
    1792: T_FAILOVER,      # read-only transaction
    1836: T_FAILOVER,      # read-only mode
    4031: T_CONN,          # disconnected by the server after wait_timeout (7-11)
    2002: T_CONN, 2003: T_CONN, 2005: T_CONN, 2006: T_CONN, 2013: T_CONN, 2055: T_CONN,
    1062: HOLD,            # duplicate entry (PRIMARY is reclassified below)
    1048: P,               # column cannot be null
    1264: P,               # out of range
    1265: P,               # data truncated
    1292: P,               # incorrect datetime value
    1366: P,               # incorrect string value
    1367: P,               # illegal value
    1406: P,               # data too long
    1411: P,               # incorrect value for function
    1690: P,               # value out of range
    3140: P,               # invalid JSON
    3819: P,               # check constraint violated
    4025: P,               # constraint failed
    1451: F, 1452: F,      # foreign key: FK checks should be off
    1054: P_REFRESH,       # unknown column
    1146: F_REFRESH,       # table does not exist
    1045: F, 1142: F, 1227: F, 1044: F,   # access denied
    1049: F,               # unknown database
}


class FatalApplyError(ReplicatorError):
    """An apply error that must stop run."""


def is_connection_loss(exc: BaseException) -> bool:
    """The target is out of reach (unreachable, read-only, connection dropped): retry, never give up."""
    if not isinstance(exc, Exception):
        return False
    classified = classify(exc)
    return classified.cls is ErrorClass.TRANSIENT and classified.connection


def classify(exc: BaseException) -> Classified:
    message = str(exc).strip() or type(exc).__name__
    if isinstance(exc, (DecodeError, EncodeError, EnvelopeError, PkError)):
        code = getattr(exc, "code", type(exc).__name__)
        return Classified(ErrorClass.PERMANENT, str(code), message)
    if isinstance(exc, psycopg.Error):
        return _postgresql(exc, message)
    if isinstance(exc, mysql.connector.Error):
        return _mysql(exc, message)
    if isinstance(exc, KinesisError):
        return Classified(ErrorClass.TRANSIENT, f"kinesis:{type(exc).__name__}", message)
    if isinstance(exc, TargetUnavailable):
        # Unreachable or read-only (failover): retry without a limit (8-1, 8-2, D44).
        return Classified(ErrorClass.TRANSIENT, "target:read-only" if exc.failover else "target:unreachable",
                          message, connection=True, failover=exc.failover)
    if isinstance(exc, ReplicatorError):
        if type(exc).__name__ == "PoolExhausted":
            # A busy pool says nothing about the records: retry without limit, never dead-letter.
            return Classified(ErrorClass.TRANSIENT, "PoolExhausted", message, connection=True)
        return Classified(ErrorClass.FATAL, type(exc).__name__, message)
    if isinstance(exc, (ConnectionError, TimeoutError)):
        return Classified(ErrorClass.TRANSIENT, type(exc).__name__, message, connection=True)
    return Classified(ErrorClass.TRANSIENT, f"unclassified:{type(exc).__name__}", message)


def _postgresql(exc: psycopg.Error, message: str) -> Classified:
    state: Optional[str] = exc.sqlstate
    if state is None:
        if isinstance(exc, (psycopg.OperationalError, psycopg.InterfaceError)):
            return Classified(ErrorClass.TRANSIENT, "pg:connection", message, connection=True)
        return Classified(ErrorClass.TRANSIENT, "pg:unknown", message)
    rule = PG_CODES.get(state) or PG_CLASSES.get(state[:2])
    if rule is None:
        return Classified(ErrorClass.TRANSIENT, f"pg:{state}", message)
    return Classified(rule.cls, f"pg:{state}", message, rule.connection, rule.failover, rule.catalog_refresh)


def _mysql(exc: mysql.connector.Error, message: str) -> Classified:
    errno = exc.errno
    if errno is None or errno == -1:
        if isinstance(exc, (mysql.connector.errors.OperationalError, mysql.connector.errors.InterfaceError)):
            return Classified(ErrorClass.TRANSIENT, "mysql:connection", message, connection=True)
        return Classified(ErrorClass.TRANSIENT, "mysql:unknown", message)
    rule = MYSQL_CODES.get(errno)
    if errno == 1062 and "PRIMARY" in message:
        # A primary-key duplicate cannot come from reordering (the watermark lock orders writers);
        # retry, and let the retry limit promote it if it persists.
        rule = T
    if rule is None:
        if 2000 <= errno < 3000:   # client-side errors: lost connection, timeouts
            return Classified(ErrorClass.TRANSIENT, f"mysql:{errno}", message, connection=True)
        return Classified(ErrorClass.TRANSIENT, f"mysql:{errno}", message)
    return Classified(rule.cls, f"mysql:{errno}", message, rule.connection, rule.failover, rule.catalog_refresh)


# --------------------------------------------------------------------------- explained to the operator

# The driver's codes for a missing privilege: PostgreSQL's insufficient_privilege; MySQL's access
# denied to a database (1044), to a table (1142) and for an operation (1227: SUPER or another).
PRIVILEGE_CODES = frozenset({"pg:42501", "mysql:1044", "mysql:1142", "mysql:1227"})
_FILE_ERRORS = (PermissionError, FileNotFoundError, IsADirectoryError)


def _driver_text(exc: BaseException) -> str:
    """What the driver says, without its context lines: PostgreSQL's primary message, MySQL's msg."""
    diag = getattr(exc, "diag", None)
    primary = getattr(diag, "message_primary", None) if diag is not None else None
    text = primary or getattr(exc, "msg", None) or str(exc)
    return (str(text).strip().splitlines() or [type(exc).__name__])[0]


def _file_verb(exc: OSError) -> str:
    """read or write: a missing file or a directory was to be read; a file that is there and
    readable, or one that would have been created, was to be written."""
    if not isinstance(exc, PermissionError):
        return "read"
    path = str(exc.filename)
    return "read" if os.path.exists(path) and not os.access(path, os.R_OK) else "write"


def explain(exc: BaseException, *, account: Optional[str] = None) -> Optional[ReplicatorError]:
    """An error a command did not catch, as one the operator can act on; None for a real bug.

    The CLI's last-resort handler and ``status`` show it instead of "unexpected internal error":
    a lost connection to the target (a failover, the network), a privilege the account lacks
    (``account``: its name, when the caller knows it), and a file the command could not read or
    write. A ``ReplicatorError`` is explained already: it comes back as it is."""
    if isinstance(exc, ReplicatorError):
        return exc
    driver = isinstance(exc, (psycopg.Error, mysql.connector.Error))
    if driver or isinstance(exc, ConnectionError):
        classified = classify(exc)
        if classified.code in PRIVILEGE_CODES:
            who = account or "the replicator's account"
            return ReplicatorError(f"{who} lacks a privilege: {_driver_text(exc)}",
                                   action="grant it; this prints the grants", commands=(dfr("setup", "sql"),))
        if classified.connection:
            errno = getattr(exc, "errno", None) if isinstance(exc, mysql.connector.Error) else None
            number = f" (MySQL error {errno})" if isinstance(errno, int) and errno > 0 else ""
            return TargetUnavailable("the connection to the target was lost", why=_driver_text(exc) + number,
                                     action="the target may be failing over or out of reach: run it again in a "
                                            "minute",
                                     commands=(dfr("status"),))
        return None
    if isinstance(exc, _FILE_ERRORS) and exc.filename:
        if isinstance(exc, PermissionError):
            note = "the dfr wrapper runs commands as the service user: check the file's owner and mode"
        elif isinstance(exc, IsADirectoryError):
            note = "it is a directory: check the path"
        else:
            note = "the file is not there: check the path (its owner and mode do not matter here)"
        return ReplicatorError(f"cannot {_file_verb(exc)} {exc.filename}: {exc.strerror or type(exc).__name__}",
                               action=note)
    return None
