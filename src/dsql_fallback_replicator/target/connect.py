# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Open a target connection. The single place that creates target connections (design D19).

Task 5.1 extends this with the connection pool and replication session settings.
Every connection here is TLS (unless explicitly disabled for a loopback test host)
and verified to be on the writer before it is returned.

A target that cannot be reached, or answers read-only during a failover, raises
``TargetUnavailable``: the apply path retries it without a limit (8-1, 8-2, D44). An
authentication failure reads the credentials once more before it fails (2-4-1, D45).

The notes say what this command can check, never that run retries: init and the admin commands
are not retried (errors.RUN_RESTARTS is for run alone). A name that does not resolve, a target
that answers but takes no connection, and one that does not answer get their own notes; a
refused login says so in its first line, ``the target refused the login of dfr_run (user or
password)`` (the 2026-12-07 output review, findings E6 and E7). The notes are lowercase fragments
(STYLE rule 2, X4).
"""

from __future__ import annotations

import ipaddress
from typing import Any

import mysql.connector
import psycopg
from mysql.connector.constants import ClientFlag

from .. import calltrace, certs, readonly
from ..config.model import CredentialsConfig, TargetConfig
from ..errors import ReplicatorError, TargetUnavailable
from ..redact import redact
from ..runnable import Command, config_show
from .credentials import CredentialResolver, ResolvedCredentials
from .db import TargetDb
from .dialect import dialect_for

CONNECT_TIMEOUT_SECONDS = 10
# A dead network path becomes an error within this time (requirement 7-11). PostgreSQL uses
# TCP_USER_TIMEOUT and keepalives; MySQL Connector/Python uses socket read/write timeouts.
NETWORK_TIMEOUT_SECONDS = 60
# While a read-only command runs (readonly.active(), design S2 §3.3) every connection opened here is
# read-only at the server: PostgreSQL refuses a write with SQLSTATE 25006, MySQL with ER 1792.
PG_READ_ONLY_OPTION = " -c default_transaction_read_only=on"
MYSQL_READ_ONLY = "SET SESSION TRANSACTION READ ONLY"


def open_target(
    target: TargetConfig,
    credentials: CredentialsConfig,
    *,
    resolver: CredentialResolver,
    region: str,
    application_name: str = "dsql-fallback-replicator",
    network_timeout: float = NETWORK_TIMEOUT_SECONDS,
) -> TargetDb:
    """A writer connection. Raises ``TargetUnavailable`` when the target cannot be reached or is
    read-only (retried without a limit by the apply path, D44) and ``ReplicatorError`` for errors
    that retrying cannot fix (credentials, unknown database, TLS configuration)."""
    port = target.effective_port
    # PostgreSQL: the database too. A wrong target.database connects fine (postgres exists on
    # every server) and only shows as every DSQL table missing on the target.
    where = f"{target.host}:{port}" + ("" if target.engine == "aurora-mysql" else f"/{target.database}")
    for attempt in (1, 2):
        creds = resolver.resolve(credentials, host=target.host, port=port, region=region)
        try:
            with calltrace.attempt(attempt):      # the trace line's attempt (other5)
                if target.engine == "aurora-postgresql":
                    raw = _connect_postgresql(target, port, creds, application_name, network_timeout)
                else:
                    raw = _connect_mysql(target, port, creds, network_timeout)
            break
        except (psycopg.Error, mysql.connector.Error, OSError) as exc:
            kind = failure_kind(exc)
            if kind == AUTH and attempt == 1:
                # A rotated secret: read the credentials again and retry once (2-4-1, D45). A password_env
                # variable reads the same again; the action then points at the environment file. A
                # resolver that keeps the secret (a status watch's, other32) reads it again too.
                forget = getattr(resolver, "forget", None)
                if callable(forget):
                    forget()
                continue
            why = redact(str(exc)).strip() or type(exc).__name__
            what = f"cannot connect to the target {where} as {creds.username}"
            # The runbook's codes (the JSON error document's error.code: the review of batch D, D-C1).
            if kind == UNAVAILABLE:
                note, commands = unreachable_note(exc, why, port)
                unavailable = TargetUnavailable(what, why=why, action=note, commands=commands,
                                                code=TARGET_UNREACHABLE)
                # A server that does not answer at all (no name or busy case): the host's access to a
                # database that exists now may not be granted yet (batch F, host_state.access_step).
                if note == no_answer_note(port):
                    unavailable.detail_kind = NO_ANSWER
                raise unavailable from None
            if kind == AUTH:
                # The outcome first: the login was refused, not the network (E7).
                note, commands = resolver.auth_failure_remedy(credentials, creds.username)
                refused = "IAM token" if creds.iam else "user or password"
                raise ReplicatorError(f"the target refused the login of {creds.username} ({refused})",
                                      why=f"{_speaker(target)} said: {why}", action=note, code=TARGET_LOGIN,
                                      commands=commands, detail=f"{where} as {creds.username}: {why}") from None
            raise ReplicatorError(what, why=why, action="check target.host and its port, the database name, the TLS "
                                                         "settings and the credentials: which file sets them",
                                  commands=(config_show("target"),)) from None
    read_only = readonly.active() is not None
    db = TargetDb(raw, dialect_for(target.engine), f"{where} as {creds.username}", read_only=read_only)
    try:
        if read_only and db.dialect.is_mysql:
            # Every later transaction of the session, DDL included, is refused at the server (ER 1792).
            db.execute(MYSQL_READ_ONLY)
        _require_tls(db, target)
        _require_writer(db)
        db.rollback()
    except BaseException:
        db.close()
        raise
    return db


def _connect_postgresql(target: TargetConfig, port: int, creds: ResolvedCredentials, application_name: str,
                        network_timeout: float) -> Any:
    sslmode = {"require": "require", "verify-full": "verify-full", "disable": "disable"}[target.tls]
    kwargs: dict[str, Any] = dict(
        host=target.host,
        port=port,
        dbname=target.database,
        user=creds.username,
        password=creds.password,
        sslmode=sslmode,
        connect_timeout=CONNECT_TIMEOUT_SECONDS,
        application_name=application_name,
        # extra_float_digits 1 (the default since PostgreSQL 12) prints a real or double with the
        # fewest digits that read back as the same value. A database or role default of 0 would
        # print 6 and 15 digits: verify would report equal floats as different, and the text that
        # delete-then-insert reads back would round the columns DSQL does not have.
        options="-c TimeZone=UTC -c extra_float_digits=1",
        # Detect a dead network path; server-side timeouts cannot (requirement 7-11).
        keepalives=1,
        keepalives_idle=max(1, int(network_timeout / 2)),
        keepalives_interval=max(1, int(network_timeout / 6)),
        keepalives_count=3,
        tcp_user_timeout=int(network_timeout * 1000),
    )
    if target.tls == "verify-full":
        kwargs["sslrootcert"] = target.tls_ca_file or certs.path(certs.RDS_BUNDLE)
    read_only = readonly.active() is not None
    if read_only:
        kwargs["options"] += PG_READ_ONLY_OPTION
    with calltrace.connect("postgresql", target.host, port):
        raw = psycopg.connect(**kwargs)
    if read_only:
        raw.read_only = True        # and each transaction begins BEGIN READ ONLY
    return raw


def _connect_mysql(target: TargetConfig, port: int, creds: ResolvedCredentials, network_timeout: float) -> Any:
    kwargs: dict[str, Any] = dict(
        read_timeout=int(network_timeout),
        write_timeout=int(network_timeout),
        host=target.host,
        port=port,
        user=creds.username,
        password=creds.password,
        use_pure=True,  # design D11
        autocommit=False,
        charset="utf8mb4",
        time_zone="+00:00",
        connection_timeout=CONNECT_TIMEOUT_SECONDS,
        # Affected-row counts must mean "rows changed" for winner detection (design §3.4).
        client_flags=[-ClientFlag.FOUND_ROWS],
        ssl_disabled=target.tls == "disable",
    )
    if target.tls == "verify-full":
        kwargs.update(ssl_ca=target.tls_ca_file or certs.path(certs.RDS_BUNDLE), ssl_verify_cert=True,
                      ssl_verify_identity=True)
    if creds.iam:
        kwargs["auth_plugin"] = "mysql_clear_password"
    with calltrace.connect("mysql", target.host, port):
        return mysql.connector.connect(**kwargs)


# The target answered without TLS, or as a read-only instance: next:'s label, on one line with
# "next: [host] " (the 2026-12-18 skeleton), and the rest of the note as the why's last line
# (--verbose and the record).
TLS_ACTION = "enable TLS on the target, or check the network path"
TLS_WHY = "the server did not negotiate TLS; Aurora has it on by default"
WRITER_ACTION = "run it again in a minute, or check target.host"
WRITER_WHY = ("the writer may be moving (a failover); if it lasts, target.host may not be the cluster's writer "
              "endpoint (dfr config target.host says which file sets it)")


def _require_tls(db: TargetDb, target: TargetConfig) -> None:
    """PostgreSQL enforces sslmode itself; MySQL Connector/Python may fall back to plaintext."""
    if target.tls == "disable" or not db.dialect.is_mysql:
        return
    row = db.fetchone("SHOW SESSION STATUS LIKE 'Ssl_cipher'")
    if not row or not row[1]:
        raise ReplicatorError(
            f"the connection to {db.description} is not encrypted",
            # next:'s label on one line (the 2026-12-18 skeleton); the rest is the why's.
            why=TLS_WHY,
            action=TLS_ACTION,
        )


def _require_writer(db: TargetDb) -> None:
    if db.dialect.is_mysql:
        row = db.fetchone("SELECT @@global.read_only, @@global.innodb_read_only")
        read_only = bool(row and (int(row[0]) or int(row[1])))
    else:
        row = db.fetchone("SELECT pg_is_in_recovery()")
        read_only = bool(row and row[0])
    if read_only:
        # The endpoint last in why: first in the verdict it left "error:" alone on its line (E20).
        raise TargetUnavailable(
            "the target answers as a read-only instance, not the writer",
            why=f"the replicator writes, so it must connect to the writer; it reached {db.description}\n"
                f"{WRITER_WHY}",
            # What this command can check; run's caller says that run retries (E6, the review of K1).
            # next:'s label on one line (the 2026-12-18 skeleton); the failover is the why's.
            action=WRITER_ACTION,
            commands=(config_show("target.host"),),
            failover=True, code=TARGET_UNREACHABLE,
        )


UNAVAILABLE = "unavailable"   # retry: network, refused, shutting down, too many connections
# The runbook's codes of a target that does not answer as the writer, and of a refused login.
TARGET_UNREACHABLE = "target_unreachable"
TARGET_LOGIN = "target_login"
# ``detail_kind`` of a target that does not answer (a connect timeout or refusal), not a name that
# does not resolve or a server that answers but takes no connection.
NO_ANSWER = "no_answer"
AUTH = "auth"                 # read the credentials again once, then fail
OTHER = "other"               # retrying cannot fix it: unknown database, TLS or access configuration

# libpq reports connection failures without a SQLSTATE; the server's FATAL message tells them apart.
_PG_UNAVAILABLE = ("the database system is", "too many clients", "remaining connection slots",
                   "terminating connection", "cannot connect now")
_PG_CONFIGURATION = ("does not exist", "no pg_hba.conf entry", "does not support ssl", "certificate",
                     "permission denied")
_MYSQL_UNAVAILABLE = {1040, 1053, 4031}         # too many connections, shutting down, disconnected
_MYSQL_CONFIGURATION = {2026, 2059, 2061}       # TLS, auth plugin, secure transport required


def _speaker(target: TargetConfig) -> str:
    """Who refused the login, in its why: the cluster of an endpoint (``dfr-example-clone``), an
    address as it is (``10.0.1.25``, not ``10``; the review of K1, E7)."""
    try:
        ipaddress.ip_address(target.host.strip("[]"))
    except ValueError:
        return target.host_label
    return target.host


# A host name that does not resolve: MySQL's 2005 and errno -2/8 (getaddrinfo), libpq's own words.
_NOT_RESOLVED = ("could not translate host name", "failed to resolve host", "name or service not known",
                 "nodename nor servname", "temporary failure in name resolution", "unknown mysql server host",
                 "errno -2)", "errno 8:", "errno -3)", "errno 11001")


def unreachable_note(exc: BaseException, why: str, port: int) -> tuple[str, tuple[Command, ...]]:
    """The note for a target that cannot be reached (E6): a name that does not resolve (a typo, a
    deleted cluster, or this host's DNS), a server that answers but takes no connection now (a
    restart, a failover, too many connections), or one that does not answer (the security group)."""
    text = why.lower()
    if (isinstance(exc, mysql.connector.Error) and exc.errno == 2005) or any(word in text for word in _NOT_RESOLVED):
        return ("target.host does not resolve: check it for a typo or a deleted cluster (which file sets it), or "
                "this host's DNS", (config_show("target.host"),))
    busy = isinstance(exc, mysql.connector.Error) and (exc.errno or 0) in _MYSQL_UNAVAILABLE
    if busy or (isinstance(exc, psycopg.Error) and any(marker in text for marker in _PG_UNAVAILABLE)):
        return ("the target answered but takes no connection now (a restart, a failover or too many connections): "
                "run it again in a minute", ())
    return no_answer_note(port), ()


def no_answer_note(port: int) -> str:
    """``unreachable_note``'s note for a server that does not answer (its ``detail_kind`` is
    ``NO_ANSWER``)."""
    return f"check that the cluster is available and that its security group lets this host in on port {port}"


def failure_kind(exc: BaseException) -> str:
    """How a failed connection attempt is handled (design D44, D45)."""
    if isinstance(exc, mysql.connector.Error):
        errno = exc.errno or 0
        if errno == 1045:
            return AUTH
        if errno in _MYSQL_UNAVAILABLE or (2000 <= errno < 3000 and errno not in _MYSQL_CONFIGURATION):
            return UNAVAILABLE
        return OTHER
    if isinstance(exc, psycopg.Error):
        message = str(exc).lower()
        if "authentication failed" in message:
            return AUTH
        if any(marker in message for marker in _PG_UNAVAILABLE):
            return UNAVAILABLE
        if "fatal:" in message or any(marker in message for marker in _PG_CONFIGURATION):
            return OTHER
        return UNAVAILABLE       # refused, timed out, host name not resolved: the network path
    return UNAVAILABLE           # OSError
