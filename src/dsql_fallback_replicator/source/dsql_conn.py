# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Connect to Aurora DSQL (requirement 2-5; design §14).

The replicator connects as ``source.database_role`` with IAM authentication: the Aurora DSQL
Python connector generates a token from the instance profile for every new connection, a
``DbConnect`` token for the dedicated role (default ``dfr_replicator``) and a
``DbConnectAdmin`` token for ``admin``.

``run`` needs DSQL only for the canary write and the periodic catalog refresh. Neither is on
the apply path: when DSQL is unreachable both only warn, and replication of what Kinesis
already holds goes on (17-6). TLS is always on and the certificate and host name are verified
(``verify-full``) against the Amazon Trust Services roots shipped in ``certs``.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Sequence
from typing import Any

import psycopg

from .. import calltrace, certs, readonly
from ..config.model import ReplicatorConfig
from ..errors import ReplicatorError
from ..logs import event
from ..redact import redact
from ..runnable import run_command
from ..target.db import TargetDb
from ..target.dialect import POSTGRESQL

CONNECT_TIMEOUT_SECONDS = 10
NETWORK_TIMEOUT_SECONDS = 60
DATABASE = "postgres"           # DSQL has one database per cluster
MAX_CONNECTION_AGE_SECONDS = 50 * 60    # DSQL closes every connection one hour after it was opened

_log = logging.getLogger(__name__)

# A connection DSQL refused or never answered: the network path, or the permission the
# preparation writes. next:'s label fits one line with "next: [admin shell] " (the 2026-12-18
# skeleton); connect_why says the rest.
CONNECT_ACTION = "check the path to DSQL, or run the preparation again"


def connect_why(role: str) -> str:
    """What a refused DSQL connection leaves to check, by ``source.database_role``: the network
    path, and the permission the preparation writes (``dsql:DbConnectAdmin`` for admin; for a
    dedicated role ``dsql:DbConnect`` and the role's mapping to the instance role)."""
    if role == "admin":
        return ("check this host's network path to the DSQL endpoint; its instance role needs dsql:DbConnectAdmin "
                "(source.database_role is admin), which the preparation writes")
    return ("check this host's network path to the DSQL endpoint, and that the database role is mapped to the "
            "instance role (AWS IAM GRANT; runbook, Database accounts); the instance role needs dsql:DbConnect, "
            "which the preparation writes")


class DsqlDb(TargetDb):
    """A DSQL connection that replaces itself before DSQL's one-hour limit closes it.

    DSQL ends every connection one hour after it was opened, whatever it is doing. Verification
    and snapshot keep one connection for hours, so a statement that would start a transaction on
    a connection older than ``max_age`` first closes it and opens a new one (with the same
    ``on_connect`` setup). Each DSQL read here is its own short transaction (DSQL ends a
    transaction after five minutes anyway): nothing spans the swap. Inside a transaction the
    connection is kept; the next statement after it ends renews it.
    """

    def __init__(self, connect: Callable[[], Any], description: str, *,
                 max_age: float = MAX_CONNECTION_AGE_SECONDS, clock: Callable[[], float] = time.monotonic) -> None:
        super().__init__(connect(), POSTGRESQL, description)
        self._connect = connect
        self._max_age = max_age
        self._clock = clock
        self._opened = clock()
        self._setup: list[Callable[[Any], None]] = []
        self.renewals = 0

    def on_connect(self, setup: Callable[[Any], None]) -> None:
        """Run ``setup`` on the psycopg connection now and on every connection that replaces it."""
        setup(self.raw)
        self._setup.append(setup)

    def _run(self, sql: str, params: Sequence[Any], fetch: bool) -> tuple[int, list[tuple[Any, ...]]]:
        self._renew_if_old()
        return super()._run(sql, params, fetch)

    def _renew_if_old(self) -> None:
        age = self._clock() - self._opened
        if age < self._max_age or self._pipeline is not None:
            return
        if self.raw.info.transaction_status != psycopg.pq.TransactionStatus.IDLE:
            return                  # in a transaction (or broken): not here
        fresh = self._connect()
        for setup in self._setup:
            setup(fresh)
        old, self.raw = self.raw, fresh
        self._opened = self._clock()
        self.renewals += 1
        try:
            old.close()
        except Exception:  # noqa: BLE001 - the old connection is done either way
            pass
        event(_log, logging.INFO, "DSQL connection renewed before DSQL's one-hour limit",
              age_seconds=int(age), renewals=self.renewals)


def open_dsql(cfg: ReplicatorConfig) -> TargetDb:
    src = cfg.source
    # The endpoint and the role: the item and the fact are labelled DSQL already (re-test Q-49).
    db = DsqlDb(lambda: _connect(cfg), f"{src.effective_endpoint} as {src.database_role}")
    # While a read-only command runs, _connect opened it read-only; its commit() rolls back.
    db.read_only = readonly.active() is not None
    return db


def _connect(cfg: ReplicatorConfig) -> Any:
    import aurora_dsql_psycopg

    src = cfg.source
    host = src.effective_endpoint
    kwargs: dict[str, Any] = dict(
        host=host,
        user=src.database_role,
        region=src.effective_region,
        dbname=DATABASE,
        sslmode="verify-full",          # DSQL endpoints chain to Amazon Root CA 1
        sslrootcert=src.tls_ca_file or certs.path(certs.AMAZON_TRUST_ROOTS),
        connect_timeout=CONNECT_TIMEOUT_SECONDS,
        application_name="dsql-fallback-replicator",
        keepalives=1,
        keepalives_idle=NETWORK_TIMEOUT_SECONDS // 2,
        keepalives_interval=NETWORK_TIMEOUT_SECONDS // 6,
        keepalives_count=3,
        tcp_user_timeout=NETWORK_TIMEOUT_SECONDS * 1000,
    )
    try:
        with calltrace.connect("dsql", host, 5432):
            raw = aurora_dsql_psycopg.connect(**kwargs)
    except (psycopg.Error, OSError, ValueError) as exc:
        said = redact(str(exc)).strip() or type(exc).__name__
        raise ReplicatorError(
            f"cannot connect to Aurora DSQL {host} as {src.database_role}",
            # What to check, and the permission the preparation writes, is the why's last line
            # (--verbose and the record): next:'s label is one line (the 2026-12-18 skeleton).
            why=f"{said}\n{connect_why(src.database_role)}",
            # Lowercase fragments; the script that writes the permission, with its command (the
            # 2026-12-07 output review, X4 and STYLE rule 6: the preparation for DSQL).
            action=CONNECT_ACTION,
            commands=(run_command("prepare"),),
        ) from None
    except Exception as exc:  # noqa: BLE001 - botocore token errors have no common base we can import cheaply
        raise ReplicatorError(
            f"cannot create an IAM authentication token for Aurora DSQL {host}",
            why=redact(str(exc)).strip() or type(exc).__name__,
            action="check this host's AWS credentials (its instance role) and source.region",
        ) from None
    if readonly.active() is not None:
        # A read-only command (design S2, §3.3): every transaction begins BEGIN READ ONLY. DSQL takes
        # no default_transaction_read_only as a session parameter, so this is the only setting there.
        raw.read_only = True
    return raw
