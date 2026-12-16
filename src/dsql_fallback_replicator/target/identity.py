# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The target's identity: which Aurora cluster ``target.host`` reaches (design D5).

The host has no RDS read permission, on purpose, so the identity comes from SQL the clone answers:
the writer instance, the cluster's members and when the server started. A failover changes the
writer, so one instance id cannot be the identity; the member set survives one. The first init that
passes records the identity in ``status_cache`` (IDENTITY_KEY); later inits, run and the rollback
compare the server they reach with it.

The first init also checks that ``target.host`` reaches the clone ``dfr setup clone`` made, when the
value came from its drop-in (``first_init_check``). A server that is not Aurora (the local test
databases) answers none of the identity queries: it is judged by host, port and database.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Literal, Optional

from ..config.model import ReplicatorConfig
from ..supervisor.gc import get_status, put_status
from .db import TargetDb, as_utc

IDENTITY_KEY = "target_identity"           # status_cache

State = Literal["same", "other", "unknown", "unrecorded", "clone", "not_clone", "manual", "existing"]
Mark = Literal["ok", "warn", "fail", "info"]


@dataclass(frozen=True)
class ServerIdentity:
    instance: Optional[str]                # PG aurora_db_instance_identifier(); MySQL @@aurora_server_id
    members: tuple[str, ...]               # PG: SELECT server_id FROM aurora_replica_status();
                                           # MySQL: SELECT server_id FROM information_schema.replica_host_status
    started_at: Optional[datetime]         # PG pg_postmaster_start_time(); MySQL now() - Uptime

    @property
    def aurora(self) -> bool:
        return self.instance is not None or bool(self.members)


@dataclass(frozen=True)
class IdentityRecord:
    host: str
    port: int
    database: Optional[str]
    server: ServerIdentity
    recorded_at: datetime


@dataclass(frozen=True)
class IdentityCheck:
    state: State
    mark: Mark
    code: str                              # target_same | target_changed | target_unsure | target_unrecorded |
                                           # target_clone | target_not_clone | target_manual | target_existing
    text: str


# --------------------------------------------------------------------------- reading the server


def _query(db: TargetDb, sql: str) -> Optional[list[tuple[Any, ...]]]:
    """Rows of a query that fails on some servers, or None. Never leaves the transaction broken. When
    the rollback fails too, the connection is gone: the query's own error is raised."""
    try:
        rows = db.fetchall(sql)
    except Exception as exc:  # noqa: BLE001 - not Aurora, or not allowed: the identity is then unknown
        try:
            db.rollback()
        except Exception:  # noqa: BLE001
            raise exc from None
        return None
    db.rollback()
    return rows


def _first(rows: Optional[list[tuple[Any, ...]]], column: int = 0) -> Any:
    return rows[0][column] if rows and len(rows[0]) > column else None


def _name(value: Any) -> Optional[str]:
    if value is None:
        return None
    text = (value.decode() if isinstance(value, (bytes, bytearray)) else str(value)).strip()
    return text or None


def _members(rows: Optional[list[tuple[Any, ...]]]) -> tuple[str, ...]:
    names = {_name(row[0]) for row in rows or () if row}
    return tuple(sorted(n for n in names if n))


def _uptime_start(rows: Optional[list[tuple[Any, ...]]]) -> Optional[datetime]:
    try:
        seconds = int(_first(rows, 1))
    except (TypeError, ValueError):
        return None
    return (datetime.now(timezone.utc) - timedelta(seconds=seconds)).replace(microsecond=0)


def read_server(db: TargetDb) -> ServerIdentity:
    """The identity of the server ``db`` reaches. Every query is defensive: a query the server does
    not answer gives None or (), and each ends with a rollback."""
    if db.dialect.is_mysql:
        instance = _name(_first(_query(db, "SELECT @@aurora_server_id")))
        members = _members(_query(db, "SELECT server_id FROM information_schema.replica_host_status"))
        started = _uptime_start(_query(db, "SHOW GLOBAL STATUS LIKE 'Uptime'"))
    else:
        instance = _name(_first(_query(db, "SELECT aurora_db_instance_identifier()")))
        members = _members(_query(db, "SELECT server_id FROM aurora_replica_status()"))
        value = _first(_query(db, "SELECT pg_postmaster_start_time()"))
        started = as_utc(value) if isinstance(value, datetime) else None
    return ServerIdentity(instance=instance, members=members, started_at=started)


# --------------------------------------------------------------------------- the record


def _time(value: Any) -> Optional[datetime]:
    if not isinstance(value, str):
        return None
    try:
        return as_utc(datetime.fromisoformat(value))
    except ValueError:
        return None


def _server_json(server: ServerIdentity) -> dict[str, Any]:
    return {"instance": server.instance, "members": list(server.members),
            "started_at": server.started_at.isoformat() if server.started_at else None}


def load(db: TargetDb) -> Optional[IdentityRecord]:
    """The recorded identity, or None (none recorded, or not readable). The read is left in the
    caller's transaction."""
    value = get_status(db, IDENTITY_KEY)
    if value is None:
        return None
    try:
        server = value.get("server") or {}
        members = server.get("members") or []
        if not isinstance(members, list):          # a string would read as one member per letter
            raise TypeError("members is not a list")
        database = value.get("database")
        return IdentityRecord(
            host=str(value["host"]), port=int(value["port"]),
            database=str(database) if database is not None else None,
            server=ServerIdentity(instance=_name(server.get("instance")),
                                  members=_members([(m,) for m in members]),
                                  started_at=_time(server.get("started_at"))),
            recorded_at=_time(value.get("recorded_at")) or datetime(1970, 1, 1, tzinfo=timezone.utc))
    except (AttributeError, KeyError, TypeError, ValueError):
        return None


def save(db: TargetDb, cfg: ReplicatorConfig, server: ServerIdentity) -> IdentityRecord:
    """Record ``server`` as the target's identity, with where ``cfg`` reaches it, and commit."""
    record = IdentityRecord(host=cfg.target.host, port=cfg.target.effective_port, database=cfg.target.database,
                            server=server, recorded_at=datetime.now(timezone.utc).replace(microsecond=0))
    put_status(db, IDENTITY_KEY, json.dumps({
        "host": record.host, "port": record.port, "database": record.database,
        "server": _server_json(server), "recorded_at": record.recorded_at.isoformat()}))
    db.commit()
    return record


# --------------------------------------------------------------------------- judging


def _label(host: str) -> str:
    return host.split(".", 1)[0]


def _where(host: str, port: int, database: Optional[str]) -> str:
    return f"{host}:{port}" + (f"/{database}" if database else "")


def _instances(server: ServerIdentity) -> str:
    if server.members:
        return ", ".join(server.members)
    return server.instance or "no instance named"


def _since(moment: Optional[datetime]) -> str:
    return f", up since {moment.astimezone(timezone.utc):%Y-%m-%d %H:%M} UTC" if moment else ""


def compare(record: Optional[IdentityRecord], server: ServerIdentity, *, host: str, port: int,
            database: Optional[str]) -> IdentityCheck:
    """Whether ``server`` is the cluster ``record`` recorded.

    - No record: unrecorded (a note, shown with --verbose).
    - Recorded from a server that is not Aurora: the same host, port and database are the same
      target; anything else is unknown.
    - Both member lists known: an instance in common is the same cluster, none is another one.
    - One list unknown: the recorded writer among the current members, the current writer among the
      recorded ones, or the same writer is the same cluster; anything else is unknown (a failover,
      or another cluster)."""
    if record is None:
        return IdentityCheck("unrecorded", "info", "target_unrecorded",
                             "the cluster is not recorded yet: the first init that passes records it")
    recorded, now = record.server, server
    if not recorded.aurora:
        then_at = _where(record.host, record.port, record.database)
        now_at = _where(host, port, database)
        if record.host.lower() == host.lower() and record.port == port and record.database == database:
            return IdentityCheck("same", "ok", "target_same", f"{now_at}, as the first init recorded")
        return IdentityCheck("unknown", "warn", "target_unsure",
                             f"not the address the first init recorded: recorded {then_at}, now {now_at}; "
                             "the server does not say which cluster it is")
    then = f"recorded {_label(record.host)} ({_instances(recorded)}), now {_instances(now)}"
    if recorded.members and now.members:
        if set(recorded.members) & set(now.members):
            return IdentityCheck("same", "ok", "target_same",
                                 f"the cluster the first init recorded (writer {now.instance or _instances(now)})")
        return IdentityCheck("other", "fail", "target_changed", f"not the cluster the first init recorded: {then}")
    if ((recorded.instance is not None and recorded.instance in now.members)
            or (now.instance is not None and now.instance in recorded.members)
            or (now.instance is not None and now.instance == recorded.instance)):
        return IdentityCheck("same", "ok", "target_same",
                             f"the cluster the first init recorded (writer {now.instance or _instances(now)})")
    return IdentityCheck("unknown", "warn", "target_unsure",
                         f"cannot tell whether this is the cluster the first init recorded: {then}")


def first_init_check(cfg: ReplicatorConfig, server: ServerIdentity, *, host_from_clone: bool
                     ) -> Optional[IdentityCheck]:
    """The first init's check that ``target.host`` reaches the clone (only while there is no
    INIT_KEY). ``host_from_clone``: the value came from ``config.d/50-clone.yaml``, which ``dfr setup
    clone`` writes; its writer must then be an instance of that clone, ``<clone>-1`` or a name that
    starts with ``<clone>-``. A value typed by hand gets a look (manual). None when the server does
    not name its writer (not Aurora)."""
    writer = server.instance
    if writer is None:
        return None
    clone = cfg.target.host_label.lower()
    made = f"{clone}-1"
    existing = getattr(cfg.target, "existing", None)
    if existing:
        # A database that exists now (NC-40): no clone to check; teardown never touches it.
        return IdentityCheck("existing", "ok", "target_existing",
                             f"writer {writer} of {existing} (target.existing: teardown leaves it and its data)")
    if not host_from_clone:
        return IdentityCheck("manual", "warn", "target_manual",
                             "target.host was not written by dfr setup clone: check that it is the clone made at "
                             f"the cut over (writer {writer}{_since(server.started_at)})")
    if writer.lower().startswith(f"{clone}-"):
        origin = f" · clone of {cfg.target.clone_of}" if cfg.target.clone_of else ""
        return IdentityCheck("clone", "ok", "target_clone", f"writer {writer} (made by dfr setup clone){origin}")
    return IdentityCheck("not_clone", "fail", "target_not_clone",
                         f"the writer instance {writer} is not an instance of the clone dfr setup clone made "
                         f"({made}): target.host does not reach the clone")
