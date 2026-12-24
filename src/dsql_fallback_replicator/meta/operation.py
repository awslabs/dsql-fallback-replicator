# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Commands in progress: a rollback, a resync or a teardown, while it may change the target (the
CLI benchmark of 2026-12-09, rank 2 (2) and (3)).

Each holds a session lock of its kind on its own connection (the one its writes use) and keeps
a row in ``status_cache``, ``in_progress:<kind>``, that says who runs it, where, since when and at
which phase (``begin``, ``Holder.phase``, ``Holder.end``). The lock proves the row:

- PostgreSQL: ``pg_try_advisory_lock(1684435456, n)``, the two-int form (``pg_locks`` shows it
  with ``objsubid`` 2, the migration lock's bigint with 1: they cannot collide); 1684435456 is
  0x64667200, "dfr\\0", the migration lock's id (``schema._PG_LOCK_KEY``); n is ``KINDS[kind]``.
- MySQL: ``GET_LOCK('_dfr_meta.<kind>', 0)``, named as the migration lock (one ``_dfr_meta`` per
  server).

A lock never waits (a rollback never waits behind anything), and it dies with its session: a
process that is killed loses its connection, and its lock with it. Readers need no privilege:
``pg_locks`` and ``IS_USED_LOCK`` are every role's, so no grant is added (least privilege).

A row is fresh while its kind's lock is held by the row's ``session`` (``pg_backend_pid()`` or
``CONNECTION_ID()``). A lock held with no row of its session is in progress with its details not
written yet (between the lock and the row). A row whose lock is gone is stale: its process ended
without taking it away; ``dfr`` and status show it as left over for ``LEFT_OVER`` after its
``since``, the JSON always, and the next command of that kind overwrites it. A stale row never
blocks anything. ``read`` works on a read-only session and on an older store without
``status_cache``.

Like the migration lock it needs a session-mode connection: a transaction-mode pooler in front
of the target breaks both (the runbook says so).
"""

from __future__ import annotations

import json
import os
import socket
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from ..errors import ReplicatorError
from ..runnable import Command, dfr
from ..supervisor.gc import put_status
from ..target.db import TargetDb

# The second key of each kind's lock (PostgreSQL), and the order every screen lists them in.
KINDS: Mapping[str, int] = {"rollback": 1, "resync": 2, "teardown": 3}
LOCK_CLASS = 0x64667200                         # "dfr\0": schema._PG_LOCK_KEY, the migration lock's id
KEY_PREFIX = "in_progress:"
LEFT_OVER = timedelta(hours=24)                 # a stale row shows on dfr and status this long after its since
# What each kind is called on a screen: the command a person typed.
COMMANDS: Mapping[str, str] = {"rollback": "dfr rollback", "resync": "dfr admin resync", "teardown": "dfr teardown"}
# The phases the screens name (STYLE rule 31); a command writes them with Holder.phase.
PHASES = ("at its checks", "at its questions", "waiting for the checks", "rolling back", "finishing",
          "at its question", "reloading", "stopping the resync", "saving the final reports",
          "stopping replication", "dropping _dfr_meta")
# The words an earlier version wrote for a phase (the run words of 2026-12-24): a row it left, or
# wrote while this one was installed, reads in today's (``_from_row``). The rows stay as written.
_OLD_PHASES: Mapping[str, str] = {"stopping run": "stopping replication"}
# The phases before a command changes anything (batch B's review, B-UX-9 and B-R1): a row left
# over in one of them changed nothing; one that waits for a person's answer is ended there.
UNCHANGED = ("at its checks", "at its questions", "waiting for the checks", "at its question")
ASKING = ("at its questions", "at its question")
# What a command in progress refuses (D4): a rollback and a teardown every one of the three; a
# resync another resync (a teardown stops one in its unit, and refuses only one in a terminal, from
# its facts). Nothing refuses a rollback for a resync.
REFUSES: Mapping[str, tuple[str, ...]] = {"rollback": ("rollback", "resync", "teardown"),
                                           "resync": ("resync",),
                                           "teardown": ("rollback", "resync", "teardown")}


def key(kind: str) -> str:
    """``in_progress:rollback``: the row's ``status_cache`` key."""
    return KEY_PREFIX + kind


def _lock_name(kind: str) -> str:
    return f"_dfr_meta.{kind}"


@dataclass(frozen=True)
class InProgress:
    """One command in progress as ``read`` found it. ``written`` False: its lock is held and its
    row not written yet (only ``kind`` and ``session`` are known); ``stale``: its row is there and
    its lock is gone."""

    kind: str
    command: Optional[str] = None               # the command line as the activity log writes it (masked)
    by: Optional[str] = None
    pid: Optional[int] = None
    host: Optional[str] = None
    session: Optional[int] = None
    phase: Optional[str] = None
    since: Optional[datetime] = None
    stale: bool = False
    written: bool = True

    @property
    def name(self) -> str:
        """``dfr rollback``: what the screens call it."""
        return COMMANDS.get(self.kind, f"dfr {self.kind}")

    def who(self) -> str:
        """``dfr rollback by alice``."""
        return self.name + (f" by {self.by}" if self.by else "")

    def left_over(self, now: datetime) -> bool:
        """A stale row ``dfr`` and status still show: under ``LEFT_OVER`` after its ``since``."""
        return self.stale and self.since is not None and now - self.since < LEFT_OVER

    def shown(self, now: datetime) -> bool:
        """Whether ``dfr`` and status show it: in progress, or left over (``left_over``)."""
        return not self.stale or self.left_over(now)

    def text(self, now: datetime, *, refusing: bool = False) -> str:
        """The screens' words: ``dfr rollback by alice since 10:04 UTC, at its questions``; one
        whose row is not written yet: ``dfr rollback (its details are not written yet)``; a left
        over one: ``dfr rollback by alice (10:04 UTC) ended without finishing; it was at its
        questions and changed nothing`` (a phase before any change), else ``…; it was reloading
        and may have changed something (this screen shows what is left)``. ``refusing``: one
        in progress says what it refuses until it ends (``refused_text``), as ``dfr`` and status
        show it under a verdict that would otherwise offer one of them."""
        from ..cli.output import when

        if not self.written:
            return f"{self.name} (its details are not written yet)" + (f"; {self.refused_text()}" if refusing else "")
        at = when(self.since, now, ago=False) if self.since is not None else None
        if self.stale:
            if not self.phase:
                left = ""
            elif self.phase in UNCHANGED:
                left = f"; it was {self.phase} and changed nothing"
            else:
                left = f"; it was {self.phase} and may have changed something (this screen shows what is left)"
            return f"{self.who()}" + (f" ({at})" if at else "") + " ended without finishing" + left
        return (self.who() + (f" since {at}" if at else "") + (f", {self.phase}" if self.phase else "")
                + (f"; {self.refused_text()}" if refusing else ""))

    def refused_text(self) -> str:
        """``a rollback, resync or teardown is refused until it ends`` (``REFUSES``)."""
        kinds = REFUSES.get(self.kind, (self.kind,))
        named = f"{', '.join(kinds[:-1])} or {kinds[-1]}" if len(kinds) > 1 else kinds[0]
        return f"a {named} is refused until it ends"

    def as_json(self) -> dict[str, Any]:
        """The JSON's entry (``in_progress``: status's document, ``data.in_progress`` of dfr's)."""
        return {"kind": self.kind, "command": self.command, "by": self.by,
                "since": self.since.isoformat() if self.since is not None else None, "phase": self.phase,
                "pid": self.pid, "host": self.host, "stale": self.stale}


def entries(value: Any) -> list[InProgress]:
    """The entries of a document's ``in_progress`` (``InProgress.as_json``) as ``read`` gave them;
    nothing for a document without it, or an entry that is not one."""
    if not isinstance(value, list):
        return []
    found: list[InProgress] = []
    for item in value:
        if not isinstance(item, Mapping) or item.get("kind") not in KINDS:
            continue
        entry = _from_row(str(item["kind"]), item, stale=bool(item.get("stale")))
        # A lock held with its row not written yet has none of a row's fields (``read``).
        written = any(item.get(name) not in (None, "") for name in ("command", "by", "since", "phase"))
        found.append(entry if written else InProgress(entry.kind, stale=entry.stale, written=False))
    return found


def _int(value: Any) -> Optional[int]:
    if isinstance(value, bool) or value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _time(value: Any) -> Optional[datetime]:
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    return parsed.replace(tzinfo=timezone.utc) if parsed.tzinfo is None else parsed.astimezone(timezone.utc)


def _from_row(kind: str, value: Mapping[str, Any], *, stale: bool) -> InProgress:
    def text(name: str) -> Optional[str]:
        found = value.get(name)
        return str(found) if found not in (None, "") else None

    phase = text("phase")
    return InProgress(kind, command=text("command"), by=text("by"), pid=_int(value.get("pid")), host=text("host"),
                      session=_int(value.get("session")), phase=_OLD_PHASES.get(phase, phase) if phase else None,
                      since=_time(value.get("since")), stale=stale)


# --------------------------------------------------------------------------- the statements


def lock_sql(db: TargetDb, kind: str) -> str:
    """The try of ``kind``'s lock: never waits."""
    if db.dialect.is_mysql:
        return f"SELECT GET_LOCK('{_lock_name(kind)}', 0)"
    return f"SELECT pg_try_advisory_lock({LOCK_CLASS}, {KINDS[kind]})"


def unlock_sql(db: TargetDb, kind: str) -> str:
    if db.dialect.is_mysql:
        return f"SELECT RELEASE_LOCK('{_lock_name(kind)}')"
    return f"SELECT pg_advisory_unlock({LOCK_CLASS}, {KINDS[kind]})"


def session_sql(db: TargetDb) -> str:
    """This connection's session at the server, as ``holders`` names a lock's."""
    return "SELECT CONNECTION_ID()" if db.dialect.is_mysql else "SELECT pg_backend_pid()"


def holders_sql(db: TargetDb) -> str:
    """Who holds each kind's lock: MySQL's ``IS_USED_LOCK`` (one row, a column a kind, NULL when
    free), PostgreSQL's ``pg_locks`` (a row a held lock: its second key and its backend's pid).
    Neither needs a privilege."""
    if db.dialect.is_mysql:
        return "SELECT " + ", ".join(f"IS_USED_LOCK('{_lock_name(kind)}')" for kind in KINDS)
    return ("SELECT objid, pid FROM pg_locks WHERE locktype = 'advisory' AND database = "
            "(SELECT oid FROM pg_database WHERE datname = current_database()) "
            f"AND classid = {LOCK_CLASS} AND objsubid = 2 AND granted")


def holders(db: TargetDb) -> dict[str, int]:
    """Each kind whose lock is held, with the holder's session. Reads only; the caller ends the
    transaction."""
    rows = db.fetchall(holders_sql(db))
    found: dict[str, int] = {}
    if db.dialect.is_mysql:
        if rows:
            for kind, value in zip(KINDS, rows[0]):
                session = _int(value)
                if session is not None:
                    found[kind] = session
        return found
    numbers = {n: kind for kind, n in KINDS.items()}
    for row in rows:
        if len(row) < 2:
            continue
        kind = numbers.get(_int(row[0]))       # type: ignore[arg-type]
        session = _int(row[1])
        if kind is not None and session is not None:
            found[kind] = session
    return found


def _rows(db: TargetDb) -> dict[str, dict[str, Any]]:
    table = db.dialect.meta("status_cache")
    marks = ", ".join(["%s"] * len(KINDS))
    found: dict[str, dict[str, Any]] = {}
    for row in db.fetchall(f"SELECT cache_key, value_json FROM {table} WHERE cache_key IN ({marks})",
                           [key(kind) for kind in KINDS]):
        if len(row) < 2 or not isinstance(row[0], str) or not row[0].startswith(KEY_PREFIX):
            continue
        try:
            value = json.loads(row[1])
        except (TypeError, ValueError):
            continue
        if isinstance(value, dict):
            found[row[0][len(KEY_PREFIX):]] = value
    return found


def _own_row(db: TargetDb, kind: str) -> Optional[dict[str, Any]]:
    return _rows(db).get(kind)


# --------------------------------------------------------------------------- reading


def read(db: TargetDb) -> list[InProgress]:
    """Every command in progress, and every stale row, in ``KINDS``' order. Reads only (works on a
    read-only session) and ends its reads with a rollback; a store without ``status_cache`` (an
    older one) or a server that does not answer the lock query reads as nothing there."""
    try:
        rows = _rows(db)
    except Exception:  # noqa: BLE001 - an older store, or no status_cache: nothing recorded
        _quiet_rollback(db)
        rows = {}
    try:
        held = holders(db)
    except Exception:  # noqa: BLE001 - who holds a lock is a hint here; the commands take their own
        _quiet_rollback(db)
        held = {}
    _quiet_rollback(db)
    found: list[InProgress] = []
    for kind in KINDS:
        value, session = rows.get(kind), held.get(kind)
        if session is not None:
            if value is not None and _int(value.get("session")) == session:
                found.append(_from_row(kind, value, stale=False))
            else:
                found.append(InProgress(kind, session=session, written=False))
        elif value is not None:
            found.append(_from_row(kind, value, stale=True))
    return found


def held_by(db: TargetDb, kind: str, *, found: Optional[Sequence[InProgress]] = None) -> Optional[InProgress]:
    """``kind``'s command in progress (its lock held), or None. ``found``: what ``read`` gave."""
    entries = read(db) if found is None else found
    return next((entry for entry in entries if entry.kind == kind and not entry.stale), None)


def lock_holder(db: TargetDb, kind: str) -> Optional[int]:
    """The session that holds ``kind``'s lock, or None when it is free. Raises when the server
    cannot say (the caller falls back to what it judged by before)."""
    return holders(db).get(kind)


def _quiet_rollback(db: TargetDb) -> None:
    try:
        db.rollback()
    except Exception:  # noqa: BLE001 - a broken connection: the read's own error goes on
        pass


# --------------------------------------------------------------------------- holding


@dataclass
class Holder:
    """A command's lock and row, from ``begin``. ``phase`` writes where it is; ``end`` (in a
    ``finally``) takes its row away and releases its lock, once."""

    db: TargetDb
    kind: str
    session: int
    row: dict[str, Any] = field(default_factory=dict)
    ended: bool = False

    def phase(self, text: str) -> None:
        """Write the phase: ends the open transaction first (never called inside the freeze's),
        then writes the row and commits. A write that fails leaves the row as it was: the lock
        still proves the command runs."""
        if self.ended or self.row.get("phase") == text:
            return
        self.row = {**self.row, "phase": text}
        try:
            self.db.rollback()
            put_status(self.db, key(self.kind), json.dumps(self.row))
            self.db.commit()
        except Exception:  # noqa: BLE001 - a record; the command's own statements say what broke
            _quiet_rollback(self.db)

    def end(self) -> None:
        """Take the row away when it is this session's (a row another session wrote is left as it
        is), commit, then release the lock. Idempotent; errors are swallowed: a lock dies with its
        session anyway, and a row left reads as stale."""
        if self.ended:
            return
        self.ended = True
        try:
            self.db.rollback()
            mine = _own_row(self.db, self.kind)
            if mine is not None and _int(mine.get("session")) == self.session:
                self.db.execute(f"DELETE FROM {self.db.dialect.meta('status_cache')} WHERE cache_key = %s",
                                (key(self.kind),))
            self.db.commit()
        except Exception:  # noqa: BLE001 - _dfr_meta dropped (the teardown), or the connection broken
            _quiet_rollback(self.db)
        try:
            self.db.fetchone(unlock_sql(self.db, self.kind))
            self.db.rollback()
        except Exception:  # noqa: BLE001 - the lock goes with the session
            _quiet_rollback(self.db)

    def __enter__(self) -> Holder:
        return self

    def __exit__(self, *_: Any) -> None:
        self.end()


def _now() -> datetime:
    return datetime.now(timezone.utc)


def begin(db: TargetDb, kind: str, *, command: str, by: str, phase: str, pid: Optional[int] = None,
          host: Optional[str] = None, now: Optional[datetime] = None) -> Optional[Holder]:
    """Take ``kind``'s lock on ``db`` (never waiting), write the row and commit. None when the lock
    is held elsewhere: ``read`` (or ``held_by``) says by whom. The open transaction is ended first.
    ``pid`` and ``host``: the process a person would look for (a teardown's holder child names its
    parent); by default this one's."""
    if kind not in KINDS:
        raise ValueError(f"no lock for {kind!r}")
    db.rollback()
    row = db.fetchone(lock_sql(db, kind))
    if not (row is not None and bool(row[0])):
        _quiet_rollback(db)
        return None
    try:
        found = db.fetchone(session_sql(db))
        session = _int(found[0]) if found else None
        if session is None:
            raise RuntimeError("the server did not name this session")
        value = {"kind": kind, "command": command, "by": by, "pid": os.getpid() if pid is None else pid,
                 "host": host or _hostname(), "session": session, "phase": phase,
                 "since": (now or _now()).isoformat()}
        put_status(db, key(kind), json.dumps(value))
        db.commit()
    except BaseException:
        _quiet_rollback(db)
        try:
            db.fetchone(unlock_sql(db, kind))
            db.rollback()
        except Exception:  # noqa: BLE001 - the lock goes with the session
            pass
        raise
    return Holder(db, kind, session, value)


def _hostname() -> str:
    try:
        return socket.gethostname() or "?"
    except OSError:
        return "?"


# --------------------------------------------------------------------------- refusals

STATUS_NOTE = "see where it stands (it changes nothing)"
FINISH_NOTE = "let it finish; see when it ends (it changes nothing)"


def describe(found: InProgress, now: datetime) -> str:
    """``dfr rollback by bob is in progress (since 10:04 UTC, at its questions)``."""
    from ..cli.output import when

    if not found.written:
        return f"{found.name} is in progress (its details are not written yet)"
    parts = [f"since {when(found.since, now, ago=False)}"] if found.since is not None else []
    if found.phase:
        parts.append(found.phase)
    return f"{found.who()} is in progress" + (f" ({', '.join(parts)})" if parts else "")


def where(found: InProgress) -> str:
    """``pid 4242 on ip-10-0-1-5``: the process to look for; empty when not written."""
    if found.pid is None and not found.host:
        return ""
    return " ".join(p for p in (f"pid {found.pid}" if found.pid is not None else "",
                                f"on {found.host}" if found.host else "") if p)


def way_out(found: InProgress) -> str:
    """The refusal's ``next:`` note, by the holder's phase (batch B's review, B-R1 and B-UX-4): one
    that waits for an answer has changed nothing and holds the lock until its process ends, so
    who can end it, and where; a later phase is let finish. ``dfr status`` follows either."""
    if not found.written:
        return STATUS_NOTE
    if found.phase in ASKING:
        at = where(found)
        return (f"it waits for an answer and has changed nothing: ask {found.by or 'whoever started it'} to answer "
                "it or press Ctrl-C in its terminal" + (f", or stop {at} once you know it was left there (its lock "
                                                        "ends with it)" if at else "") + "; then see where it stands")
    return FINISH_NOTE


def refusal(command: str, found: InProgress, *, why: str, now: Optional[datetime] = None,
            then_note: Optional[str] = None, then: Sequence[Command] = ()) -> ReplicatorError:
    """``<command> refused: dfr rollback by bob is in progress (since 10:04 UTC, at its
    questions); nothing changed``, ``why``, the way out (``way_out``) with ``dfr status`` to see
    where it stands, and ``then`` (the command again once it ended); exit 1."""
    moment = now or _now()
    return ReplicatorError(f"{command} refused: {describe(found, moment)}; nothing changed", why=why,
                           action=way_out(found), commands=(dfr("status"),), kind="refused",
                           then_note=then_note if then else None, then_commands=tuple(then))


def own_lock_why(found: InProgress) -> str:
    """The why of a second command of the same kind: ``one rollback at a time: bob's holds the
    rollback lock (pid 4242 on ip-10-0-1-5)``."""
    noun = {"rollback": "rollback", "resync": "resync", "teardown": "teardown"}[found.kind]
    whose = f"{found.by}'s" if found.by else "another one"
    at = where(found)
    return f"one {noun} at a time: {whose} holds the {noun} lock" + (f" ({at})" if at else "")


# Why a command refuses another kind in progress.
WHY = {
    ("resync", "rollback"): "a resync now would change tables the rollback is about to freeze",
    ("teardown", "rollback"): "a teardown now would drop _dfr_meta, where the rollback records its freeze",
    ("rollback", "teardown"): "the teardown drops _dfr_meta, where the rollback records its freeze",
    ("resync", "teardown"): "the teardown drops _dfr_meta, where the resync records its progress",
}


_VERBS = ("rollback", "admin", "teardown")


def blocking(command: Command, entries: Sequence[InProgress]) -> Optional[InProgress]:
    """The command in progress that would refuse ``command`` (``dfr rollback``, ``dfr admin
    resync``, ``dfr teardown``, or another file's program with its file; a rollback's dry run is
    none), or None: ``dfr``'s next step says to let it finish first (batch B's review, B-UX-1). A
    stale row holds no lock, so it refuses nothing."""
    words = command.text.split()
    # The program: dfr (not sudo's -u dfr), or the installed one (not a DFR_STATE_DIR=… before it).
    start = next((at + 1 for at, word in enumerate(words)
                  if word == "dfr" and words[at - 1:at] != ["-u"]
                  or "=" not in word and word.endswith("/dsql-fallback-replicator")), len(words))
    words = words[start:]
    if len(words) > 1 and words[0] not in _VERBS and words[1] in _VERBS:
        words = words[1:]                       # another file's program names the file first
    # A rollback's dry run takes no lock, nor one a script reads (--json without --apply).
    if words[:1] == ["rollback"] and "--dry-run" not in words and ("--json" not in words or "--apply" in words):
        kind = "rollback"
    elif words[:2] == ["admin", "resync"]:
        kind = "resync"
    elif words[:1] == ["teardown"]:
        kind = "teardown"
    else:
        return None
    return next((entry for entry in entries if not entry.stale and kind in REFUSES.get(entry.kind, ())), None)


__all__ = ["ASKING", "COMMANDS", "FINISH_NOTE", "Holder", "InProgress", "KINDS", "LEFT_OVER", "PHASES", "REFUSES",
           "UNCHANGED", "WHY", "begin", "blocking", "describe", "entries", "held_by", "holders", "key", "lock_holder",
           "own_lock_why", "read", "refusal", "way_out", "where"]
