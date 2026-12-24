# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Target triggers (requirements 20-13~15, 20-19; design §5.1, §18.2, D17).

Replicated changes must not fire the target's triggers: DSQL already ran the application's
logic, and its effects arrive as CDC records of their own.

- PostgreSQL: ``session_replication_role = replica`` skips ordinary triggers. Triggers
  ``ENABLE REPLICA`` or ``ENABLE ALWAYS`` still fire, so ``init`` reports them.
- MySQL cannot skip triggers per session, so ``init`` saves each definition in
  ``_dfr_meta.saved_objects`` and drops it; ``rollback --apply`` creates it again (``restore``).
  The target (a clone of the original cluster) is the replicator's alone until then. Aurora has
  no SUPER, so a trigger whose DEFINER is another account cannot be created as that account: the
  DEFINER clause is removed and the restoring account becomes the definer; the change is reported.
- On a database that exists now (``target.existing``, batch F) the triggers are its owner's: the
  teardown and a rollback create each again as its own definer (``restore(keep_definer=True)``),
  in its saved firing order, each statement waiting at most ``LOCK_WAIT_SECONDS`` for its table.
  One that cannot be created so stays saved and pending, for its owner; it is never created as
  another account.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Optional

from ..errors import ReplicatorError
from ..exit_codes import ExitCode
from ..mapping.model import MappingSet
from ..runnable import dfr
from .catalog import CatalogSnapshot, TriggerInfo
from .db import TargetDb, as_utc

OBJECT_TYPE = "trigger"
_SQL_MODE = re.compile(r"[A-Z_]*(?:,[A-Z_]+)*")       # what @@sql_mode holds: comma-separated mode names
_DEFINER = re.compile(r"^\s*CREATE\s+DEFINER\s*=\s*((?:`[^`]*`|'[^']*'|[^\s@]+)@(?:`[^`]*`|'[^']*'|[^\s]+))\s+",
                      re.IGNORECASE)


@dataclass(frozen=True)
class MappedTrigger:
    table_key: str              # target "schema.table"
    trigger: TriggerInfo

    @property
    def name(self) -> str:
        return f"{self.table_key.split('.', 1)[0]}.{self.trigger.name}"


def mapped(mappings: MappingSet, target: CatalogSnapshot) -> list[MappedTrigger]:
    """Triggers on replicated target tables, in name order."""
    found: list[MappedTrigger] = []
    for mapping in mappings.tables.values():
        if not mapping.replicable:
            continue
        table = target.tables.get(mapping.target_key)
        if table is None:
            continue
        found += [MappedTrigger(mapping.target_key, t) for t in table.triggers if t.enabled != "disabled"]
    return sorted(found, key=lambda t: t.name)


def firing_under_replica(triggers: Sequence[MappedTrigger]) -> list[MappedTrigger]:
    """PostgreSQL triggers that fire even with session_replication_role = replica."""
    return [t for t in triggers if t.trigger.enabled in ("replica", "always")]


class TriggerGuardError(ReplicatorError):
    """A MySQL trigger on a replicated table would fire for replicated changes. Stops ``run``.

    Exit 2, not counted as a crash: every start finds the trigger again until init has saved and
    dropped it, and counted it wrote the sentinel within a minute."""

    default_exit_code = ExitCode.CONFIG_ERROR
    counts_as_crash = False


def _names(found: Sequence[MappedTrigger]) -> str:
    return ", ".join(t.name for t in found[:5]) + (f" and {len(found) - 5} more" if len(found) > 5 else "")


def check_run(engine: str, mappings: MappingSet, target: CatalogSnapshot) -> None:
    """Refuse to apply while a MySQL trigger on a replicated table would run for replicated changes
    (20-15). Checked when ``run`` starts and whenever it re-reads the target catalog, so a trigger
    created after ``init`` stops replication instead of acting twice on every change."""
    if engine != "aurora-mysql":
        return
    found = mapped(mappings, target)
    if found:
        from ..cli.output import count     # no "(s)" (STYLE rule 3, X15)

        raise TriggerGuardError(
            f"{count(len(found), 'trigger')} {'exists' if len(found) == 1 else 'exist'} on replicated tables: "
            f"{_names(found)}",
            why="MySQL cannot skip triggers per session; these were created after init saved and dropped the others",
            action="init saves and drops them (a rollback creates them again); then start replication",
            commands=(dfr("init"), dfr("start")))


# --------------------------------------------------------------------------- saved_objects


@dataclass(frozen=True)
class SavedTrigger:
    name: str                   # "schema.trigger"
    table_key: str
    statement: str              # SHOW CREATE TRIGGER's statement, DEFINER included
    sql_mode: str
    saved_at: datetime
    restored_at: Optional[datetime]
    # Its firing order (``_order``): saved since batch F; None in an older save.
    timing: Optional[str] = None
    event: Optional[str] = None
    action_order: Optional[int] = None

    @property
    def definer(self) -> Optional[str]:
        match = _DEFINER.match(self.statement)
        return match.group(1) if match else None


def saved(db: TargetDb, *, pending_only: bool = False) -> list[SavedTrigger]:
    d = db.dialect
    rows = db.fetchall(f"SELECT object_name, table_key, definition, saved_at, restored_at FROM {d.meta('saved_objects')} "
                       "WHERE object_type = %s" + (" AND restored_at IS NULL" if pending_only else "")
                       + " ORDER BY object_name", (OBJECT_TYPE,))
    out = []
    for name, table_key, definition, saved_at, restored_at in rows:
        value = json.loads(definition)
        order = value.get("action_order")
        out.append(SavedTrigger(name, table_key, value["statement"], value.get("sql_mode", ""), as_utc(saved_at),  # type: ignore[arg-type]
                                as_utc(restored_at), _text(value.get("timing")), _text(value.get("event")),
                                order if isinstance(order, int) and not isinstance(order, bool) else None))
    return out


def _text(value: Any) -> Optional[str]:
    return str(value) if isinstance(value, str) and value else None


def _save(db: TargetDb, trigger: MappedTrigger, statement: str, sql_mode: str,
          order: Optional[Mapping[str, Any]] = None) -> None:
    d = db.dialect
    definition = json.dumps({"statement": statement, "sql_mode": sql_mode, **(order or {})})
    db.execute(f"INSERT INTO {d.meta('saved_objects')} (object_type, object_name, table_key, definition, saved_at, "
               f"restored_at) VALUES (%s, %s, %s, %s, {d.now}, NULL) AS new ON DUPLICATE KEY UPDATE "
               "table_key = new.table_key, definition = new.definition, saved_at = new.saved_at, restored_at = NULL",
               (OBJECT_TYPE, trigger.name, trigger.table_key, definition))


def _mode(value: Any) -> str:
    """sql_mode as SET accepts it; the connector may return a MySQL SET value as a Python set."""
    if isinstance(value, (set, frozenset)):
        return ",".join(sorted(value))
    return str(value or "")


def _q(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


LOCK_WAIT_SECONDS = 10                          # a DROP or CREATE TRIGGER on target.existing (NC-39)
_LOCK_WAIT_TIMEOUT = 1205                       # ER_LOCK_WAIT_TIMEOUT


class TriggerLockWait(Exception):
    """The drop of ``name`` waited ``seconds`` for a transaction on ``table``: the trigger is still
    there and its saved row is deleted; ``kept`` were saved and dropped before it (NC-39)."""

    def __init__(self, name: str, table: str, seconds: int, kept: int) -> None:
        super().__init__(f"the drop of {name} waited {seconds}s for a transaction on {table}")
        self.name, self.table, self.seconds, self.kept = name, table, seconds, kept


@contextmanager
def _lock_wait(db: TargetDb, seconds: int = LOCK_WAIT_SECONDS) -> Iterator[None]:
    """``SET SESSION lock_wait_timeout = <seconds>`` around a statement that takes a table's
    metadata lock, and the session's value again after it (target.existing only, NC-39)."""
    row = db.fetchone("SELECT @@SESSION.lock_wait_timeout")
    before = int(row[0]) if row is not None and row[0] is not None else None
    db.execute(f"SET SESSION lock_wait_timeout = {int(seconds)}")
    try:
        yield
    finally:
        if before is not None:
            db.execute(f"SET SESSION lock_wait_timeout = {before}")


def _order(db: TargetDb, schema: str, name: str) -> dict[str, Any]:
    """The trigger's order fields (``information_schema.TRIGGERS``): its place among the table's
    triggers of the same timing and event, which a restore on target.existing keeps (NC-45)."""
    row = db.fetchone("SELECT action_order, action_timing, event_manipulation FROM information_schema.triggers "
                      "WHERE trigger_schema = %s AND trigger_name = %s", (schema, name))
    if row is None:
        return {}
    return {"action_order": int(row[0]) if row[0] is not None else None, "timing": row[1], "event": row[2]}


def save_and_drop(db: TargetDb, triggers: Sequence[MappedTrigger], *, lock_wait: Optional[int] = None) -> list[str]:
    """MySQL ``drop-and-restore``: save each definition, then drop the trigger. Safe to repeat:
    a trigger that exists again (created after an earlier init) is saved again and dropped.
    ``lock_wait`` (target.existing): each DROP waits at most that many seconds for the table's
    metadata lock; one that times out has its saved row deleted (the trigger is still there) and
    raises ``TriggerLockWait``."""
    dropped = []
    for trigger in triggers:
        schema = trigger.table_key.split(".", 1)[0]
        row = db.fetchone(f"SHOW CREATE TRIGGER {_q(schema)}.{_q(trigger.trigger.name)}")
        if row is None:
            continue
        _, sql_mode, statement = row[0], row[1], row[2]
        _save(db, trigger, str(statement), _mode(sql_mode), _order(db, schema, trigger.trigger.name))
        db.commit()                                 # saved before the drop, which commits implicitly
        drop = f"DROP TRIGGER IF EXISTS {_q(schema)}.{_q(trigger.trigger.name)}"
        if lock_wait is None:
            db.execute(drop)
        else:
            try:
                with _lock_wait(db, lock_wait):
                    db.execute(drop)
            except Exception as exc:
                if getattr(exc, "errno", None) != _LOCK_WAIT_TIMEOUT:
                    raise
                db.rollback()
                db.execute(f"DELETE FROM {db.dialect.meta('saved_objects')} WHERE object_type = %s "
                           "AND object_name = %s", (OBJECT_TYPE, trigger.name))
                db.commit()
                raise TriggerLockWait(trigger.name, trigger.table_key, lock_wait, len(dropped)) from exc
        db.commit()
        dropped.append(trigger.name)
    return dropped


# --------------------------------------------------------------------------- restore (rollback)


@dataclass(frozen=True)
class RestoreAction:
    trigger: str
    table_key: str
    restored: bool
    definer_before: Optional[str]
    definer_after: Optional[str]
    error: Optional[str] = None
    # keep_definer (target.existing): a trigger of that name was on the table already, not as dfr
    # saved it, and is taken as the owner's (counted restored); or its statement waited out the
    # lock wait (it stays pending, and a run again may create it).
    taken: bool = False
    lock_wait: bool = False
    statement: Optional[str] = None             # keep_definer: the saved statement, for the owner

    @property
    def definer_changed(self) -> bool:
        # One taken as the owner's was not created by the restore: its definer is the owner's doing.
        return (self.restored and not self.taken and self.definer_before is not None
                and self.definer_before != self.definer_after)

    def as_json(self) -> dict[str, Any]:
        document = {"trigger": self.trigger, "table": self.table_key, "restored": self.restored,
                    "definer_before": self.definer_before, "definer_after": self.definer_after, "error": self.error}
        if self.taken:
            document["taken"] = True
        if self.lock_wait:
            document["lock_wait"] = True
        return document


def without_definer(statement: str) -> str:
    return _DEFINER.sub("CREATE ", statement, count=1)


def restore(db: TargetDb, *, keep_definer: bool = False) -> list[RestoreAction]:
    """Create every saved, not yet restored trigger again, as the connected account (D17).

    A trigger that cannot be created (the table changed, a column is gone) is reported and left
    saved; the others are restored. The caller reports the definer changes. PostgreSQL triggers
    are never dropped, so there is nothing to restore there.

    ``keep_definer`` (target.existing, batch F): as its own definer instead (``_as_definers``)."""
    if not db.dialect.is_mysql:
        return []
    if keep_definer:
        return _as_definers(db)
    row = db.fetchone("SELECT CURRENT_USER(), @@SESSION.sql_mode")
    db.rollback()
    assert row is not None
    me, session_mode = str(row[0]), str(row[1])
    actions: list[RestoreAction] = []
    for item in saved(db, pending_only=True):
        db.rollback()
        schema, name = item.name.split(".", 1)
        exists = db.fetchone("SELECT 1 FROM information_schema.triggers WHERE trigger_schema = %s AND "
                             "trigger_name = %s", (schema, name))
        db.rollback()
        if exists:
            actions.append(RestoreAction(item.name, item.table_key, False, item.definer, None,
                                         "a trigger with this name exists; not replaced"))
            continue
        try:
            if not _SQL_MODE.fullmatch(item.sql_mode):
                raise ValueError(f"the saved sql_mode is not a list of mode names: {item.sql_mode[:80]!r}")
            db.execute("SET SESSION sql_mode = %s", (item.sql_mode,))
            db.execute(f"USE {_q(schema)}")         # the saved statement names the table without its schema
            db.execute(without_definer(item.statement))
            # Back to this session's mode before binding anything else: the connector escapes bound
            # values on the client for the mode it knows, and the trigger's mode may differ (with
            # NO_BACKSLASH_ESCAPES a crafted trigger name would end the string early).
            db.execute("SET SESSION sql_mode = %s", (session_mode,))
            db.execute(f"UPDATE {db.dialect.meta('saved_objects')} SET restored_at = UTC_TIMESTAMP(6) "
                       "WHERE object_type = %s AND object_name = %s", (OBJECT_TYPE, item.name))
            db.commit()
            actions.append(RestoreAction(item.name, item.table_key, True, item.definer, _quoted(me)))
        except Exception as exc:  # noqa: BLE001 - reported per trigger
            db.rollback()
            actions.append(RestoreAction(item.name, item.table_key, False, item.definer, None, str(exc)[:500]))
        finally:
            db.execute("SET SESSION sql_mode = %s", (session_mode,))
    return actions


# The firing order a restore keeps (NC-45): BEFORE ahead of AFTER, then by event, then ACTION_ORDER.
_TIMING = {"BEFORE": 0, "AFTER": 1}
_EVENT = {"INSERT": 0, "UPDATE": 1, "DELETE": 2}


def in_firing_order(items: Sequence[SavedTrigger]) -> list[SavedTrigger]:
    """``items`` per table, timing and event, each group in ascending ``action_order``: created in
    that order, each one goes last among its table's triggers of the same timing and event, so
    they fire as they did. An older save without the order fields keeps the name order."""
    if not items or any(t.timing is None or t.event is None or t.action_order is None for t in items):
        return list(items)
    return sorted(items, key=lambda t: (t.table_key, _TIMING.get(str(t.timing).upper(), 2),
                                        _EVENT.get(str(t.event).upper(), 3), t.action_order or 0, t.name))


def _as_definers(db: TargetDb) -> list[RestoreAction]:
    """``restore(keep_definer=True)``: each pending trigger's saved statement run as it is, its
    DEFINER kept, in its firing order (``in_firing_order``), each under the lock wait
    (``_lock_wait``). One of that name on the table already counts as restored: as dfr saved it,
    or, when it differs, taken as the owner's (``taken``). Any error (1227 without the privilege
    to name another definer, 1205 when the lock wait ran out, the table changed) leaves it saved
    and pending, its statement in the action for the owner: never ``without_definer``."""
    row = db.fetchone("SELECT CURRENT_USER(), @@SESSION.sql_mode")
    db.rollback()
    assert row is not None
    session_mode = str(row[1])
    actions: list[RestoreAction] = []
    pending = in_firing_order(saved(db, pending_only=True))
    db.rollback()
    for item in pending:
        schema, name = item.name.split(".", 1)
        exists = db.fetchone("SELECT 1 FROM information_schema.triggers WHERE trigger_schema = %s AND "
                             "trigger_name = %s", (schema, name))
        db.rollback()
        try:
            if exists:
                shown = db.fetchone(f"SHOW CREATE TRIGGER {_q(schema)}.{_q(name)}")
                db.rollback()
                same = shown is not None and str(shown[2]) == item.statement
                _restored(db, item)
                actions.append(RestoreAction(item.name, item.table_key, True, item.definer, item.definer if same
                                             else None, taken=not same))
                continue
            if not _SQL_MODE.fullmatch(item.sql_mode):
                raise ValueError(f"the saved sql_mode is not a list of mode names: {item.sql_mode[:80]!r}")
            with _lock_wait(db):
                db.execute("SET SESSION sql_mode = %s", (item.sql_mode,))
                db.execute(f"USE {_q(schema)}")     # the saved statement names the table without its schema
                db.execute(item.statement)
                # Back to this session's mode before binding anything else (restore's own note).
                db.execute("SET SESSION sql_mode = %s", (session_mode,))
            _restored(db, item)
            actions.append(RestoreAction(item.name, item.table_key, True, item.definer, item.definer))
        except Exception as exc:  # noqa: BLE001 - reported per trigger: it stays pending, for its owner
            db.rollback()
            waited = getattr(exc, "errno", None) == _LOCK_WAIT_TIMEOUT
            error = (f"waited {LOCK_WAIT_SECONDS}s for a transaction on {item.table_key}" if waited
                     else str(exc)[:500])
            actions.append(RestoreAction(item.name, item.table_key, False, item.definer, None, error,
                                         lock_wait=waited, statement=item.statement))
        finally:
            db.execute("SET SESSION sql_mode = %s", (session_mode,))
    return actions


def _restored(db: TargetDb, item: SavedTrigger) -> None:
    db.execute(f"UPDATE {db.dialect.meta('saved_objects')} SET restored_at = UTC_TIMESTAMP(6) "
               "WHERE object_type = %s AND object_name = %s", (OBJECT_TYPE, item.name))
    db.commit()


def _quoted(user: str) -> str:
    name, _, host = user.partition("@")
    return f"`{name}`@`{host}`"


def by_table(triggers: Sequence[MappedTrigger]) -> Mapping[str, list[str]]:
    out: dict[str, list[str]] = {}
    for trigger in triggers:
        out.setdefault(trigger.table_key, []).append(trigger.trigger.name)
    return out
