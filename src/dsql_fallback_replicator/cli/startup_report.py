# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The start judgement as a report (``startup_plan``): ``dfr run --check``'s screen and JSON, the
items, facts, data and ``next:`` ``dfr check`` merges with init's check phase (S15), and the items
init, the dry run and the service verbs add to their own reports.

By default the screen shows the verdict (``replication would start``), what blocks replication or
needs a look (each with its commands) and ``next:``; the passed checks and the facts (where the
replicator reads from, until when it can start, the tables) need ``--verbose`` (D34). The deadline
of a first start is in the ``next:`` note.

Exit 3 reads ``cannot tell: <why>`` (X3, STYLE rule 5; the 2026-12-07 output review; no subject:
replication tells nothing itself, ``report.cannot_tell``). A target that does not answer names its
cause on the default screen (``timed out``, ``refused``) and, before the replicator's first start
(no ``run`` line in the activity log, as ``dfr start`` tells it), the network check, not the
replicator's own reconnecting: there is no replicator yet to reconnect (F9). A plan that blocks
ends with ``next: fix the item above, then check again`` (X18).
"""

from __future__ import annotations

import re
from collections.abc import Collection
from datetime import datetime, timezone
from typing import Any, Optional

from .. import activity
from ..errors import RUN_RETRIES, ReplicatorError, TargetUnavailable
from ..runnable import HOST_CONFIG, Command, dfr, program_command, start_commands
from ..startup import START_WOULD, StartupItem, StartupPlan, deadline_note, tables_text
from ..target.credentials import ORIGIN_SUBJECT
from .output import Check, count, when
from .report import REPLICATION, Fact, Report, cannot_tell, verdict_text

SUBJECT = REPLICATION
PASSED, FAILED = "would start", "would not start"
NO_ANSWER = "the target does not answer"
# connect.py's words for a target that did not answer: the place and the account, then the cause.
_CONNECT = re.compile(r"^cannot connect to the target (?P<where>\S+) as (?P<user>\S+)$")
# The cause in the driver's words, short (F9): what the default screen says after the account.
_CAUSES = (("timed out", ("timed out", "timeout")), ("refused", ("refused",)),
           ("unknown host", ("name or service not known", "nodename nor servname", "could not translate host name",
                             "unknown mysql server host", "name resolution")))
# Before the replicator's first start (F9): the network, which the clone's script checks too.
REACH_NOTE = ("check that this host reaches the target's port (security groups, DNS, the writer endpoint; "
              "the clone's script checks this), then {again}")
RECONNECTS = "the replicator reconnects by itself once the target answers; to see how it is doing"
# A remedy that checks again itself: no second "check again" under it.
_AGAIN = ("dfr init", "dfr check", "dfr start")


def ran_before() -> bool:
    """The replicator has run on this host: its activity log has a ``run`` line (``dfr start``'s own
    test)."""
    try:
        return activity.last("run") is not None
    except Exception:  # noqa: BLE001 - a record, never what decides: as before the first start
        return False


def cause(why: Optional[str]) -> Optional[str]:
    """``timed out``, ``refused`` or ``unknown host`` from the driver's text, or None."""
    text = (why or "").lower()
    return next((word for word, found in _CAUSES if any(part in text for part in found)), None)


def unreachable_text(err: ReplicatorError) -> str:
    """The item's first line: ``cannot connect to the target as dfr_run (timed out): <host:port>``."""
    found = _CONNECT.match(err.what)
    if not found:
        return err.what
    why = cause(err.why)
    return f"cannot connect to the target as {found['user']}" + (f" ({why})" if why else "") + f": {found['where']}"


# On a database that exists now (target.existing) the access script checks it (NC-33).
EXISTING_REACH_NOTE = ("check that this host reaches the target's port (security groups, DNS, the writer endpoint; "
                       "the access script checks this), then {again}")


def reach_note(again: str = "check again", *, cfg: Any = None) -> str:
    """Before the first start, the remedy of a target that does not answer (F9); ``cfg``: its
    words on a database that exists now (target.existing)."""
    if getattr(getattr(cfg, "target", None), "existing", None):
        return EXISTING_REACH_NOTE.format(again=again)
    return REACH_NOTE.format(again=again)


def item_check(item: StartupItem) -> Check:
    """One plan item as a report item: the text and its why as the detail lines, the note and the
    commands as the remedy. A passed check carries no code: the codes name what stops replication or
    needs a look (the runbook's "Why replication does not start")."""
    detail = item.text + (f"\n{item.why}" if item.why else "")
    kind = getattr(item.error, "kind", None) if isinstance(item.error, ReplicatorError) else None
    return Check(item.mark, item.label, detail, item.note, item.commands,
                 None if item.mark == "ok" else item.code, item.verbose, kind)


def plan_checks(plan: StartupPlan, *, skip_codes: Collection[str] = ()) -> list[Check]:
    """For init and the dry run: the plan's items, without the codes the caller reported itself, and
    one passed item ``start  dfr start would start replication`` (shown with --verbose only) when
    nothing blocks."""
    checks = [item_check(item) for item in plan.items if item.code not in skip_codes]
    if not plan.blocked and not any(check.detail == START_WOULD for check in checks):
        checks.append(Check("ok", "start", START_WOULD))
    return checks


def plan_facts(plan: StartupPlan, now: datetime) -> list[Fact]:
    facts: list[Fact] = []
    if plan.reads_from:
        facts.append(Fact("reads from", plan.reads_from))
    if plan.start_before is not None:
        left = deadline_note(plan.start_before, now).split(" (in ", 1)[-1].rstrip(")")
        retention = f"; Kinesis retention {plan.retention_hours}h" if plan.retention_hours else ""
        facts.append(Fact("start before", f"{when(plan.start_before, now, ago=False)} (in {left}{retention})"))
    if plan.tables is not None:
        facts.append(Fact("tables", tables_text(plan.tables)))
    if plan.running:
        facts.append(Fact("running", plan.running))
    return facts


def next_step(plan: StartupPlan, now: datetime) -> tuple[Optional[str], tuple[Command, ...]]:
    """What to do once nothing blocks: start replication (before its deadline), or, while it is on,
    see how it is doing."""
    if plan.blocked:
        return None, ()
    if plan.running:
        return "see how it is doing", (dfr("status"),)
    if plan.start_before is not None:
        return deadline_note(plan.start_before, now), start_commands()
    return "start replication", start_commands()


def _shard_json(plan: StartupPlan) -> list[dict[str, Any]]:
    return [{"shard_id": s.shard_id, "position": s.position, "bound": s.bound.isoformat(),
             "expires_at": s.expires_at.isoformat(), "never_read": s.never_read} for s in plan.shards]


def plan_data(plan: StartupPlan) -> dict[str, Any]:
    """The plan in ``run --check``'s document (``data``), and in ``dfr check``'s (``data.plan``)."""
    return {"started": plan.started, "frozen": plan.frozen, "running": plan.running,
            "start_before": plan.start_before.isoformat() if plan.start_before else None,
            "tables": plan.tables, "shards": _shard_json(plan)}


def plan_report(plan: StartupPlan, *, config_label: str, command: str = "run --check",
                now: Optional[datetime] = None) -> Report:
    """The plan as ``run --check`` shows it: the items, the facts (reads from, start before, tables,
    running), one ``next:`` per state, and the plan's exit code (D3)."""
    now = now or datetime.now(timezone.utc)
    checks = [item_check(item) for item in plan.items]
    fails = [item for item in plan.items if item.mark == "fail"]
    verdict = None
    if fails and all(item.unchecked for item in fails):
        verdict = cannot_tell(None, fails[0].text)
    note, commands = next_step(plan, now)
    # X18: the check again, unless an item's remedy already ends in one (``check it again: dfr init``).
    again = any(c.text.startswith(_AGAIN) for item in fails for c in item.commands)
    if fails and plan.exit_code == 1 and command == "run --check" and not again:
        note, commands = again_step(len(fails), config_label)
    return Report(command=command, config=config_label, checks=checks, facts=plan_facts(plan, now),
                  next_note=note, next=commands, verdict=verdict or verdict_text(SUBJECT, checks, passed=PASSED,
                                                                                failed=FAILED),
                  subject=SUBJECT, exit_code=plan.exit_code, data=plan_data(plan))


def host_command(config_label: str, *words: str) -> Command:
    """``dfr <words>`` for the service's configuration, or the program with a rehearsal's file,
    which the wrapper does not take (``runnable.program_command``): the commands these screens
    print for the file they judged."""
    label = config_label or HOST_CONFIG
    return dfr(*words) if label == HOST_CONFIG else program_command(label, *words)


def again_step(fails: int, config_label: str) -> tuple[str, tuple[Command, ...]]:
    """``next: fix the item above, then check again`` with ``dfr check``, the check a person runs
    (``run --check`` is the machine's; X18), or the program's with a rehearsal's file."""
    items = "the item" if fails == 1 else f"the {count(fails, 'item')}"
    return f"fix {items} above, then check again", (host_command(config_label, "check"),)


def unreachable_report(err: ReplicatorError, *, config_label: str, command: str = "run --check",
                       cfg: Any = None) -> Report:
    """``target_unreachable`` (the target does not answer) or ``kinesis_unreachable``: the verdict
    ``cannot tell: <what>`` (X3), exit 3. The target's item names the cause; before the replicator's
    first start its remedy is the network's, with ``dfr check`` (F9), after it the replicator's own
    reconnecting."""
    target = isinstance(err, TargetUnavailable)
    code, label = ("target_unreachable", "target") if target else ("kinesis_unreachable", "Kinesis stream")
    origin = getattr(err, "origin", None) if target else None
    # The commands for the file judged (a rehearsal's too, as again_step's).
    if origin in ORIGIN_SUBJECT:
        # Secrets Manager or this host's AWS credentials did not answer, not the target (S8; the
        # review of 2026-12-08, R3-1/R5-A): the resolver's own note, chosen by the kind of failure,
        # never the target's port; "the replicator retries" only once it has run (F9).
        note = (err.action or "") if ran_before() else (err.action or "").removesuffix(f"; {RUN_RETRIES}")
        note, commands = note or reach_note(cfg=cfg), (host_command(config_label, "check"),)
    elif target and not ran_before():
        note, commands = reach_note(cfg=cfg), (host_command(config_label, "check"),)
    elif target:
        note, commands = RECONNECTS, (host_command(config_label, "status"),)
    else:
        note = err.action or "the replicator retries once Kinesis answers; to see how it is doing"
        commands = (host_command(config_label, "status"),)
    first = unreachable_text(err) if target else err.what
    detail = first + (f"\n{err.why}" if err.why else "")
    check = Check("fail", label, detail, note, commands, code, kind=err.kind)
    subject = ORIGIN_SUBJECT.get(origin or "") or (NO_ANSWER if target else "Kinesis does not answer")
    return Report(command=command, config=config_label, checks=[check], verdict=cannot_tell(None, subject),
                  subject=SUBJECT, exit_code=3, data={"started": None, "frozen": None, "running": None,
                                                      "start_before": None, "tables": None, "shards": []})


__all__ = ["NO_ANSWER", "REACH_NOTE", "again_step", "cause", "host_command", "item_check", "next_step", "plan_checks",
           "plan_data", "plan_facts", "plan_report", "ran_before", "reach_note", "unreachable_report",
           "unreachable_text"]
