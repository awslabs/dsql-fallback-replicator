# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``dfr check`` and ``dfr run --check``: whether replication would start now, and if not, why and
what to do (design D3, S15). Both change nothing.

``dfr run --check`` (``run_check``, the machine's form with ``--json``) opens the target as the
replicator's account, as the replicator does, then makes its start judgement (``startup_plan``)
without taking the lease or writing anything.

``dfr check`` (``run_full_check``, S15) is init's check phase (``init_report(phase="check")``,
which writes nothing, §3.5) and the start judgement on the stored state, merged into one report:

- not prepared (the plan's ``state_store`` missing or older, ``init_not_passed``, ``stream_identity``
  unrecorded, ``config_not_checked`` before the start) is one ``✗ prepared`` item
  ``[not_prepared]`` whose remedy is starting replication (``dfr start`` prepares the target after
  showing the list and asking: ``starting replication prepares it``), with what init would change
  as the section ``init would change:`` and ``next: dfr start``. ``dfr init``, which prepares without starting, is a ``--verbose`` line of the item: one
  command for one problem (S29; the 2026-12-07 output review, finding F5);
- with ``target.clone_of`` set and no ``<stem>.d/50-clone.yaml`` (``host_state.before_clone``), the
  target's checks wait: ``check: replication would not start yet: no clone yet`` and ``✗ prepared``
  ``[no_clone]`` with ``./dfr-run clone``, and no connection is made. Before the AWS preparation
  dfr's AWS step says so instead (``[aws_missing]`` or ``[cdc_not_active]`` with the preparation's
  step, the bootstrap block when none was printed; the 2026-12-07 output review, finding NS1).
  ``run --check`` says the same (exit 1), so that ``dfr start``, whose first child it is, refuses
  with it: the 2026-12-07 hands-on test got the original's secret refused there instead;
- a drop of this target's state that still stands (S12: no INIT_KEY after it) and a target not
  prepared: ``✗ prepared`` ``[state_dropped]`` with the rebuild's steps, init not run;
- prepared (INIT_KEY for the configuration's digests, S10): the row counts are not compared
  again (the first init's counts were the gate, D47); ``--for-start`` (start's child, §5.6) never
  counts them: init counts them once, after the question.

Exit codes, as ``run --check``'s (D3):

- 0: replication would start;
- 1: a check says no (a block, AccessDenied, a missing stream, a refused login, TLS, the sentinel,
  not prepared); ``next:`` is to fix the items and check again (F4, X18), or ``dfr start`` when the
  target is not prepared;
- 3: it cannot tell (``check: cannot tell: <why>``, X3: the target or Kinesis out of reach,
  throttled or timed out), and for ``dfr check`` also when only DSQL could not be checked
  (replication does not need it, D28): those items are then a look (``!``);
- 4: replication is frozen by rollback.

The credentials of the replicator's account that could not be got before any connection (the secret,
an IAM token, the password variable) are their own item, ``[target_secret]`` or
``[target_credentials]`` with the resolver's remedy, not a refused login (E14). A target that does
not open leaves its own checks unrun, and the More line says so (F7). The notes come last (X5).

An invalid configuration exits 2 before this runs (the configuration is loaded first).
"""

from __future__ import annotations

import dataclasses
import inspect
import json
import re
import sys
from collections.abc import Iterable, Mapping, Sequence
from datetime import datetime, timezone
from typing import Any, Optional, TextIO

from .. import host_state
from ..apply.errors import is_connection_loss
from ..config.model import ReplicatorConfig
from ..errors import ReplicatorError, TargetUnavailable
from ..redact import redact
from ..runnable import (Command, config_show, dfr, file_command, in_context, return_to_dsql_steps,
                        set_password_command)
from ..services import Services
from ..source.retention import with_margin
from ..startup import StartupItem, StartupPlan, startup_plan
from . import live
from .output import WIDTH, Check, cells, count, prose_lines, when
from .report import Fact, Report, cannot_tell, render_json, render_text, verdict_text
from .startup_report import (
    FAILED,
    PASSED,
    SUBJECT,
    again_step,
    item_check,
    next_step,
    plan_data,
    plan_facts,
    plan_report,
    unreachable_report,
)

COMMAND = "run --check"
CHECK = "check"                     # dfr check's Report.command: More: dfr check --verbose
_TLS_WORDS = ("ssl", "tls", "certificate", "not encrypted", "secure transport")
_UNKNOWN_DATABASE = re.compile(r'database "[^"]*" does not exist|unknown database')

# The plan's codes that mean "init has not prepared this target" (S15): one ✗ prepared item.
# state_store only when _dfr_meta is missing or older (a newer one needs the newer replicator);
# config_not_checked only before the start (after it, a look whose command is dfr start).
NOT_PREPARED = ("state_store", "init_not_passed", "stream_identity", "config_not_checked")
# The plan's items dfr check shows although init reports the rest of PLAN_SKIP itself: the
# configuration init checked and its pass (init records a new one), Kinesis' answer (an outage is
# "could not check", exit 3, which init's item does not carry), and the triggers the replicator
# would refuse (on a prepared target; before, init's would-change list names them).
_SHOWN_FROM_PLAN = frozenset({"config_not_checked", "config_unrecorded", "config_checked", "init_passed",
                              "kinesis_unreachable", "kinesis_denied", "kinesis_missing", "kinesis_error",
                              "triggers"})
_KINESIS_FAILS = frozenset({"kinesis_unreachable", "kinesis_denied", "kinesis_missing", "kinesis_error"})
# init's item that dfr check leaves out: the start asks the migration question (data.migration_needed).
_ASKED_BY_THE_START = frozenset({"migration_not_confirmed"})
# What --for-start's document carries (§5.6), in every state.
DATA_KEYS = ("prepared", "needs_init", "first_init", "started", "frozen", "dropped", "would_change", "digest",
             "migration_needed", "plan")
# The would-change list's names shown by default; the rest with --verbose (§3.5).
NAMES_SHOWN = 5
WOULD_CHANGE = "init would change:"
# A ✗ prepared [not_prepared] (F5): dfr start prepares it, after the list and the question. In
# the operator's words, not "the start" as a noun (STYLE, rules that stay).
START_PREPARES = "starting replication prepares it: it shows the list below and asks first"
INIT_ONLY = "dfr init alone prepares it without starting replication"
_RESOLVER = "dsql_fallback_replicator.target.credentials"


def _show(key: str) -> Command:
    """``dfr config KEY``: the value and the file that sets it (S18)."""
    return config_show(key)


def _login_commands(cfg: ReplicatorConfig, err: ReplicatorError) -> tuple[str, tuple[Command, ...]]:
    """What to look at after the target refused the replicator's connection: TLS, an unknown
    database, the password variable, or the secret (or the IAM user)."""
    text = f"{err.what}\n{err.why or ''}".lower()
    if any(word in text for word in _TLS_WORDS):
        return "check the TLS settings: which file sets them", (_show("target.tls"),)
    if _UNKNOWN_DATABASE.search(text):
        # PostgreSQL: the login itself was accepted, the database is not there.
        return "check target.database: which file sets it", (_show("target.database"),)
    creds = cfg.target.credentials
    if creds.password_env:
        name = creds.password_env
        return (f"the password in {name} was refused: set it again (it goes in the env file)",
                (set_password_command(name),))
    return ("check the credentials of the replicator's account: which file sets them",
            (_show("target.credentials"),))


def resolving(err: BaseException) -> bool:
    """The error came before any connection: this host could not get the replicator's credentials
    (the secret, an IAM token, the password variable), raised by the resolver (E14). The target
    was never asked, so it is no refused login."""
    trace = err.__traceback__
    while trace is not None:
        if trace.tb_frame.f_globals.get("__name__") == _RESOLVER:
            return True
        trace = trace.tb_next
    from ..target.credentials import SECRET_CODE, SECRET_UNREACHABLE

    if getattr(err, "code", None) in (SECRET_CODE, SECRET_UNREACHABLE):
        return True
    what = getattr(err, "what", "")
    return what.startswith(("cannot create an IAM", "environment variable "))


def login_report(cfg: ReplicatorConfig, err: ReplicatorError, *, config_label: str) -> Report:
    """``target_login``: the target answered and refused the replicator's connection (credentials,
    TLS, an unknown database): a "no", exit 1. Credentials this host could not get before connecting
    are ``target_secret`` (the host could not read the target's secret, credentials.SECRET_CODE) or
    ``target_credentials`` (an IAM token, the password variable), with the resolver's own note and
    commands (E14): the clone's script for a denied secret, so the credentials are not to blame (the
    2026-12-07 output review, F2). A secret's why is on the default screen, as init's item has it
    (Checklist.add_error): the role, the action and the secret's name (the review of K1). AWS's
    whole answer is a further line, shown with --verbose."""
    from ..target.credentials import SECRET_CODE

    secret = getattr(err, "code", None) == SECRET_CODE
    detail = (f"{err.what}: {err.why}" if secret and err.why else
              err.what + (f"\n{err.why}" if err.why else ""))
    if getattr(err, "detail", None):
        detail += "\n" + " ".join(str(err.detail).split())
    if secret or resolving(err):
        code = SECRET_CODE if secret or cfg.target.credentials.secret_arn else "target_credentials"
        check = Check("fail", "target", detail, err.action, tuple(err.commands), code, kind=err.kind)
    else:
        note, commands = _login_commands(cfg, err)
        check = Check("fail", "target", detail, note, commands, "target_login", kind=err.kind)
    note, commands = again_step(1, config_label)
    return Report(command=COMMAND, config=config_label, checks=[check], next_note=note, next=commands,
                  verdict=f"{SUBJECT} {FAILED}: 1 item blocks it", subject=SUBJECT, exit_code=1,
                  data={"started": None, "frozen": None, "running": None, "start_before": None, "tables": None,
                        "shards": []})


def _lost(exc: BaseException) -> TargetUnavailable:
    what = getattr(exc, "what", None) or str(exc).strip() or type(exc).__name__
    return TargetUnavailable("the connection to the target was lost", why=redact(what))


def _close(db: Any) -> None:
    try:
        db.close()
    except Exception:  # noqa: BLE001 - the report is what matters; a lost connection closes badly
        pass


# Line 1 while replication runs with a changed configuration (G06-check-config-changed, G02's words).
RUNNING_CHANGED = "running: replication is on, but not with the changed configuration"
# The facts dfr check's text shows (G06-check-before-init-verbose); --json keeps them all.
_TEXT_FACTS = ("configuration", "reads from")
# A preview's heading in check's text: only --verbose and the record show it.
_PREVIEW = "would "


def text_reports(report: Report) -> tuple[Report, Report]:
    """dfr check's two renderings (the 2026-12-18 redesign, G06): the default screen's report and
    the full one (--verbose, and the record: canonical 3). Under a ``not yet:`` line 1 the
    preparation's item is a planned step, no row: it shows as a note in the full rendering. The
    full rendering has ``checks:`` and ``facts:`` headings and the would-change preview; the
    default screen neither. --json is built from ``report`` itself, unchanged."""
    checks = list(report.checks)
    # The text-only attributes _merged leaves (read first: a replaced report has none).
    preview = getattr(report, _PREVIEW_ATTRIBUTE, None)
    shown_next = getattr(report, _NEXT_ATTRIBUTE, None)
    prepared = getattr(report, _PREPARED_ATTRIBUTE, None)
    if prepared is None and report.data.get("not_prepared"):
        prepared = prepared_row(report.data["not_prepared"])
    # A target not prepared is a planned step: no row on the screen, a · row in the full rendering;
    # the document keeps the fail item and its code (dfr start reads needs_init).
    full_checks = [(prepared or dataclasses.replace(check, state="info", action=None, commands=()))
                   if check.code == "not_prepared" else check for check in checks]
    screen_checks = [check for check in checks if check.code != "not_prepared"]
    full_checks, screen_checks = not_yet_labelled(report, full_checks), not_yet_labelled(report, screen_checks)
    if report.state == RUNNING_CHANGED:
        # Line 1 says it (G06-check-config-changed): no ! row on the screen, and the full rendering
        # lists the look once, under checks: (only a fail or warn row with a short form repeats
        # above that heading). The document keeps the item.
        screen_checks = [check for check in screen_checks if check.code != "config_not_checked"]
        full_checks = [dataclasses.replace(check, short=None) if check.code == "config_not_checked" else check
                       for check in full_checks]
    facts = [fact for fact in report.facts if fact.label in _TEXT_FACTS] if report.command == CHECK else report.facts
    if any(check.state == "fail" and check.step is not None for check in checks):
        # The first blocker's step is the one next: (conventions §2); the document keeps its note.
        report = dataclasses.replace(report, next=(), next_note=None, next_label=None)
    elif shown_next:
        label, commands = shown_next
        report = dataclasses.replace(report, next=tuple(commands), next_label=label or report.next_label)
    sections = [preview if preview and heading == WOULD_CHANGE else (heading, lines)
                for heading, lines in report.sections if not (preview == () and heading == WOULD_CHANGE)]
    full = dataclasses.replace(report, checks=full_checks, facts=facts, headings=True, sections=sections)
    # What a start would change is shown once, in dfr start's preview: the record and --verbose only.
    screen = dataclasses.replace(report, checks=screen_checks, facts=facts,
                                 sections=[(heading, lines) for heading, lines in report.sections
                                           if heading != WOULD_CHANGE and not heading.startswith(_PREVIEW)])
    return screen, full


def not_yet_labelled(report: Report, checks: Sequence[Check]) -> list[Check]:
    """``checks`` for the text of ``report``: under a ``not yet:`` line 1 with a next: label
    (``not_yet_words``), the lone not-yet item's step is next: (report.LIFTED), under the screen's
    label, which puts the precondition first and cites nothing. The document keeps host_state's
    note (dfr check's and init's text alike)."""
    if not ((report.state or "").startswith("not yet:") and report.next_label):
        return list(checks)
    labelled: list[Check] = []
    for check in checks:
        if check.state == "fail" and check.code in _NOT_YET_CODES and check.commands:
            if check.short:
                # A fact under line 1 (G02-aws-missing-rerun: what the preparation left missing): the
                # item is its ✗ row and its step next: (Check.step, screen only).
                check = dataclasses.replace(check, action=None, commands=(),
                                            step=(report.next_label, tuple(check.commands)))
            else:
                check = dataclasses.replace(check, action=report.next_label)
        labelled.append(check)
    return labelled


def _write(report: Report, out: TextIO, *, as_json: bool, verbose: bool, color: bool) -> int:
    if as_json:
        out.write(json.dumps(render_json(report), default=str, indent=2) + "\n")
        return report.exit_code
    from .. import activity
    from .output import say_details

    screen, full = text_reports(report)
    activity.said(report.screen_line)
    shown = render_text(full if verbose else screen, verbose=verbose, color=color)
    kept = None if verbose else render_text(full, verbose=True)
    activity.show(out, shown + "\n", full=None if kept is None else kept + "\n")
    if report.exit_code == 3 or (report.state or "").startswith(("cannot tell", "dry run")):
        say_details(out, CHECK, color=color)
    return report.exit_code


def run_check(cfg: ReplicatorConfig, services: Services, *, config_label: str, out: TextIO,
              as_json: bool = False, color: bool = False, verbose: bool = False,
              now: Optional[datetime] = None) -> int:
    """Open the target as the replicator's account (``TargetUnavailable``: ``target_unreachable``,
    exit 3; another error of ``open_target``: ``target_login``, exit 1), then the sentinel check and
    the plan. Before the clone, no connection: ``[no_clone]``, exit 1 (S15). Prints the report
    (``--json``: the document) and returns its exit code. ``now``: the plan's clock (default: the
    current time), as ``full_check_report``'s."""
    now = now or datetime.now(timezone.utc)
    missing = host_state.before_clone(cfg, config_label, aws=getattr(services, "aws", None),
                                      state_dir=getattr(services, "state_dir", None))
    if missing is not None:
        return _write(_no_clone_report(cfg, config_label, missing, command=COMMAND), out, as_json=as_json,
                      verbose=verbose, color=color)
    report: Optional[Report] = None
    try:
        db = services.open_target(cfg)
    except ReplicatorError as err:
        # A database that exists now, its access not granted yet (batch F, NC-31): the access script.
        access = _before_access(cfg, config_label, services, err)
        if access is not None:
            return _write(_no_clone_report(cfg, config_label, access, command=COMMAND), out, as_json=as_json,
                          verbose=verbose, color=color)
        if isinstance(err, TargetUnavailable):
            report = unreachable_report(err, config_label=config_label, command=COMMAND, cfg=cfg)
        else:
            report = login_report(cfg, err, config_label=config_label)
    else:
        try:
            plan = startup_plan(cfg, services, db, now=now, config_path=config_label)
            report = plan_report(plan, config_label=config_label, command=COMMAND, now=now)
            report = dataclasses.replace(report, facts=margin_facts(report.facts))
        except TargetUnavailable as err:
            report = unreachable_report(err, config_label=config_label, command=COMMAND, cfg=cfg)
        except Exception as exc:
            if not is_connection_loss(exc):
                raise
            report = unreachable_report(_lost(exc), config_label=config_label, command=COMMAND, cfg=cfg)
        finally:
            _close(db)
    return _write(report, out, as_json=as_json, verbose=verbose, color=color)


# ----------------------------------------------------------------------------- dfr check (S15)


def change_dict(change: Any) -> dict[str, Any]:
    """One entry of init's would-change list (``Change(where, what, names, verbose)``, S33, or its
    document) as §5.6's document holds it: ``{"where", "what", "names", "verbose"}``."""
    if isinstance(change, Mapping):
        def get(key: str) -> Any:
            return change.get(key)
    else:
        def get(key: str) -> Any:
            return getattr(change, key, None)
    names = get("names") or ()
    return {"where": str(get("where") or ""), "what": str(get("what") or ""), "names": [str(name) for name in names],
            "verbose": bool(get("verbose"))}


def _where_line(where: str) -> str:
    """``in DSQL`` or ``on <the target's place>``: the heading of one place's changes."""
    if where.casefold() in ("dsql", "aurora dsql"):
        return "in DSQL"
    if where.startswith(("in ", "on ")):
        return where
    return f"on {where}"


def would_change_lines(changes: Iterable[Any], *, verbose: bool = False, width: int = WIDTH) -> list[str]:
    """``init would change:``'s lines (§2.9, §3.5): each place once, in the list's order (DSQL
    first, the apply order), its changes under it at indent 4, the names at indent 6. Without
    ``verbose`` the verbose changes are left out and a list of more than five names shows the
    first five and ``and N more (--verbose lists them)``. Every line wrapped at ``width``."""
    places: dict[str, list[dict[str, Any]]] = {}
    for change in map(change_dict, changes):
        if change["verbose"] and not verbose:
            continue
        places.setdefault(change["where"], []).append(change)
    lines: list[str] = []
    for where, items in places.items():
        lines += prose_lines(_where_line(where), indent=2, hang=4, width=width)
        for item in items:
            names = item["names"]
            lines += prose_lines(item["what"] + (":" if names else ""), indent=4, hang=4, width=width)
            if not names:
                continue
            shown = names if verbose or len(names) <= NAMES_SHOWN else names[:NAMES_SHOWN]
            text = ", ".join(shown)
            if len(shown) < len(names):
                text += f" and {len(names) - len(shown)} more (--verbose lists them)"
            lines += prose_lines(text, indent=6, hang=6, width=width)
    return lines


def _init_changes(init: Report) -> tuple[list[dict[str, Any]], Optional[str], Optional[list[str]]]:
    """init's would-change list, its digest (S33) and, for a report that carries only the section,
    the section's lines."""
    changes = init.data.get("would_change")
    if changes is None:
        changes = getattr(init, "would_change", None)
    digest = init.data.get("digest") or getattr(init, "digest", None)
    if changes is None:
        section = next((lines for heading, lines in init.sections if heading == WOULD_CHANGE), None)
        return [], digest, list(section) if section is not None else None
    return [change_dict(change) for change in changes], digest, None


def _key(check: Check) -> tuple[str, str, Optional[str], str]:
    return check.state, check.label, check.code, (check.detail.splitlines() or [""])[0]


def _with_again(options: Any, again: str) -> Any:
    """init's options with the command its remedies name (S41: ``start`` for start's child), when
    its options carry one (``again``)."""
    if again == "init" or not dataclasses.is_dataclass(options):
        return options
    if "again" not in {f.name for f in dataclasses.fields(options)}:
        return options
    return dataclasses.replace(options, again=again)


def _again_argument(report: Any, again: str) -> dict[str, str]:
    """``again`` for init's report when it takes the argument itself (as ``run_init`` does), so that
    start's child names ``dfr start`` whichever of the two carries it."""
    if again == "init":
        return {}
    try:
        parameters = inspect.signature(report).parameters
    except (TypeError, ValueError):
        return {}
    return {"again": again} if "again" in parameters else {}


def _seen_argument(report: Any, seen: dict[str, Any]) -> dict[str, Any]:
    """``seen`` for init's report when it takes it (``init_report``): what init read that check's
    screen uses (the Kinesis stream's summary, for the first start's deadline)."""
    try:
        parameters = inspect.signature(report).parameters
    except (TypeError, ValueError):
        return {}
    takes = "seen" in parameters or any(p.kind == inspect.Parameter.VAR_KEYWORD for p in parameters.values())
    return {"seen": seen} if takes else {}


def first_deadline(cfg: ReplicatorConfig, plan: Optional[StartupPlan], kinesis: Any) -> Optional[datetime]:
    """The first start's deadline: the plan's once _dfr_meta exists, else from the stream init read
    (``startup.first_start_deadline``)."""
    from ..startup import first_start_deadline

    if plan is not None and plan.start_before is not None:
        return plan.start_before
    if kinesis is None:
        return None
    return first_start_deadline(getattr(cfg.baseline, "cutover_at", None), getattr(kinesis, "created_at", None),
                                getattr(kinesis, "retention_hours", None))


def first_start_label(cfg: ReplicatorConfig, start_before: Optional[datetime], *, prepared_: bool) -> str:
    """next:'s label before the first start, by the target's kind (G06-check-before-init): a clone
    (or a prepared target, whose init confirmed the migration) ``start replication before
    <deadline>``; target.existing ``once nothing replicates from <id> into DSQL``; a target of your
    own ``once the migration's replication has stopped``."""
    from ..startup import deadline_label

    if prepared_ or cfg.target.clone_of:
        return deadline_label(start_before)
    if cfg.target.existing:
        return f"once nothing replicates from {cfg.target.existing} into DSQL"
    return "once the migration's replication has stopped"


def screen_rows(checks: Sequence[Check]) -> list[Check]:
    """The fail and warn items as a short screen's rows (conventions §2): one line each, the item's
    first line; one too long for the row is cut before its first ``: `` (``3 of 45 tables differ,
    each by a few rows more in DSQL``: the rest is the record's). The first blocker's remedy as
    next:'s step (``Check.step``). Screen only."""
    rows: list[Check] = []
    for check in checks:
        if check.state in ("fail", "warn") and check.short is None:
            first = (check.detail.splitlines() or [""])[0]
            step = (check.action or "", tuple(check.commands)) if check.commands else None
            check = dataclasses.replace(check, short=_row_text(check.label, first), step=step)
        rows.append(check)
    return rows


def _row_text(label: str, first: str) -> str:
    """``<label>: <first>``, or its head before the first ``: `` when the whole does not fit the
    row (``  ✗ `` and 72 cells); the whole when the head does not fit either."""
    row = f"{label}: {first}" if first else label
    if cells(f"  ✗ {row}") <= WIDTH:
        return row
    head = first.split(": ", 1)[0]
    shorter = f"{label}: {head}"
    return shorter if cells(f"  ✗ {shorter}") <= WIDTH else row


def _zulu(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _folded(item: StartupItem) -> bool:
    """A plan item that means init has not prepared the target (``NOT_PREPARED``)."""
    if item.mark != "fail" or item.code not in NOT_PREPARED:
        return False
    return not (item.code == "state_store" and "newer than this replicator" in item.text)


def prepared(plan: StartupPlan) -> bool:
    """S10's "prepared": ``_dfr_meta`` at the current schema version, an init passed for the
    configuration's digests (INIT_KEY), the stream identity recorded."""
    codes = {item.code for item in plan.items}
    return {"state_store_current", "init_passed", "config_checked"} <= codes and "stream_identity" not in codes


def _reason(item: StartupItem) -> str:
    if item.code == "state_store" and item.text == "_dfr_meta does not exist on the target":
        return "init has not run on this target"
    if item.code == "config_not_checked":
        return f"the configuration {item.text}"
    return item.text


def _prepared_check(folded: Sequence[StartupItem]) -> Check:
    """``✗ prepared  init has not run on this target [not_prepared]``, the start as its remedy
    (F5), as the document keeps it (decision 4: --json unchanged); the screens show
    ``prepared_row`` instead (G06). ``--verbose`` named the plan's codes and ``dfr init``."""
    detail = "\n".join([_reason(folded[0]), *(f"{item.text} [{item.code}]" for item in folded), INIT_ONLY])
    return Check("fail", "prepared", detail, START_PREPARES, (), "not_prepared")


def prepared_row(found: Sequence[Any], noun: str = "the target") -> Check:
    """The record's and --verbose's row of a target not prepared (G06-check-before-init-verbose):
    ``· prepared  not yet: _dfr_meta does not exist on the clone [not_prepared]``, a planned step,
    never a fix. ``found``: the folded plan items, or the document's ``data.not_prepared``."""
    first = found[0]
    code = first.get("code") if isinstance(first, Mapping) else first.code
    text = str((first.get("text") if isinstance(first, Mapping) else first.text) or "")
    if code == "state_store" and text == "_dfr_meta does not exist on the target":
        reason = f"_dfr_meta does not exist on {noun}"
    elif code == "config_not_checked":
        reason = f"the configuration {text}"
    else:
        reason = text
    return Check("info", "prepared", f"not yet: {reason}", None, (), "not_prepared")


def _drop_json(marker: Any) -> Optional[dict[str, Any]]:
    if marker is None:
        return None
    return {"dropped_at": _zulu(marker.dropped_at), "by": marker.by, "frozen": marker.frozen}


def _standing_drop(cfg: ReplicatorConfig, services: Services, config_label: str,
                   plan: Optional[StartupPlan]) -> tuple[Optional[Any], Optional[Check]]:
    """The drop marker of this target that still stands (S12): none, another target's, one a newer
    ``50-clone.yaml`` superseded, or one an INIT_KEY after it ended are None. A marker that cannot be
    read is a failed item (the plan says it too once ``_dfr_meta`` is there)."""
    from .. import host_state
    from ..sentinel import state_dir

    if plan is not None and plan.item("state_store") is None:
        marker = plan.dropped                # read by the plan, with _dfr_meta there
    else:
        target = cfg.target
        try:
            marker = host_state.read_drop_marker(services.state_dir or state_dir(), host=target.host,
                                                 port=target.effective_port, database=target.database,
                                                 config_path=config_label)
        except ReplicatorError as exc:
            detail = exc.what + (f"\n{exc.why}" if exc.why else "")
            return None, Check("fail", "state drop", detail, exc.action, exc.commands, "drop_marker", kind=exc.kind)
    if marker is None:
        return None, None
    passed = plan.init_passed_at if plan is not None else None
    if passed is not None and passed > marker.dropped_at:
        return None, None
    return marker, None


def _base(*, config_label: str, checks: list[Check], verdict: str, exit_code: int, data: Mapping[str, Any],
          next_note: Optional[str] = None, next_commands: tuple[Command, ...] = (), facts: Sequence[Any] = (),
          sections: Optional[list[tuple[str, list[str]]]] = None) -> Report:
    document = {key: None for key in DATA_KEYS}
    document.update(would_change=[], migration_needed=False)
    document.update(data)
    return Report(command=CHECK, config=config_label, checks=checks, facts=list(facts), next_note=next_note,
                  next=next_commands, verdict=verdict, subject=SUBJECT, exit_code=exit_code, data=document,
                  sections=sections or [])


def no_clone_check(missing: host_state.NotYet) -> Check:
    """``✗ prepared`` with the "not yet" error's code (``[no_clone]``, or ``[aws_missing]`` /
    ``[cdc_not_active]`` before the AWS preparation), as an item of check's, init's, ``run
    --check``'s and ``run --dry-run``'s reports (S15, STYLE rule 1): its text the shared item
    words, its further lines (``--verbose``) the why's, its remedy the shared note and command. A
    step whose remedy is the admin shell's block goes under the report (``not_yet_sections``)."""
    why = (missing.why or "").splitlines()
    details = why[1:] if missing.code in ("no_clone", "no_access") else why
    detail = "\n".join([missing.item, *details])
    if missing.block or missing.then:
        return Check("fail", "prepared", detail, None, (), missing.code)
    return Check("fail", "prepared", detail, missing.action, missing.commands, missing.code)


def not_yet_sections(missing: host_state.NotYet) -> list[tuple[str, list[str]]]:
    """The admin shell's block of a "not yet" step (the bootstrap or tools-only block, then its
    command) as a report's section after the items (``NotYet.next_lines``); ``[]`` when the item
    carries its remedy. The document keeps it as the section's lines, plain and without copy
    markers: the screen marks and paints its blocks (``output.section_lines``)."""
    if not (missing.block or missing.then):
        return []
    return [("", missing.next_lines(width=WIDTH, markers=False))]


def _before_access(cfg: ReplicatorConfig, config_label: str, services: Services,
                   err: BaseException) -> Optional[host_state.NotYet]:
    """Why the target did not open, when it is no failure: what is left of a teardown recorded on
    this host (``host_state.taken_down``), else ``host_state.before_access``, with the command's AWS
    client and state directory."""
    return _taken_down(cfg, config_label, services, err) or host_state.before_access(cfg, err, config_label, aws=getattr(services, "aws", None),
                                    state_dir=getattr(services, "state_dir", None))


def _taken_down(cfg: ReplicatorConfig, config_label: str, services: Services,
                err: Optional[BaseException]) -> Optional[host_state.TakenDown]:
    """``host_state.taken_down`` with the command's AWS client and state directory."""
    return host_state.taken_down(cfg, err, config_label, aws=getattr(services, "aws", None),
                                 state_dir=getattr(services, "state_dir", None))


def _no_clone_report(cfg: ReplicatorConfig, config_label: str, missing: host_state.NotYet, *,
                     command: str = CHECK) -> Report:
    """Before the clone (S15): one ``✗ prepared`` item (``[no_clone]``, or the AWS step's code
    before the preparation, NS1), exit 1, no connection made. The verdict carries the "not yet"
    (STYLE rule 1): ``check: replication would not start yet: no clone yet``. ``run --check``'s data
    says ``started`` None (not known), so that ``dfr start`` runs no ``check --for-start`` child and
    refuses with this screen (``check_said_no``)."""
    check = no_clone_check(missing)
    sections = not_yet_sections(missing)
    if command == COMMAND:
        return Report(command=COMMAND, config=config_label, checks=[check],
                      verdict=missing.would_not(SUBJECT, "start"), subject=SUBJECT,
                      exit_code=1, sections=sections,
                      data={"started": None, "frozen": None, "running": None, "start_before": None, "tables": None,
                            "shards": [], **_waits_for(missing)})
    report = _base(config_label=config_label, checks=[check], sections=sections,
                   verdict=f"check: {missing.would_not(SUBJECT, 'start')}",
                   exit_code=1, data={"prepared": False, "needs_init": True, "first_init": True, "started": False,
                                      "frozen": False, "migration_needed": True, **_waits_for(missing)})
    if isinstance(missing, host_state.TakenDown):
        # What dfr alone says of the teardown: a step left under its own "not yet"; both parts done,
        # the verdict's "replication would not start" with nothing to run.
        if missing.commands:
            report.state = missing.state
            report.checks = [dataclasses.replace(check, short=missing.rows[0] if missing.rows else None)]
        return report
    if check.detail.startswith(host_state.TEARDOWN_STATE):
        # A teardown's record, not a plan (host_state.see_next_step): its own verdict, no "not yet".
        return report
    if missing.rows:
        # dfr's ✗ row under line 1 (G02-aws-missing-rerun, G02-no-clone-old-tools): the fact, in
        # place of the item's own words on the screen (Check.short; --json keeps the item).
        report.checks = [dataclasses.replace(check, short=missing.rows[0])]
    state, label = not_yet_words(check, getattr(cfg.target, "existing", None), config=config_label)
    report.state = state
    if not sections:
        # The lone not-yet item's step is next: under this label (report.LIFTED). A block before it
        # (the tools-only block, a step after a block) keeps its own next: and then: (V4).
        report.next_label = label
    return report


AWS_NOT_CREATED = "the AWS resources are not created"
_NOT_YET_CODES = ("no_clone", "no_access", "aws_missing", "cdc_not_active")


def not_yet_words(item: Check, existing: Optional[str], *, config: Optional[str] = None) -> tuple[str, str]:
    """A "not yet" item's line 1 and next:'s label (G06-start-before-clone), for dfr check and dfr
    start alike: the planned state in the words status and bare dfr use, the precondition first in
    the label, no citation (the item's commands keep the [admin shell] tag). ``config``: the
    configuration's file, whose clone is a rehearsal's when it is not the service's
    (``runnable.in_context``, as ``host_state.no_clone`` tells it)."""
    state, label = _not_yet_pair(item, existing, rehearsal=config is not None and in_context(config))
    first = item.commands[0] if item.commands else None
    if first is not None and (first.where != "admin shell" or (
            item.code == "cdc_not_active" and not first.text.endswith("./dfr-run prepare"))):
        # Not the admin shell's script the label names (a new CDC stream's, dfr when AWS did not
        # answer): the item's own step keeps its own words.
        label = item.action or label
    return state, label


def _not_yet_pair(item: Check, existing: Optional[str], rehearsal: bool = False) -> tuple[str, str]:
    """host_state's words for the item's state (bare dfr's, G02). ``rehearsal``: the item is a
    configuration's other than the service's (``runnable.in_context``), as ``host_state.no_clone``
    tells it; its item's note says it too (``REHEARSAL_NO_CLONE_ACTION``)."""
    if item.code == "no_access":
        name = existing or "the target"
        return f"not yet: this host has no access to {name}", f"grant this host access to {name}"
    if item.code == "no_clone" and (rehearsal or item.action == host_state.REHEARSAL_NO_CLONE_ACTION):
        # A rehearsal's (dfr --config NAME): its clone comes once the CDC stream is ACTIVE.
        return host_state.REHEARSAL_NO_CLONE_STATE, host_state.REHEARSAL_NO_CLONE_ACTION
    if item.code == "no_clone":
        return host_state.NO_CLONE_STATE, host_state.NO_CLONE_ACTION
    if item.code == "cdc_not_active" or item.action == host_state.AWS_AGAIN_NOTE:
        # After a preparation (G02-aws-missing-rerun): it is not complete; its step again.
        return f"not yet: {host_state.AWS_NOT_COMPLETE}", host_state.AWS_AGAIN_NOTE
    return f"not yet: {AWS_NOT_CREATED}", host_state.AWS_BLOCK_NOTE


def _waits_for(missing: host_state.NotYet) -> dict[str, bool]:
    """The document's flag of what the target's checks wait for: ``no_clone``, or ``no_access`` for a
    database that exists now (batch F), or ``taken_down`` after a teardown."""
    if isinstance(missing, host_state.TakenDown):
        return {"taken_down": True}
    return {"no_access": True} if isinstance(missing, host_state.NoAccess) else {"no_clone": True}


def _dropped_report(marker: Any, config_label: str, plan: Optional[StartupPlan], now: datetime) -> Report:
    check = Check("fail", "prepared", "a start does not prepare a target again after a drop",
                  "rebuild it from DSQL (runbook, Returning to DSQL after a rollback)",
                  return_to_dsql_steps(unfrozen_at=_zulu(marker.dropped_at)), "state_dropped")
    verdict = (f"check: replication would not start: its state on this target was dropped at "
               f"{when(marker.dropped_at, now, ago=False)} ({marker.by}, dfr admin state drop)")
    report = _base(config_label=config_label, checks=[_rebuild_row(check)], verdict=verdict, exit_code=1,
                   data={"prepared": False, "needs_init": True, "first_init": True,
                         "started": plan.started if plan is not None else False, "frozen": False,
                         "dropped": _drop_json(marker), "plan": plan_data(plan) if plan is not None else None})
    report.state = _dry_run("the replication state of this target was dropped", "its replication state was dropped")
    return report


def _dry_run(*facts: str) -> str:
    """``dry run: a start now would be refused (<fact>)``, the longest form that fits (G06)."""
    from .output import state_line

    return state_line("dry run", [*(f"a start now would be refused ({fact})" for fact in facts),
                                  "a start now would be refused"], record=False)


def _rebuild_row(check: Check) -> Check:
    """The drop's item as a screen row: its first step (the copy block) is next:, under "rebuild it
    from DSQL"; the runbook's name and the later steps are the record's."""
    [row] = screen_rows([check])
    return dataclasses.replace(row, step=("rebuild it from DSQL", row.step[1]) if row.step else None)


def margin_facts(facts: Sequence[Fact]) -> list[Fact]:
    """The facts with ``reads from`` as a person reads it: the start margin before cutover_at
    (``5m before cutover_at 2026-12-03 04:59 UTC (baseline.start: at-timestamp)``;
    ``retention.with_margin``), where the plan's own text has none."""
    return [Fact(fact.label, with_margin(fact.value)) if fact.label == "reads from" else fact for fact in facts]


def _frozen_report(plan: StartupPlan, config_label: str, now: datetime) -> Report:
    checks = [item_check(item) for item in plan.items]
    report = _base(config_label=config_label, checks=screen_rows(checks), exit_code=plan.exit_code,
                   facts=margin_facts(plan_facts(plan, now)),
                   verdict="check: replication would not start: it is frozen by rollback",
                   data={"prepared": None, "needs_init": False, "started": plan.started, "frozen": True,
                         "dropped": _drop_json(plan.dropped), "plan": plan_data(plan)})
    report.state = _dry_run("replication is frozen by rollback")
    return report


def _out_of_reach(check: Check) -> bool:
    """A failed item about DSQL that only says it could not be read (init's D28 rule): a CDC stream
    read and found FAILED, or delivering elsewhere, is a judgement with its own fix."""
    from .init_cmd import DSQL_LABELS

    if check.state != "fail" or check.label not in DSQL_LABELS:
        return False
    return not (check.label == "CDC stream" and check.kind is None)


def _first_init(plan: Optional[StartupPlan], init: Report) -> Optional[bool]:
    if plan is not None:
        codes = {item.code for item in plan.items}
        state = plan.item("state_store")
        if "init_not_passed" in codes or (state is not None and _reason(state) == "init has not run on this target"):
            return True
        if "init_passed" in codes:
            return False
    first = init.data.get("first")
    return first if isinstance(first, bool) else None


def _say(progress: Optional[TextIO], text: str) -> None:
    if progress is not None:
        progress.write(text + "\n")
        progress.flush()


def full_check_report(cfg: ReplicatorConfig, services: Services, *, config_label: str, options: Any = None,
                      for_start: bool = False, again: str = "init", verbose: bool = False,
                      progress: Optional[TextIO] = None, now: Optional[datetime] = None) -> Report:
    """``dfr check``'s report (the module docstring). ``verbose``: the would-change list's verbose
    changes and every name are in the section (``--json`` passes True); the document's
    ``would_change`` always has them all."""
    from . import init_cmd

    now = now or datetime.now(timezone.utc)
    options = _with_again(options if options is not None else init_cmd.InitOptions(), again)
    missing = host_state.before_clone(cfg, config_label, aws=getattr(services, "aws", None),
                                      state_dir=getattr(services, "state_dir", None))
    if missing is not None:
        return _no_clone_report(cfg, config_label, missing)

    plan: Optional[StartupPlan] = None
    try:
        db = services.open_target(cfg)
    except ReplicatorError as err:
        access = _before_access(cfg, config_label, services, err)
        if access is not None:
            return _no_clone_report(cfg, config_label, access)
        if isinstance(err, TargetUnavailable):
            return _unreachable(err, config_label)
        db = None                               # init's account item says why
    if db is not None:
        _say(progress, "checking as the replicator would…")
        try:
            plan = startup_plan(cfg, services, db, now=now, config_path=config_label)
        except TargetUnavailable as err:
            return _unreachable(err, config_label)
        except Exception as exc:
            if not is_connection_loss(exc):
                raise
            return _unreachable(_lost(exc), config_label)
        finally:
            _close(db)
    if plan is not None and plan.frozen:
        return _frozen_report(plan, config_label, now)
    marker, unreadable = _standing_drop(cfg, services, config_label, plan)
    ready = plan is not None and prepared(plan)
    if plan is not None and not ready and not for_start:
        # No _dfr_meta because a teardown dropped it: no first start, and no rebuild either (the host
        # part leaves a drop marker too, so its record is asked first, as dfr alone does). dfr start's
        # own check child (for_start) reads on: start judges the record itself (start_cmd.taken_down).
        down = _taken_down(cfg, config_label, services, None)
        if down is not None:
            return _no_clone_report(cfg, config_label, down)
    if marker is not None and not ready:
        return _dropped_report(marker, config_label, plan, now)

    counts = not (ready or for_start)
    seen: dict[str, Any] = {}
    try:
        init = init_cmd.init_report(cfg, services, config_label=config_label, options=options, progress=progress,
                                    phase="check", counts=counts, **_again_argument(init_cmd.init_report, again),
                                    **_seen_argument(init_cmd.init_report, seen))
    except TargetUnavailable as err:            # the target went away during init's checks: could not check
        return _unreachable(err, config_label)
    report = _merged(cfg, plan, init, config_label=config_label, ready=ready, counts=counts, for_start=for_start,
                     verbose=verbose, now=now, extra=[unreadable] if unreadable is not None else [], marker=marker,
                     kinesis=seen.get("kinesis"))
    if report.exit_code == 1 and init.more_note:
        report.more_note = init.more_note       # F7: init's target did not open, its checks waited
    return report


def _unreachable(err: ReplicatorError, config_label: str) -> Report:
    """``check: cannot tell: the target does not answer`` (X3), exit 3, no next."""
    from .output import state_line

    report = unreachable_report(err, config_label=config_label, command=CHECK)
    target = isinstance(err, TargetUnavailable)
    shown = _base(config_label=config_label, checks=screen_rows(report.checks), verdict=f"check: {report.verdict_line}",
                  exit_code=report.exit_code, data={"could_not_check": ["target" if target else "Kinesis stream"]})
    subject = report.verdict_line.split("cannot tell: ", 1)[-1]
    shown.state = state_line("cannot tell", [*([f"{subject} ({_fact(err.why)})"] if err.why else []), subject],
                             record=False)
    return shown


def _merged(cfg: ReplicatorConfig, plan: Optional[StartupPlan], init: Report, *, config_label: str, ready: bool,
            counts: bool, for_start: bool, verbose: bool, now: datetime, extra: list[Check],
            marker: Any, kinesis: Any = None) -> Report:
    from .init_cmd import PLAN_SKIP, START_WOULD

    folded = [item for item in plan.items if _folded(item)] if plan is not None else []
    unchecked = {item.code for item in plan.items if item.unchecked} if plan is not None else set()
    kinesis_failed = plan is not None and any(item.code in _KINESIS_FAILS for item in plan.items)

    # init's items, without the plan's that its check phase added as if it had passed (FE1): the
    # plan on the stored state replaces them (S15).
    as_if: set[tuple[str, str, Optional[str], str]] = set()
    if plan is not None:
        as_if = {_key(item_check(item)) for item in plan.items if item.code not in PLAN_SKIP}
    init_items = [check for check in init.checks
                  if _key(check) not in as_if and check.label != "return to DSQL"
                  and not (check.label == "start" and check.state == "ok" and check.detail == START_WOULD)
                  and check.code not in _ASKED_BY_THE_START
                  and not (kinesis_failed and check.label == "Kinesis stream" and check.state == "fail")]
    # The notes last (X5), as status shows them: the first items are what blocks.
    notices = [check for check in init_items if check.label == "notices"]
    init_items = [check for check in init_items if check.label != "notices"]
    plan_items: list[Check] = []
    if plan is not None:
        skip = PLAN_SKIP - _SHOWN_FROM_PLAN
        for item in plan.items:
            if item.code in skip or _folded(item) or (item.code == "triggers" and not ready):
                continue
            plan_items.append(item_check(item))
        if not plan.blocked and not any(check.detail == START_WOULD for check in plan_items):
            plan_items.append(Check("ok", "start", START_WOULD))
    if not counts and not any(check.label == "baseline" for check in init_items):
        note = ("row counts: init compares them once, after the question" if for_start and not ready
                else "row counts not compared again: they were when init first passed")
        init_items.append(Check("info", "baseline", note, verbose=True))
    checks = ([_prepared_check(folded)] if folded else []) + extra + init_items + plan_items + notices

    fails = [check for check in checks if check.state == "fail"]
    # DSQL out of reach alone: a look, exit 3 (replication does not need DSQL, D28).
    dsql_down = bool(fails) and all(_out_of_reach(check) for check in fails)
    looks = sum(1 for check in checks if check.state == "warn")
    if dsql_down:
        checks = [dataclasses.replace(check, state="warn") if _out_of_reach(check) else check for check in checks]
        fails = []
    started = plan.started if plan is not None else bool(init.data.get("started"))
    note: Optional[str] = None
    commands: tuple[Command, ...] = ()
    could_not: list[str] = []
    if fails:
        outage = all(check.code in unchecked or _out_of_reach(check) for check in fails)
        exit_code = 3 if outage else 1
        if outage:
            could_not = sorted({"DSQL" if _out_of_reach(check) else check.label for check in fails})
            verdict = "check: " + cannot_tell(SUBJECT, (fails[0].detail.splitlines() or [""])[0])
        elif fails == checks[:1] and folded:
            # Not yet, not a failure (STYLE rule 1; re-test Q-44): "yet" with the outcome, so it is
            # painted as a plan. The ✗ and exit 1 stay: dfr start reads needs_init, not the words.
            verdict = "check: replication would not start yet: the target is not prepared"
            # A clone is made once the migration's replication has stopped, so its step needs no "on
            # the cut over day" (re-test Q-43, as dfr alone says it: next_cmd's clone_at); a target
            # of your own keeps the cut over day's timing (batch C's review, C-REV-1).
            cut_over = "" if cfg.target.clone_of else "on the cut over day, "
            if _older_schema(folded):
                # The plan stops at the state store, before it reads whether replication started:
                # init's check phase read it (batch C's review, C-1).
                once = started or init.data.get("started") is True
                when = (f"once nothing replicates from {cfg.target.existing} into DSQL, " if cfg.target.existing
                        else f"{cut_over}once the migration's replication has stopped, " if cut_over else "")
                note = (host_state.OLDER_ACTION if once else f"{when}{host_state.OLDER_ACTION}")
            else:
                when = (f"once nothing replicates from {cfg.target.existing} into DSQL, " if cfg.target.existing
                        else cut_over)
                note = ("prepare the target and restart replication" if started
                        else f"{when}prepare the target and start replication")
            commands = (dfr("start"),)
            if in_context(config_label) and not _older_schema(folded):
                # A rehearsal's: init prepares its target, then its foreground replicator (D-UX-1 of
                # batch D's review: dfr start drives the service; no cut over day before a
                # rehearsal).
                note, commands = "prepare its target (it shows what init changes, then asks)", (
                    file_command(config_label, "init"),)
        else:
            verdict = "check: " + verdict_text(SUBJECT, checks, passed=PASSED, failed=FAILED)
            note, commands = _fix_then(fails, folded=bool(folded), older=_older_schema(folded))
    else:
        exit_code = 3 if dsql_down else 0
        if dsql_down:
            could_not = ["DSQL"]
            verdict = "check: replication would start; DSQL could not be checked (replication does not need it)"
        else:
            verdict = "check: replication would start; init's checks pass"
        if looks:
            verdict += f"; {looks} item{'s need' if looks != 1 else ' needs'} a look"
        if plan is not None:
            note, commands = next_step(plan, now)
        else:
            note, commands = "start replication", (dfr("start"),)

    state, label = _screen_state(cfg, plan, checks, fails, folded, config_label=config_label, started=started,
                                 dsql_down=dsql_down, exit_code=exit_code, kinesis=kinesis, ready=ready)
    if (exit_code == 1 and fails and not (fails == checks[:1] and folded)) or exit_code == 3 or looks:
        # One line per ✗/! row; the first blocker's step is the one next: (conventions §2); the
        # document keeps its note.
        checks = screen_rows(checks)

    changes, digest, section = _init_changes(init)
    sections: list[tuple[str, list[str]]] = []
    preview: Optional[tuple[str, list[str]]] = None
    if changes:
        sections.append((WOULD_CHANGE, would_change_lines(changes, verbose=verbose)))
        preview = _preview(cfg, changes, first=_first_init(plan, init) is not False and not started)
    elif section:
        sections.append((WOULD_CHANGE, section))
    facts = list(init.facts)
    if plan is not None:
        labels = {fact.label for fact in facts}
        facts += [fact for fact in plan_facts(plan, now) if fact.label not in labels]
    facts = margin_facts(facts)
    needs_init = (not ready) if plan is not None else None
    data = {"prepared": ready if plan is not None else None, "needs_init": needs_init,
            "first_init": _first_init(plan, init), "started": started,
            "frozen": plan.frozen if plan is not None else bool(init.data.get("frozen")),
            "dropped": _drop_json(marker), "would_change": changes, "digest": digest,
            "migration_needed": bool(needs_init) and not started,
            "plan": plan_data(plan) if plan is not None else None,
            "not_prepared": [{"code": item.code, "text": item.text} for item in folded],
            "could_not_check": could_not, "counted": counts,
            "init": {key: value for key, value in init.data.items() if key not in ("would_change", "digest")}}
    report = _base(config_label=config_label, checks=checks, verdict=verdict, exit_code=exit_code, data=data,
                   next_note=note, next_commands=commands, facts=facts, sections=sections)
    report.state = state
    if label is not None:
        report.next_label = label
    if changes:
        # The text's only, never in the document; () when only init's records would change.
        setattr(report, _PREVIEW_ATTRIBUTE, preview if preview is not None else ())
    if folded:
        setattr(report, _PREPARED_ATTRIBUTE, prepared_row(folded, cfg.target.noun()))
    if plan is not None and plan.running is not None and not fails and exit_code == 0:
        # Running with a look (G06-check-after-start, -config-changed): next: is the look's step
        # on the screens; the document keeps the plan's (see how it is doing).
        changed = next((check for check in checks if check.code == "config_not_checked"), None)
        look = next((check for check in checks if check.state == "warn" and check.commands), None)
        if changed is not None:
            setattr(report, _NEXT_ATTRIBUTE, (label or "", (dfr("start"),)))
        elif look is not None:
            setattr(report, _NEXT_ATTRIBUTE, (_first_line(look.action or "") or label or "", tuple(look.commands)))
    return report


# The would-change list as dfr start's preview shows it (G06-check-before-init-verbose), kept on the
# report for its text renderings only (``text_reports``); --json keeps init's section as it was.
_PREVIEW_ATTRIBUTE = "_text_preview"
# The not-prepared item as the screens name it (``prepared_row``), for the text renderings only.
_PREPARED_ATTRIBUTE = "_text_prepared"
# next: on the screens when it is not the document's: (label, commands).
_NEXT_ATTRIBUTE = "_text_next"


def _first_line(text: str) -> str:
    return (text.splitlines() or [""])[0]


def _preview(cfg: ReplicatorConfig, changes: Sequence[Any], *, first: bool) -> Optional[tuple[str, list[str]]]:
    """``would prepare the clone app-fallback for replication (one way):`` and the change rows; a
    later change ``would change <the target>:`` (``(one way)`` when it has a one-way change)."""
    from .init_cmd import change_row_lines, change_rows, one_way_changes, target_name

    rows = change_row_lines(change_rows(changes, cfg.target, verbose=True))
    if not rows:
        return None
    if first:
        heading = "would prepare {} for replication (one way):"
    else:
        heading = "would change {} (one way):" if one_way_changes(changes) else "would change {}:"
    return heading.format(target_name(cfg.target, heading)), rows


def _fact(text: str) -> str:
    """An item's first line as line 1's fact: ``(dfr_run cannot read 3 tables)``."""
    return (text.splitlines() or [""])[0].rstrip(".")


def _screen_state(cfg: ReplicatorConfig, plan: Optional[StartupPlan], checks: Sequence[Check],
                  fails: Sequence[Check], folded: Sequence[StartupItem], *, config_label: str, started: bool,
                  dsql_down: bool, exit_code: int, kinesis: Any, ready: bool) -> tuple[Optional[str], Optional[str]]:
    """dfr check's line 1 and next:'s label on the screen (G06-check-before-init, G06-check-after-start,
    G06-check-config-changed); the document's verdict and next.note keep their words."""
    from ..host_state import NOT_STARTED_REASON
    from .output import state_line

    looks = sum(1 for check in checks if check.state == "warn")
    if exit_code == 3:
        from .init_cmd import DSQL_LABELS

        down = [check for check in checks if _out_of_reach(check)
                or (dsql_down and check.state == "warn" and check.label in DSQL_LABELS and check.kind is not None)]
        if down:
            cause = _fact(down[0].detail)
            return state_line("cannot tell", [f"DSQL does not answer ({cause})", "DSQL does not answer"],
                              record=False), None
        if fails:
            label = fails[0].label
            who = f"the {label}" if label in ("Kinesis stream", "CDC stream", "target") else label
            return state_line("cannot tell", [f"{who} does not answer ({_fact(fails[0].detail)})",
                                              f"{who} does not answer"], record=False), None
        return None, None
    if fails and fails == list(checks[:1]) and folded:
        if in_context(config_label) and not _older_schema(folded):
            return "not yet: the rehearsal's target is not prepared", "prepare its target"
        if _older_schema(folded):
            return "not yet: _dfr_meta needs a one-way update", "update it and start replication"
        if started:
            return "not yet: the target is not prepared again", "prepare it and restart replication"
        return (f"not yet: {NOT_STARTED_REASON}",
                first_start_label(cfg, first_deadline(cfg, plan, kinesis), prepared_=False))
    if fails:
        first = next((check for check in fails if check.code != "not_prepared"), fails[0])
        return state_line("dry run", [f"a start now would be refused ({_fact(first.detail)})",
                                      "a start now would be refused"], record=False), None
    if plan is None:
        return None, None
    changed = any(check.code == "config_not_checked" for check in checks)
    others = looks - (1 if changed else 0)
    if plan.running is not None:
        if changed:
            return RUNNING_CHANGED, "restart replication to apply it"
        if looks:
            return f"running: replication is on; {count(looks, 'check needs', 'checks need')} a look", \
                "see how it is doing"
        return "running: replication is on, and every check passes", "see how it is doing"
    if not started:
        return (f"not yet: {NOT_STARTED_REASON}",
                first_start_label(cfg, first_deadline(cfg, plan, kinesis), prepared_=ready))
    if others or changed:
        return f"stopped: replication is off; {count(looks, 'check needs', 'checks need')} a look", \
            "start replication"
    return "stopped: replication is off, and every check passes", "start replication"


def _older_schema(folded: Sequence[StartupItem]) -> bool:
    """``_dfr_meta`` at an older schema among the folded items (a newer one is never folded): the
    step migrates it, one way (rank 14 (1) of the 2026-12-09 CLI benchmark; batch C's review, C-1)."""
    return any(item.code == "state_store" and "is at schema version" in item.text for item in folded)


def _fix_then(fails: Sequence[Check], *, folded: bool, older: bool = False) -> tuple[str, tuple[Command, ...]]:
    """The next step of a generic "would not start" (F4, X18): fix the items, then check again; with
    ``[not_prepared]`` among them, the others, then ``dfr start``, which prepares the target
    (``older``: migrates ``_dfr_meta``, one way)."""
    if folded:
        others = len(fails) - 1
        other = "the other item" if others == 1 else f"the other {count(others, 'item')}"
        then = "migrates _dfr_meta, one way," if older else "prepares the target,"
        return (f"fix {other} above; starting replication then {then} after showing what it changes",
                (dfr("start"),))
    items = "the item" if len(fails) == 1 else f"the {count(len(fails), 'item')}"
    return f"fix {items} above, then check again", (dfr("check"),)


def run_full_check(cfg: ReplicatorConfig, services: Services, *, config_label: str, out: TextIO,
                   as_json: bool = False, color: bool = False, verbose: bool = False, options: Any = None,
                   for_start: bool = False, again: str = "init") -> int:
    """``dfr check`` (S15): init's check phase and the replicator's start judgement, read-only.
    ``options``: init's ``InitOptions`` (the accept flags, S41); ``for_start`` and ``again``:
    start's child (§5.6: no row count, the remedies name ``dfr start``). Prints the report
    (``--json``: the document, with §5.6's data) and returns its exit code. The progress goes to
    stderr when it is a terminal (never with ``--json``): one live line, taken away before the
    screen (STYLE rule 7)."""
    progress = live.progress_stream(sys.stderr, color=color) if not as_json else None
    try:
        report = full_check_report(cfg, services, config_label=config_label, options=options, for_start=for_start,
                                   again=again, verbose=verbose or as_json, progress=progress)
    finally:
        live.done(progress)                 # the live line goes before the screen (CRIT-09)
    return _write(report, out, as_json=as_json, verbose=verbose, color=color)


__all__ = ["CHECK", "COMMAND", "DATA_KEYS", "NOT_PREPARED", "change_dict", "full_check_report", "login_report",
           "no_clone_check", "not_yet_labelled", "not_yet_sections", "not_yet_words", "prepared", "prepared_row",
           "run_check", "run_full_check", "screen_rows", "text_reports", "would_change_lines"]
