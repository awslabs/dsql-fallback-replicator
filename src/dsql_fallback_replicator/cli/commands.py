# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Command handlers and the command catalog.

Each handler takes the parsed arguments and returns an exit code. Every handler checks its
options before it reads a file, the network or the configuration (FE7). Commands that are not
built yet raise a ReplicatorError so they fail loudly instead of doing nothing.
"""

from __future__ import annotations

import argparse
import functools
import os
import re
import sys
from collections.abc import Callable, Mapping, Sequence
from dataclasses import replace
from datetime import datetime, timezone
from typing import Any, Optional, TextIO

from .. import __version__, activity, calltrace, envfile
from ..config import ReplicatorConfig, load_config, render_example_config
from ..errors import ConfigError, ReplicatorError
from ..exit_codes import ExitCode
from ..runnable import Command, check_command, dfr, quote
from . import surface

Handler = Callable[[argparse.Namespace], int]

CONFIG_ENV = "DFR_CONFIG"

# run --dry-run stops after this long or this many records, whichever comes first.
DRY_RUN_SECONDS = 120.0
DRY_RUN_RECORDS = 100_000

# Where the service's configuration is installed: used when no file is given and DFR_CONFIG is unset.
DEFAULT_CONFIG = "/etc/dsql-fallback-replicator/config.yaml"

# The parser's commands (design §2.1–§2.3), in the order of dfr --help and dfr admin --help: the
# read-only ones, the ones that change something, the admin group, then the machine's. Each one's
# help is its registry leaf's (cli/surface.py). The old names (tables, activity, password, restart,
# disable, service) are aliases that surface.rewrite turns into these before argparse.
DAILY_COMMANDS: dict[str, str] = {name: surface.find((name,)).help for name in (
    "status", "check", "logs", "config", "shell", "configure", "init", "start", "stop", "verify", "rollback",
    "teardown", "setup", "run")}

# Commands for the runbook's procedures, under `admin`: the group's help and its actions. An empty
# action map: the group is the command. A noun alone (dfr admin dlq) runs its hidden listing
# (surface.BARE_NOUNS), which is not one of these.
ADMIN_GROUPS: dict[str, tuple[str, dict[str, str]]] = {
    "resync": (surface.find(("admin", "resync")).help, {}),
    "checkpoint": (surface.find(("admin", "checkpoint")).help,
                   {action: surface.find(("admin", "checkpoint", action)).help for action in ("reset", "replay")}),
    "mapping": ("refresh, export.",
                {action: surface.find(("admin", "mapping", action)).help for action in ("refresh", "export")}),
    "dlq": (surface.find(("admin", "dlq")).help,
            {action: surface.find(("admin", "dlq", action)).help for action in ("replay", "purge")}),
    "state": ("unfreeze, reset, drop.",
              {action: surface.find(("admin", "state", action)).help for action in ("unfreeze", "reset", "drop")}),
    "transactions": (surface.find(("admin", "transactions")).help,
                     {"ack": surface.find(("admin", "transactions", "ack")).help}),
}


def only_with(scope: str, given: Sequence[tuple[str, bool]], *, action: str,
              commands: Sequence[Command] = ()) -> None:
    """Refuse options that do nothing here: "<the given ones> apply to <scope>".

    Ignoring them does what the operator did not ask: ``run --duration 120`` without --dry-run
    starts the real replicator (lease, writes, checkpoints) instead of a bounded dry read.
    ``{it}`` in ``action`` becomes "it" or "them", as many as were given."""
    names = [name for name, present in given if present]
    if names:
        one = len(names) == 1
        listed = names[0] if one else f"{', '.join(names[:-1])} and {names[-1]}"
        raise ConfigError(f"{listed} {'applies' if one else 'apply'} to {scope}",
                          action=action.replace("{it}", "it" if one else "them"), commands=commands)


def not_implemented(command: str) -> Handler:
    def handler(args: argparse.Namespace) -> int:
        raise ReplicatorError(
            f"`{command}` is not implemented in version {__version__}",
            why="this build contains the configuration and command-line foundation only",
            action="prepare a configuration file",
            commands=(dfr("configure", "--example"),),
        )

    return handler


# How many of the latest commands dfr logs --activity shows without -n.
ACTIVITY_LAST = 20
# dfr logs's options that are journalctl's (the wrapper passes them on): (dest, as typed); --resync
# and --service are the wrapper's (its units). --since, --until and --grep filter the activity log
# too (other30 of the 2026-12-09 CLI benchmark): the others only the journal.
JOURNAL_OPTIONS = (("errors", "--errors"), ("follow", "-f"), ("since", "--since"), ("until", "--until"),
                   ("pager_end", "-e"), ("no_pager", "--no-pager"), ("grep", "--grep"), ("reverse", "-r"),
                   ("catalog", "-x"), ("priority", "-p"), ("resync", "--resync"), ("service", "--service"))
ACTIVITY_FILTERS = frozenset({"since", "until", "grep"})


def cmd_next(args: argparse.Namespace) -> int:
    """dfr alone: the next step on this host (§4). It reads the configuration itself, so that a
    missing or invalid one is a state it names. ``--set`` overrides it as every other reading
    command's (``load_config_from_args``). A ``--set`` the file loads without is the operator's
    input, said as every reading command says it (the key and ``set by --set``): the state's
    ``dfr config`` refuses ``--set`` and would find the file fine."""
    from .next_cmd import default_probes, run_next

    path = config_path(args)
    overrides = list(getattr(args, "overrides", None) or ())

    def load(named: str, *, with_overrides: bool = True) -> ReplicatorConfig:
        envfile.load(os.environ)
        cfg = load_config(named, environ=os.environ, overrides=overrides if with_overrides else [])
        activity.configure(cfg.observability.activity_log, cfg.observability.activity_log_verbose)
        return cfg

    if overrides and os.path.isfile(path):
        try:
            load(path)
        except ConfigError:
            try:
                load(path, with_overrides=False)
            except ReplicatorError:
                pass                      # the file's own problem: dfr names that state
            else:
                raise
    from .output import color_enabled

    return run_next(config_path=path, service=os.path.abspath(path) == DEFAULT_CONFIG, out=sys.stdout,
                    as_json=bool(getattr(args, "as_json", False)), verbose=bool(getattr(args, "verbose", False)),
                    probes=replace(default_probes(), load=load),
                    color=color_enabled(sys.stdout, no_color=bool(getattr(args, "no_color", False))))


def cmd_logs(args: argparse.Namespace) -> int:
    """dfr logs --activity: the activity log's latest entries (without a configuration, the default
    log). Without --activity the wrapper reads the journal as root and gives it to ``--render``
    (``logs.render_journal``: a line a record, for a person; the 2026-12-07 output review, finding
    S15); run by hand, it says where the journal is read.

    The header counts commands and keeps to 76 columns (the log's path on a line of its own when
    it does not fit), and each entry's time reads ``2026-11-30 09:04:00 UTC``; the file keeps its
    form for ``activity.parse_line`` (the same review, finding S20). Each command is one line
    within 76 columns too (``_activity_row``); ``--output`` shows it whole (re-test batch 1, P-14)."""
    if getattr(args, "render", False):
        from ..logs import render_journal

        return render_journal(iter(sys.stdin.readline, ""), sys.stdout)
    journal = [(flag, bool(getattr(args, dest, None))) for dest, flag in JOURNAL_OPTIONS
               if dest not in ACTIVITY_FILTERS]
    if not args.activity:
        sys.stderr.write("dfr logs: the service's journal is read by the dfr wrapper, as root\n"
                         "  on the replicator host: dfr logs (who ran what: dfr logs --activity)\n")
        return ExitCode.CONFIG_ERROR
    output = args.output
    only_with("dfr logs without --activity (the service's journal)",
              [*journal, ("--output FMT", isinstance(output, str) and output != "")],
              action="leave {it} out: --activity lists the commands run on this host (-n N, --output)")
    try:
        load_config_from_args(args)
    except ConfigError:
        activity.configure(activity.DEFAULT_PATH, False)
    if not activity.current.path:
        sys.stdout.write("the activity log is off (observability.activity_log: null)\n")
        return ExitCode.OK
    since, until, grep, said = _activity_filters(args)
    found = activity.entries(activity.read())
    if not found:
        sys.stdout.write(f"no activity recorded yet in {activity.current.path}\n")
        return ExitCode.OK
    from .output import cells, count, prose_lines

    found = activity.filtered(found, since=since, until=until, grep=grep, output=output is not None)
    if not found:
        sys.stdout.write("\n".join(prose_lines(f"no command {said} in {activity.current.path}", indent=0, hang=2,
                                                width=76)) + "\n")
        return ExitCode.OK
    shown = found[-(args.lines or ACTIVITY_LAST):]
    head = (f"Activity on this host: the last {len(shown):,} of {count(len(found), 'command')}"
            + (f" {said}" if said else "") + f" ({activity.current.path})")
    lines = prose_lines(head, indent=0, hang=2, width=76)
    parsed = [activity.parse_line(entry[0]) for entry in shown]
    user_width = max((cells(e.user) for e in parsed if e is not None), default=0)
    cut = False
    for entry, read in zip(shown, parsed):
        if output is not None:
            lines += [_ACTIVITY_STAMP.sub(r"\1 \2 UTC", entry[0], count=1), *entry[1:]]
            continue
        row, short = _activity_row(entry[0], read, user_width)
        lines.append(row)
        cut = cut or short
    # The way to more, last and in its form (R9), not a sentence with a command inside it.
    if output is None and (cut or any(len(e) > 1 for e in shown)):
        lines.append(_activity_more(args, "(whole lines, and any screen output kept)" if cut
                                    else "(the screen output kept for some)"))
    sys.stdout.write("\n".join(lines) + "\n")
    return ExitCode.OK


def _activity_more(args: argparse.Namespace, said: str) -> str:
    """The More line of ``logs --activity``: the same view with ``--output``, its ``-n``,
    ``--since``, ``--until`` and ``--grep`` as typed, so that it shows the rows it says more of (the
    review of re-test batch 1, UX-2); ``said`` after it only within 76 columns. A value that starts
    with a dash is joined to its option (``--since=-1h``)."""
    from ..runnable import shown
    from .output import cells

    words = ["logs", "--activity", *(["-n", str(args.lines)] if args.lines else [])]
    for option, value in (("--since", args.since), ("--until", args.until), ("--grep", args.grep)):
        if value is not None:
            words += [f"{option}={value}"] if value.startswith("-") else [option, value]
    line = f"More: {shown(dfr(*words, '--output').text)}"
    return f"{line} {said}" if cells(f"{line} {said}") <= 76 else line


def _utc_now() -> datetime:
    """The moment a relative --since is resolved against, once (tests pin it)."""
    return datetime.now(timezone.utc)


def _activity_filters(args: argparse.Namespace) -> tuple[Optional[datetime], Optional[datetime],
                                                        Optional[re.Pattern[str]], str]:
    """``logs --activity``'s --since, --until and --grep (other30): the moments, resolved once
    against now (``timeinput.filter_moment``: dfr's form, ISO, -1h, 30m ago, today, yesterday, a
    date and a clock in UTC), the pattern (case-insensitive when it has no capital, as journalctl's
    --grep), and the words the header says them in (``since 04:00 UTC``). A time or a pattern it
    cannot read: exit 2."""
    from .. import timeinput
    from .output import when

    now = _utc_now()
    since = timeinput.filter_moment(args.since, "--since", now) if args.since is not None else None
    until = timeinput.filter_moment(args.until, "--until", now) if args.until is not None else None
    grep: Optional[re.Pattern[str]] = None
    if args.grep is not None:
        try:
            grep = re.compile(args.grep, 0 if any(c.isupper() for c in args.grep) else re.IGNORECASE)
        except re.error as exc:
            raise ConfigError(f"--grep {quote(args.grep)} is not a regular expression", why=str(exc),
                              action="give a regular expression, such as teardown or 'exit [12]'") from None
    said = " ".join([*([f"since {when(since, now, ago=False)}"] if since else []),
                     *([f"until {when(until, now, ago=False)}"] if until else []),
                     *([f"matching {quote(args.grep)}"] if grep else [])])
    return since, until, grep, said


# An activity line's time as the file has it (``2026-11-30T09:04:00Z``, activity.line), shown as
# ``2026-11-30 09:04:00 UTC`` (S20).
_ACTIVITY_STAMP = re.compile(r"^(\d{4}-\d\d-\d\d)T(\d\d:\d\d:\d\d)Z(?=  )")
_SEP = " · "
# The user column at most: one long name (32 characters is a valid Linux user) does not push the
# command out of every row (the review of re-test batch 1, S3).
_USER_CELLS = 12
_ARROW = "  → "


def _activity_row(row: str, entry: Optional[activity.Entry], user_width: int) -> tuple[str, bool]:
    """One command's line on the screen, within 76 cells (re-test batch 1, P-14): the time in UTC,
    the user padded to the widest shown (at most 12 cells), the command (``dfr`` for an old record
    of ``dfr`` alone, P-15), then ``→ exit N · T`` always. Too long, the command keeps at least its
    first word and the rest of the result its first (``declined…``, ``refused:…``, ``stopped…``:
    an exit 0 that changed nothing does not read as a success), and the command has the room
    before the rest of the result. A line in another form (``entry`` None), or one with a second
    arrow (a command's own text, which ``parse_line`` would split at), is cut at 76 as it is.
    Whether it was cut."""
    from .live_line import fitted
    from .output import cells, padded

    if entry is None or row.count(_ARROW) > 1:
        shown = _ACTIVITY_STAMP.sub(r"\1 \2 UTC", row, count=1)
        return fitted(shown, 76), cells(shown) > 76
    width = min(user_width, _USER_CELLS)
    head = f"{entry.at:%Y-%m-%d %H:%M:%S} UTC  {padded(fitted(entry.user, width), width)}  "
    command = entry.command or "dfr"
    parts = entry.result.split(_SEP)
    keep, more = f"{_ARROW}{_SEP.join(parts[:2])}", _SEP.join(parts[2:])      # "→ exit 0 · 0.3s", "→ started"
    room = 76 - cells(head) - cells(keep)            # for the command and the rest of the result
    if cells(command) + (cells(_SEP + more) if more else 0) <= room:
        return head + command + keep + (_SEP + more if more else ""), False
    first = command.split(" ", 1)[0]
    brief = _SEP + fitted(more, cells(more.split(" ", 1)[0] + "…")) if more else ""
    command = fitted(command, max(room - cells(brief), min(cells(command), cells(first + "…"))))
    left = room - cells(command) - cells(_SEP)
    tail = _SEP + fitted(more, left) if more and left >= cells("…") else ""
    return fitted(head + command + keep + tail, 76), True


def _gate(args: argparse.Namespace) -> Any:
    """The question of a command that changes something: --yes goes, a terminal asks, otherwise the
    preview (S3)."""
    from .output import color_enabled
    from .prompt import gate_for

    return gate_for(yes=bool(getattr(args, "yes", False)),
                    color=color_enabled(sys.stdout, no_color=bool(getattr(args, "no_color", False))))


def _require_clone(cfg: ReplicatorConfig, args: argparse.Namespace, *, what: Optional[str] = None) -> None:
    """S15: before the clone (``target.clone_of`` set, no ``<stem>.d/50-clone.yaml``) a command that
    needs the target is refused here, before any credential is read, with the clone's script
    (``host_state.no_clone``, exit 2), or before the AWS preparation with ``dfr`` alone
    (``host_state.refusal``). The 2026-12-07 hands-on test got the original's secret
    refused instead. Never rollback's or run's: an emergency is not stopped by a file test (they
    explain a failed open with it, ``host_state.explained``)."""
    from .. import services
    from ..host_state import NO_TARGET, no_clone, refusal

    path, what = resolve_config_path(args), what or NO_TARGET
    if no_clone(cfg, path, what=what) is None:
        return
    # Before the AWS preparation, dfr alone and not the clone's script (R5-C, NS1): one AWS read
    # capped at 5 s, made only once the drop-in is found missing; no credential is read.
    missing = refusal(cfg, path, aws=services.default_services(cfg).aws, what=what)
    if missing is not None:
        raise missing


def cmd_shell(args: argparse.Namespace) -> int:
    cfg = load_config_from_args(args)
    from .shell_cmd import run_shell

    # Before the clone the target's shell is refused (S15): run_shell tests the files as this load read them.
    return run_shell(cfg, args.which, list(args.rest), write=args.write, gate=_gate(args))


def cmd_configure(args: argparse.Namespace) -> int:
    if getattr(args, "rehearsal", None) is not None:
        from .configure_cmd import run_rehearsal

        # A rehearsal's file from the service's configuration (batch D, other3: D13).
        return run_rehearsal(args.rehearsal, sys.stdout, config=config_path(args), gate=_gate(args))
    if not args.example:
        from ..host import ec2_instance_id, instance_place
        from .configure_cmd import ConfigTarget, run_configure

        # S16: it writes the file the command names (the wrapper's: the service's, as root), or,
        # with that file installed, its <stem>.d/90-local.yaml; "installed" is judged from it.
        return run_configure(sys.stdout, err=sys.stderr, place=instance_place(), instance_id=ec2_instance_id(),
                             target=ConfigTarget.of(config_path(args)), gate=_gate(args),
                             err_color=_color(args, sys.stderr), target_host=getattr(args, "target_host", None))
    sys.stdout.write(render_example_config())
    return ExitCode.OK


def cmd_setup(args: argparse.Namespace) -> int:
    step = getattr(args, "step", None)
    if step is not None and args.form != "admin-policy":
        raise ConfigError(f"--step is admin-policy's: dfr setup {args.form} has no steps",
                          action="for one step's admin policy", commands=(dfr("setup", "admin-policy", "--step", step),))
    cfg = load_config_from_args(args)
    if args.form == "ddl":
        from ..meta.schema import ddl_script
        from ..target.dialect import dialect_for

        return _emit(args, cfg, args.form, None, ddl_script(dialect_for(cfg.target.engine)))
    from ..host import ec2_instance_id, ec2_security_group_ids, instance_role
    from .setup_cmd import render, render_cli, render_clone

    if args.form == "admin-policy":
        # The admin shell's IAM policy (other8, D26): printed for an IAM team, never applied. On
        # the replicator host it names its instance and role (instance metadata only, no AWS
        # call); elsewhere placeholders, which the note on stderr names. Not a preparation's
        # activity line: the host's record counts prepare, clone and stream only (SETUP_AGAIN_FORMS).
        from . import admin_policy

        return admin_policy.run(cfg, instance_id=ec2_instance_id(), host_role=instance_role(), step=step)
    path = resolve_config_path(args)
    # dfr setup tools (a form since batch C, benchmark rank 7 (a)) and the hidden --tools-only the
    # older blocks send: the preparation's script, for the admin shell's tools only.
    tools_only = args.form == "tools" or bool(getattr(args, "tools_only", False))
    form = "prepare" if args.form == "tools" else args.form
    # Each form's script is rendered first, wherever it goes: its refusals stand on the host's
    # terminal too (a teardown without its record, another configuration's).
    instance = None
    if form == "prepare":
        # On the replicator host the script names its instance role and id: dfr-fetch gets the
        # next scripts from it.
        instance = ec2_instance_id()
        script = render_cli(cfg, path, role=instance_role(), instance_id=instance)
    elif form == "clone":
        # On the host the script names its instance role and id: it updates the configuration
        # there, the file it was printed from (a rehearsal's is not the service's). A database
        # that exists now has no clone (NC-20): refused before anything is read.
        from .setup_cmd import clone_refusal

        clone_refusal(cfg, path)
        instance = ec2_instance_id()
        script = render_clone(cfg, path, role=instance_role(), instance_id=instance,
                              host_groups=ec2_security_group_ids())
    elif form == "access":
        # A database that exists now (target.existing, batch F): its refusals before any render
        # (NC-20), then the script, which names the host's role, id and groups as the clone's does,
        # and keeps, replaces or finds gone the rule of the host's trusted record.
        from .. import host_state
        from ..config.layers import last_loaded
        from ..sentinel import state_dir
        from .setup_access import access_refusal, render_access, teardown_refusal

        # The record of the load that gave cfg, before the service's file is read (last_loaded).
        loaded = last_loaded()
        record = host_state.access_record(loaded, path) if loaded is not None and loaded.config is cfg else None
        access_refusal(cfg, path, service_stream=_service_stream(path))
        teardown_refusal(host_state.current_teardown(state_dir(), config_path=path, by_activity=True), path)
        instance = ec2_instance_id()
        script = render_access(cfg, path, role=instance_role(), instance_id=instance,
                               host_groups=ec2_security_group_ids(), record=record)
    elif form == "stream":
        from .setup_forms import render_stream

        instance = ec2_instance_id()
        script = render_stream(cfg, path, role=instance_role(), instance_id=instance)
    elif form == "teardown":
        # The AWS part, from what the host part recorded once _dfr_meta was gone (D38).
        from ..host_state import current_teardown
        from ..sentinel import state_dir
        from .setup_forms import render_teardown

        # A record older than the configuration's 50-clone.yaml, or than a later setup, is an earlier
        # fallback's: never printed (the service user can rename root's record back into place).
        script = render_teardown(cfg, path, record=current_teardown(state_dir(), config_path=path, by_activity=False))
    else:
        script = render(cfg, form, path)
    # An admin-shell form typed in a terminal on the host (benchmark rank 7 (b): stream and teardown
    # too since batch C): the screen with the block that gets it, not some hundreds of lines of bash.
    # Off EC2 (no instance id) the block could not fetch from here, and this machine may be the
    # admin workstation itself: the script, as before. With --packed too: base64 on the host's
    # terminal would say nothing to the person there.
    if form in _ADMIN_SHELL_SCRIPTS and _terminal(sys.stdout) \
            and (instance if form != "teardown" else ec2_instance_id()) is not None:
        # Not a preparation: setup_lines skips this line, which dfr alone, the admin shell's
        # tools and a teardown record's supersession would otherwise read as one (CRIT-04). Nor
        # tools written (D11): a block was shown, not the tools.
        activity.note(activity.SHOWN_BLOCK)
        color = _color(args, sys.stdout)
        screen = (_tools_screen(cfg, path, color=color) if form == "prepare" and tools_only
                  else _instead_of_the_script(cfg, form, path, script, color=color))
        sys.stdout.write("\n".join(screen) + "\n")
        return ExitCode.OK
    return _emit(args, cfg, form, path, script, tools_only=tools_only)


def _service_stream(path: str) -> Optional[str]:
    """The Kinesis stream the service's own configuration reads, for another file's access script
    (a rehearsal's on the same stream would replace the service's target policy, NC-20); None for
    the service's file, or on a host without one. One that cannot be read refuses: whether the
    policy is the service's too would not be known."""
    from ..config.layers import ConfigMissing
    from ..runnable import HOST_CONFIG

    if os.path.abspath(path) == HOST_CONFIG:
        return None
    try:
        return str(load_config(HOST_CONFIG).source.kinesis_stream_arn)
    except ConfigMissing:
        return None
    except ReplicatorError as exc:
        raise ConfigError(f"cannot tell whether {HOST_CONFIG} reads this Kinesis stream too",
                          why=exc.what, action="once the service's configuration reads, print this script again") \
            from None


def _emit(args: argparse.Namespace, cfg: Any, form: str, path: Optional[str], script: str, *,
          tools_only: bool = False) -> int:
    """The one way every form's text goes out (benchmark rank 15): packed with ``--packed``
    (``setup_cmd.packed``: the admin shell's blocks and dfr-fetch since tools 5), else as it is.
    A plain fetch form (``runnable.FETCH_FORMS``) past ``setup_cmd.SSM_SAFE`` that would reach an
    older client through Session Manager (``_through_session_manager``) is refused on stderr
    instead (``_too_long_unpacked``, exit 2, nothing on stdout): cut there, it would come
    incomplete without a word of why.

    The preparation (``--tools-only`` and ``setup tools`` too, ``tools_only``: their form is
    prepare) notes the tools it brings once its text is written: the note means "printed" (the
    host cannot see the admin shell unpack it), and a write that fails ends the command non-zero,
    which ``next_cmd._newest_tools`` skips. The tools' text a person reads on the host (a terminal
    on stdin, no ``--packed``: ``| less``, ``> FILE``) notes ``activity.READ_ON_THE_HOST`` instead,
    which ``activity.setup_lines`` skips (batch C's review, C-UX-8). The hint for the admin shell
    is each admin-shell form's (``_ADMIN_SHELL_SCRIPTS``), typed into a file (``dfr setup >
    dfr-prepare.sh``), never with ``--packed``."""
    from ..runnable import FETCH_FORMS
    from .setup_cmd import SSM_SAFE, packed

    asked_packed = bool(getattr(args, "packed", False))
    if asked_packed:
        text = packed(script)
    elif form in FETCH_FORMS and len(script.encode()) > SSM_SAFE and _through_session_manager():
        return _too_long_unpacked(args, cfg, form, path, len(script.encode()), tools_only=tools_only)
    else:
        text = script
    sys.stdout.write(text)
    if form == "prepare" and tools_only and not asked_packed and _terminal(sys.stdin):
        # setup tools typed by a person on the host into a pipe or a file (| less, > FILE): read
        # there, not fetched by an admin shell, whose tools dfr alone must not read as written
        # (batch C's review, C-UX-8; D11 says the same of the terminal's screen).
        activity.note(activity.READ_ON_THE_HOST)
    elif form == "prepare":
        # The preparation form (bare, or dfr setup aws, its old name) gets the admin shell's tools:
        # dfr alone tells an old dfr-run from this line (S35). With --tools-only or setup tools (the
        # tools-only block's) the same script, and the line is the tools' alone (activity.TOOLS_FORM):
        # no preparation, so a teardown's record stands (F1).
        activity.note(f"tools {surface.TOOLS_VERSION}")
    elif form == "clone" and path and os.path.abspath(path) != DEFAULT_CONFIG:
        # Whose clone's script this is (other20, D42): dfr alone notes a clone in progress from its
        # own configuration's line only (a rehearsal's never reads as the service's).
        activity.note(f"{activity.FOR_FILE}{os.path.abspath(path)}")
    if form in _ADMIN_SHELL_SCRIPTS and not asked_packed and _terminal(sys.stdin) and _into_a_file(sys.stdout):
        _admin_shell_hint(cfg, form, path, color=_color(args, sys.stderr), tools=tools_only)
    return ExitCode.OK


def _through_session_manager() -> bool:
    """Run Command's case (P4 of the packed transport's review): no terminal on stdin, on EC2, and
    Session Manager's agent among this process's ancestors, or /proc cannot tell
    (``host.via_session_manager``). A person on the host (a terminal), ``ssh host 'dfr setup
    clone'`` (no agent) and a machine off EC2 get the plain script at any length. The cheapest
    test first: IMDS and /proc are read only for a plain request over SSM_SAFE."""
    from ..host import ec2_instance_id, via_session_manager

    return not _terminal(sys.stdin) and ec2_instance_id() is not None and via_session_manager() is not False


# The why of a plain script too long for Session Manager: for a person, who sees only the tools'
# "# dfr-tools N" line, never "tools 5" or --packed; the host cannot tell a block from dfr-fetch.
TOO_LONG_WHY = ("what asked for it (the tools in ~/dfr-setup, or a block) is older than this host: do not run a "
                "copy it fetched before")
# The then: note of each form after the tools-only block: the step's own, then not the old copy.
_TOO_LONG_THEN = {
    "clone": "create the clone with the new tools, not from a copy fetched before (getting started, Create the "
             "clone)",
    "access": "grant the access with the new tools, not from a copy fetched before (getting started, Grant access "
              "to an existing database)",
    "stream": "create a new CDC stream with the new tools, not from a copy fetched before (runbook, CDC stream "
              "FAILED)",
    "teardown": "take the AWS part down with the new tools, not from a copy fetched before (getting started, "
                "Taking the fallback down)",
}


def _too_long_unpacked(args: argparse.Namespace, cfg: Any, form: str, path: Optional[str], size: int, *,
                       tools_only: bool = False) -> int:
    """A plain fetch form over ``setup_cmd.SSM_SAFE`` that would cross Session Manager: refused on
    stderr, stdout empty, exit 2 (``_fits``'s CONFIG_ERROR: a request to change). Older tools and
    older blocks print it, then their own "came incomplete" or ``NOTHING_CAME``: nothing is saved
    and nothing runs. Laid out as ``dfr`` alone's tools-older screen: the error and a why for a
    person (``TOO_LONG_WHY``), then the block that writes this host's tools:

    - clone, stream and teardown: the tools-only block under ``next_cmd.TOOLS_NOTE``, then the
      form's ``./dfr-run`` under ``then:`` (the step's note, "not from a copy fetched before");
    - prepare: the bootstrap block under ``host_state.AWS_BLOCK_NOTE`` (it writes the tools);
    - the tools-only request (``--tools-only``, ``setup tools``): the tools-only block alone.

    ``More:`` with the form's own command from a terminal on the host only when /proc cannot tell
    that Session Manager's agent asked: that is the way out for a caller that is not Session
    Manager. Plain under Session Manager (its stderr is no terminal), with copy markers. About 1.8
    KB, far under StandardErrorContent's 8,000 characters."""
    from ..host import ec2_instance_id, via_session_manager
    from ..host_state import AWS_BLOCK_NOTE
    from ..runnable import (HOST_CONFIG, TOOLS_WORDS, admin_shell_setup, admin_shell_tools, run_commands,
                            script_names)
    from .next_cmd import TOOLS_NOTE
    from .output import format_error, next_lines, prose_lines, quiet
    from .setup_cmd import SSM_SAFE

    color = _color(args, sys.stderr)
    name = {"prepare": "preparation"}.get(form, form)
    err = ReplicatorError(f"the {name} script is {size:,} bytes, too long to come unpacked through Session Manager "
                          f"({SSM_SAFE:,} at most)", why=TOO_LONG_WHY, exit_code=ExitCode.CONFIG_ERROR)
    lines = format_error(err, color=color, here="admin shell").rstrip("\n").split("\n")
    region = cfg.source.kinesis_stream_arn.split(":")[3]
    instance = ec2_instance_id()
    config = os.path.abspath(path) if path else None
    if form == "prepare" and not tools_only:
        step = next_lines(AWS_BLOCK_NOTE, (), here="admin shell", block=admin_shell_setup(instance, region, form, config),
                          color=color)
    elif form == "prepare":
        step = next_lines(TOOLS_NOTE, (), here="admin shell", block=admin_shell_tools(instance, region, config),
                          color=color)
    else:
        step = next_lines(TOOLS_NOTE, (), here="admin shell", block=admin_shell_tools(instance, region, config),
                          then_note=_TOO_LONG_THEN[form], then=run_commands(form, config), color=color)
    lines += ["", *step]
    if via_session_manager() is None:
        script = script_names(form, config)[0]
        # The visible form for the tools (batch C's review, C-UX-10): --tools-only is hidden.
        words = (TOOLS_WORDS if tools_only else "setup") if form == "prepare" else f"setup {form}"
        # A rehearsal's is the program with its file (the wrapper takes the service's only): said,
        # since that command is longer than a line.
        more = (f"More: on the host, from a terminal: dfr {words} > {script}" if not config or config == HOST_CONFIG
                else f"More: on the host, from a terminal: {words} of {config}, into {script}")
        lines += [quiet(line, color=color) for line in prose_lines(more, indent=0, hang=6, width=76)]
    sys.stderr.write("\n".join(lines) + "\n")
    return ExitCode.CONFIG_ERROR


def _color(args: argparse.Namespace, stream: Any) -> bool:
    """Color for what goes to ``stream``: a terminal, no NO_COLOR, no --no-color (21-5)."""
    from .output import color_enabled

    return color_enabled(stream, no_color=bool(getattr(args, "no_color", False)))


def _into_a_file(stream: Any) -> bool:
    """Whether output goes into a regular file (``dfr setup > dfr-prepare.sh``), not a terminal,
    a pipe or /dev/null (``dfr setup > /dev/null`` only checks the configuration)."""
    import stat

    try:
        return stat.S_ISREG(os.fstat(stream.fileno()).st_mode)
    except (OSError, ValueError, AttributeError):
        return False


def _terminal(stream: Any) -> bool:
    """Whether ``stream`` is a terminal: a closed fd 0 (``sys.stdin`` None), a buffer without a
    terminal or a closed one is not."""
    try:
        return bool(stream.isatty())
    except (AttributeError, ValueError):        # a buffer without a terminal, or closed
        return False


# The forms the admin shell gets through Session Manager (dfr-fetch runs them on the host), with
# what the screen a terminal gets instead calls the script and the guide's section on running it,
# as cited (stream and teardown since batch C, benchmark rank 7 (b): they printed the script).
_ADMIN_SHELL_SCRIPTS = {
    "prepare": ("dfr setup", "the AWS preparation script", "getting started, Create the AWS resources"),
    "clone": ("dfr setup clone", "the cut over day's clone script", "getting started, Create the clone"),
    # A database that exists now (target.existing, batch F): any day before the cut over.
    "access": ("dfr setup access", "the access script of the existing database",
               "getting started, Grant access to an existing database"),
    "stream": ("dfr setup stream", "the CDC stream script", "runbook, CDC stream FAILED"),
    "teardown": ("dfr setup teardown", "the AWS part of the teardown", "getting started, Taking the fallback down"),
}


def _block_gets(form: str) -> str:
    """How a form's block gets its script, said after "the block": the preparation's fetches it;
    another form's writes the tools first, then its ./dfr-run FORM fetches it
    (``runnable.admin_shell_setup``)."""
    return ("gets it from this host" if form == "prepare"
            else "writes the tools into ~/dfr-setup, then gets the script from this host")


def _instead_of_the_script(cfg: Any, form: str, config: str, script: str, *, color: bool = False) -> list[str]:
    """``dfr setup FORM`` (an admin-shell form: prepare, clone, stream, teardown) typed in a
    terminal on the host: what the script is for and where it runs, the block that gets it from
    this host, and how to read the script itself, instead of some hundreds of lines of bash
    scrolling past (the 2026-12-07 output review, finding CRIT-04; stream and teardown since batch
    C, benchmark rank 7 (b)). The preparation's is the bootstrap block; the others' the tools-only
    block whose last ``if`` runs ``./dfr-run FORM``: a new admin shell has no tools to run it with
    (``runnable.admin_shell_setup``). A pipe, a file, Session Manager (no terminal) and a machine
    off EC2 get the script as before. One blank line before ``next:``, the block between copy
    markers (bold with ``color``; R-A and R-D of the 2026-12-08 output batch)."""
    from .output import apart, count, prose_lines, quiet

    from ..runnable import in_context, shown

    command, what, citation = _ADMIN_SHELL_SCRIPTS[form]
    # Under a rehearsal's context its own command (dfr --config NAME setup FORM: batch D, D12).
    service = os.path.abspath(config) == DEFAULT_CONFIG or in_context(config)
    command = shown(command)
    said = command if service else command.removeprefix("dfr ")
    lines = prose_lines(f"{said} prints {what} ({count(script.count(chr(10)), 'line')}) "
                        "for the admin shell: it needs admin AWS credentials, which this host does not have",
                        indent=0, hang=0, width=76)
    # No "paste this block": the copy markers say it (V2-10 c of the 2026-12-09 visual style v2).
    lines += _admin_shell_lines(cfg, form, config, f"run it on your PC or in CloudShell: the block "
                                f"{_block_gets(form)} ({citation})", color=color)
    lines.append(quiet(f"More: {command} | less (the script itself)" if service
                       else "More: the same command with | less after it (the script itself)", color=color))
    return apart(lines)


def _tools_screen(cfg: Any, config: str, *, color: bool = False) -> list[str]:
    """``dfr setup tools`` (or ``--tools-only``) typed in a terminal on the host (benchmark rank 7
    (a), batch C): what the block is for, then the tools-only block that writes this host's tools
    into ~/dfr-setup (``runnable.admin_shell_tools``), for a new admin shell: another PC or person,
    or CloudShell in another Region, whose ``$HOME`` is not the one the tools were written in. It
    notes ``SHOWN_BLOCK``, never ``tools N`` (D11): a block was printed, not the tools, so dfr alone
    does not read them as written. A rehearsal's starts ``setup tools prints``, as
    ``_instead_of_the_script`` says its forms."""
    from ..runnable import in_context, shown
    from .output import apart, prose_lines

    service = os.path.abspath(config) == DEFAULT_CONFIG or in_context(config)
    said = shown("dfr setup tools") if service else "setup tools"
    lines = prose_lines(f"{said} prints the block that writes the admin shell's tools (dfr-fetch and dfr-run) into "
                        "~/dfr-setup: for a new admin shell, another PC or person, or CloudShell in another Region",
                        indent=0, hang=0, width=76)
    lines += _admin_shell_lines(cfg, "prepare", config, "write the tools on your PC or in CloudShell: the block gets "
                                "them from this host (getting started, Where each command runs)", color=color, tools=True)
    return apart(lines)


def _admin_shell_hint(cfg: Any, form: str = "prepare", config: Optional[str] = None, *, color: bool = False,
                      tools: bool = False) -> None:
    """A person printed the script into a file on the host: the admin shell can get it without
    copying the file (it runs setup here through Session Manager), on standard error. Tagged and
    worded as the bootstrap block's other notes (host_state.AWS_BLOCK_NOTE), in one sentence (the
    2026-12-07 output review, finding CRIT-10), in 2 lines with no "paste this block", which the copy
    markers say (V2-10 c): the script itself shows what it does before it asks. Another form than
    the preparation's: the block writes the tools first (batch C, ``_instead_of_the_script``), said
    short to stay in 2 lines; ``tools`` (``dfr setup tools > FILE``): the tools-only block, as
    ``_tools_screen`` gives it."""
    gets = "gets it from this host" if form == "prepare" else "writes the tools, then gets it"
    note = ("write the tools there, on your PC or in CloudShell: the block gets them from this host (no file to copy)"
            if tools else "run it there, with admin AWS credentials, on your PC or in CloudShell: the block "
            f"{gets} (no file to copy)")
    sys.stderr.write("\n".join(_admin_shell_lines(cfg, form, config, note, color=color, tools=tools)) + "\n")


def _admin_shell_lines(cfg: Any, form: str, config: Optional[str], note: str, *, color: bool = False,
                       tools: bool = False) -> list[str]:
    """``next: [admin shell] <note>:`` and the block: the bootstrap block (``tools``: the tools-only
    block). ``config``: the file the script is printed from; another than the service's (a
    rehearsal's) is named in the commands.

    The block is pasted as it is: its lines are at most 76 columns at column 0 (H15), so they go at
    the commands' indent of 4 only while that keeps them within 76. It is a block to copy
    (``output.copy_block``: between copy markers, at column 0 for a block at column 0; bold, and
    the label and its tag painted, with ``color``)."""
    from ..host import ec2_instance_id
    from ..runnable import PLAIN_WORD, admin_shell_setup, admin_shell_tools
    from .output import cited, copy_block, labelled, prose_lines

    region = cfg.source.kinesis_stream_arn.split(":")[3]
    instance = ec2_instance_id()
    config = os.path.abspath(config) if config else None
    if instance is None and config is not None and not PLAIN_WORD.fullmatch(config):
        config = None   # off the host the script is the service's (setup_cmd._host_config_path): so is the block
    # The block's last if runs ./dfr-run <name> --local (the preparation) or ./dfr-run <name> (after
    # the tools: a fresh copy), which shows the script and asks (S24), only for a script that came
    # whole; it stops at its first failure (2026-12-07 hands-on test).
    lines = admin_shell_tools(instance, region, config) if tools else admin_shell_setup(instance, region, form, config)
    indent = " " * 4 if max(len(line) for line in lines) <= 72 else ""
    head = prose_lines(f"next: [admin shell] {note}:", indent=0, hang=0, width=76)
    return [*(cited(line, color=color) for line in (labelled(head[0], color=color), *head[1:])),
            *copy_block([f"{indent}{line}" for line in lines], color=color)]


# The first init's question (D35): a word, not y, so that a y from habit does not confirm it.
MIGRATION_ASK_WORD = "yes"


def migration_preview(target: str, *, existing: Optional[str] = None) -> Any:
    """What the first init's question is about: a report without a title or next:, the question after it.
    ``existing`` (target.existing): the database that exists now, named (NC-35)."""
    from .report import Report

    if existing:
        lines = [f"  - the migration into DSQL is finished, and nothing replicates from {existing} into DSQL",
                 "  - nothing but the replicator writes to the replicated tables on it",
                 "  (The DSQL CDC stream this replicator reads stays as it is.)"]
        return Report(command="init", config="", checks=[], sections=[("", lines)], verbose_option=False,
                      verdict=f"Has the migration into DSQL finished? (the target is {existing}, a database that "
                              "exists now)")
    lines = ["  - the application no longer writes to the original Aurora cluster",
             "  - the migration's replication into DSQL (a DMS task or an MSK Connect",
             "    connector) applied its last change and is stopped",
             "  (The DSQL CDC stream this replicator reads stays as it is.)"]
    return Report(command="init", config="", checks=[], sections=[("", lines)], verbose_option=False,
                  verdict=f"Has the migration from Aurora to DSQL finished? (the fallback target is {target})")


def ask_migration_complete(target: str, *, stdin: Optional[TextIO] = None, out: Optional[TextIO] = None,
                           existing: Optional[str] = None) -> bool:
    """The first init's question, when a person runs it in a terminal (instead of the option),
    through prompt.preview_then_ask: only ``yes`` typed confirms it (D35). It names the target, so
    that a rehearsal's init is not confirmed for production's: ``TargetConfig.place`` with its
    Region (the clone, its original, the Region; a rehearsal's clone has its own name; re-test
    P-6). ``existing`` (target.existing): the database's identifier is the word (NC-35)."""
    from . import prompt

    stdin = sys.stdin if stdin is None else stdin
    out = sys.stdout if out is None else out
    if existing:
        ask = prompt.Ask(existing, f"Type {existing} to confirm that the migration has finished and that init may "
                         "change it, or press Enter to stop",
                         (dfr("init", "--confirm-migration-complete", "--confirm-target", existing),))
    else:
        ask = prompt.Ask(MIGRATION_ASK_WORD, "Type yes to confirm that the migration has finished, or press Enter "
                         "to stop", (dfr("init", "--confirm-migration-complete"),))
    try:
        outcome = prompt.preview_then_ask(migration_preview(target, existing=existing), ask, yes=False, out=out,
                                          stdin=stdin, interactive=True)
    except (OSError, ValueError):       # the terminal went away: not confirmed
        out.write("\n")
        return False
    return outcome == "go"


def cmd_init(args: argparse.Namespace) -> int:
    cfg = load_config_from_args(args)
    from ..services import default_services
    from . import prompt
    from .init_cmd import confirm_target_refusal, run_init
    from .output import color_enabled

    # Asked only in a terminal (stdin and stdout, DFR_NO_PROMPT unset; D35), and never in a JSON
    # run: its output is read by a program. Otherwise the first init fails with the command that
    # has --confirm-migration-complete.
    asks = prompt.interactive() and not args.as_json
    refused = confirm_target_refusal(cfg, getattr(args, "confirm_target", None))
    if refused is not None:
        raise refused
    ask: Any = ask_migration_complete
    existing = getattr(cfg.target, "existing", None)
    if existing:
        ask = functools.partial(ask_migration_complete, existing=existing)
    return run_init(
        cfg,
        default_services(cfg),
        config_label=resolve_config_path(args),
        out=sys.stdout,
        color=color_enabled(sys.stdout, no_color=args.no_color),
        options=init_options(args, ask=ask if asks else None),
        verbose=args.verbose,
        as_json=args.as_json,
        gate=_gate(args),
        expect=args.expect,
        again=args.again,
    )


def init_options(args: argparse.Namespace, *, ask: Any = None) -> Any:
    """init's options from init's, check's or start's flags (check and start have no --strict or
    --confirm-migration-complete of their own: False)."""
    from .init_cmd import InitOptions

    return InitOptions(forward_cdc_stopped=bool(getattr(args, "confirm_migration_complete", False)),
                       accept_baseline_mismatch=args.accept_row_count_mismatch,
                       allow_infeasible=args.exclude_unsupported_tables, strict=bool(getattr(args, "strict", False)),
                       ignore_inactive_slots=args.accept_inactive_slots,
                       allow_rds_superuser=args.accept_rds_superuser, ask_migration_complete=ask,
                       confirm_target=getattr(args, "confirm_target", None),
                       accept_target_rows=bool(getattr(args, "accept_target_rows", False)))


def cmd_check(args: argparse.Namespace) -> int:
    """dfr check (S15): would replication start now, with init's checks; it changes nothing."""
    from ..services import default_services
    from .check_cmd import run_full_check
    from .output import color_enabled

    cfg = load_config_from_args(args)
    return run_full_check(cfg, default_services(cfg), config_label=resolve_config_path(args), out=sys.stdout,
                          as_json=args.as_json, color=color_enabled(sys.stdout, no_color=args.no_color),
                          verbose=args.verbose, options=init_options(args), for_start=args.for_start,
                          again=args.again)


def cmd_start(args: argparse.Namespace) -> int:
    """dfr start (S8, S10): it reads the configuration in its children, as dfr."""
    _no_overrides(args, "start")
    from .start_cmd import StartOptions, run_start

    options = StartOptions(force=args.force, confirm_migration=args.confirm_migration_complete,
                           accept_row_count_mismatch=args.accept_row_count_mismatch,
                           exclude_unsupported_tables=args.exclude_unsupported_tables,
                           accept_inactive_slots=args.accept_inactive_slots,
                           accept_rds_superuser=args.accept_rds_superuser,
                           accept_target_rows=bool(getattr(args, "accept_target_rows", False)),
                           confirm_target=getattr(args, "confirm_target", None))
    return run_start(config_path=config_path(args), options=options, gate=_gate(args), out=sys.stdout,
                     err=sys.stderr, verbose=args.verbose, err_color=_color(args, sys.stderr))


def cmd_stop(args: argparse.Namespace) -> int:
    _no_overrides(args, "stop")
    from .service_cmd import run_stop

    return run_stop(config_path=config_path(args), disable=args.disable, gate=_gate(args), out=sys.stdout,
                    err=sys.stderr)


def _check_run_options(args: argparse.Namespace) -> None:
    """run's modes take only their own options (they are one or the other: argparse refuses two)."""
    limits = [("--duration", args.duration is not None), ("--max-records", args.max_records is not None)]
    shown = [("--json", args.as_json), ("--verbose", args.verbose)]
    if args.dry_run:
        return
    if args.check:
        only_with("run --dry-run only", limits, action="leave {it} out: the check reads no records")
        return
    if args.reset_crash_limit:     # --dry-run cannot be added: argparse refuses it next to --reset-crash-limit
        scope = "run --dry-run only" if any(given for _, given in limits) else "run --check or --dry-run only"
        only_with(scope, [*limits, *shown], action="leave {it} out: resetting the crash limit only lets the "
                  "service start again")
        return
    if any(given for _, given in limits):
        only_with("run --dry-run only", [*limits, *shown],
                  action="add --dry-run to read without writing, for example",
                  commands=(dfr("run", "--dry-run", "--duration", "2m"),))
    only_with("run --check or --dry-run only", shown,
              action="see whether run would start, or add --dry-run to read without writing",
              commands=(check_command(), dfr("run", "--dry-run", "--duration", "2m")))


def cmd_run(args: argparse.Namespace) -> int:
    import threading

    from ..logs import configure_logging
    from ..services import default_services
    from .output import color_enabled
    from .run_cmd import check_note, reset_crash_limit, run_replicator, stop_on_signals

    _check_run_options(args)
    cfg = load_config_from_args(args)
    services = default_services(cfg)
    color = color_enabled(sys.stdout, no_color=args.no_color)
    if args.check:
        from .check_cmd import run_check      # w1-startup's (wave 1b): imported when it is used

        check_note(as_json=args.as_json)      # S40: dfr check, for people
        return run_check(cfg, services, config_label=resolve_config_path(args), out=sys.stdout,
                         as_json=args.as_json, color=color, verbose=args.verbose)
    if args.dry_run:
        from .shadow_cmd import run_shadow

        return run_shadow(cfg, services, seconds=DRY_RUN_SECONDS if args.duration is None else args.duration,
                          records=DRY_RUN_RECORDS if args.max_records is None else args.max_records, out=sys.stdout,
                          as_json=args.as_json, verbose=args.verbose, config_label=resolve_config_path(args),
                          color=color)
    if args.reset_crash_limit:      # it shows the stop and asks (S5); dfr start clears it itself (S30)
        return reset_crash_limit(cfg, services, gate=_gate(args))
    log = configure_logging(cfg.observability.log_level)
    calltrace.failures_only()       # --debug or DFR_DEBUG=1: failed calls only, as records (other5)
    activity.started()
    stop = threading.Event()
    with stop_on_signals(stop):
        return run_replicator(cfg, services, stop=stop, log=log, gate=_run_gate(args))


def _run_gate(args: argparse.Namespace) -> Any:
    """run in a terminal outside systemd asks before it replicates (S37); systemd's run goes."""
    from . import prompt

    if surface.classify(args, interactive=prompt.interactive()) == "write":
        return _gate(args)
    return prompt.GO


# How run_show refuses a name the mapping does not have (admin_mapping): only that error reads the
# mapping again, for the closest names, so that an outage is not waited for twice.
_NOT_IN_MAPPING = "of this mapping"


def _show_tables(cfg: ReplicatorConfig, services: Any, args: argparse.Namespace) -> int:
    """``status --tables [T1,T2]``. A name the mapping does not have is refused with the command
    for the closest names (``did you mean``), else the one that lists every table. It exits 3, as
    every status usage error does (F97, S19): status's 2 is BROKEN."""
    from .admin_mapping import run_show

    try:
        return run_show(cfg, services, tables=args.tables or None, out=sys.stdout, as_json=args.as_json,
                        every=args.verbose, color=not args.as_json and _color(args, sys.stdout))
    except ReplicatorError as err:
        mistyped = bool(args.tables) and err.what.endswith(_NOT_IN_MAPPING)
        refused = _unknown_tables(cfg, services, args.tables) if mistyped else None
        if refused is None:
            raise
        raise refused from err


def _unknown_tables(cfg: ReplicatorConfig, services: Any, tables: str) -> Optional[ConfigError]:
    """The names of ``tables`` the mapping does not have, refused with the closest names; None
    when it has them all or the mapping cannot be read again (the first error stands)."""
    import difflib

    from ..runnable import tables_command
    from .admin_mapping import _load as load_mapping

    try:
        _, _, mappings = load_mapping(cfg, services)
    except Exception:  # noqa: BLE001 - the first error is the one to report
        return None
    known = sorted({*mappings.tables, *(m.target_key for m in mappings.tables.values() if m.target_key)})
    named = list(dict.fromkeys(name.strip() for name in tables.split(",") if name.strip()))
    unknown = [name for name in named if name not in known]
    if not unknown:
        return None
    close = {name: difflib.get_close_matches(name, known, n=1, cutoff=0.6) for name in unknown}
    what = (f"{', '.join(unknown)} {'are not DSQL tables' if len(unknown) > 1 else 'is not a DSQL table'} "
            + _NOT_IN_MAPPING)
    if all(close.values()):
        offered = list(dict.fromkeys(close[name][0] if name in close else name for name in named))
        return ConfigError(what, action="did you mean", commands=(tables_command(offered),))
    near = [f"{close[name][0]} for {name}" for name in unknown if close[name]]
    return ConfigError(what, why=f"did you mean {', '.join(near)}?" if near else None,
                       action="these are the tables of this mapping", commands=(tables_command(every=True),))


def cmd_status(args: argparse.Namespace) -> int:
    """Exit codes are the verdict (21-7). Any failure of status itself, a configuration
    error included, is 3 so monitoring never mistakes it for a verdict. A lost connection, a
    missing privilege or a file status could not read says so (``apply.errors.explain``); only a
    real bug asks for the bug report. A table ``--tables`` names that the mapping does not have
    is refused with the closest names (``_show_tables``), 3 as well."""
    from ..apply.errors import explain
    from ..exit_codes import StatusExitCode
    from ..services import default_services
    from .main import internal_error
    from .output import color_enabled, cursor_ok, dumb_terminal
    from .status_cmd import run_status

    wait = bool(getattr(args, "wait", False))
    account: Optional[str] = None
    try:
        # --wait's usage errors (D13 of batch B) are status's usage errors: 3, as the parser's and
        # --watch with --tables, never 2, which is BROKEN's code.
        if wait and args.watch is not None:
            raise ConfigError("--wait and --watch do not go together",
                              action="--watch refreshes until Ctrl-C and --wait ends at READY: keep one",
                              commands=(dfr("status", "--wait"),))
        if getattr(args, "timeout", None) is not None and not wait:
            raise ConfigError("--timeout applies to status --wait only", action="add --wait, or leave it out",
                              commands=(dfr("status", "--wait", "--timeout", _wait_word(args.timeout)),))
        if wait and args.tables is not None:
            raise ConfigError("--wait does not apply to status --tables",
                              action="leave it out: the tables' mapping changes only when a catalog does")
        if args.tables is not None:
            if args.watch is not None:
                raise ConfigError("--watch does not apply to status --tables",
                                  action="leave it out: the tables' mapping changes only when a catalog does")
            cfg = load_config_from_args(args)
            account = cfg.target.credentials.username
            _require_clone(cfg, args)
            return _show_tables(cfg, default_services(cfg), args)
        cfg = load_config_from_args(args)
        account = cfg.target.credentials.username
        return run_status(cfg, default_services(cfg), config_label=resolve_config_path(args), out=sys.stdout,
                          verbose=args.verbose, as_json=args.as_json, watch=args.watch,
                          wait=(args.timeout or 30 * 60.0) if wait else None,
                          color=color_enabled(sys.stdout, no_color=args.no_color),
                          # A real terminal, TERM not dumb (V2-17), and no call trace on the screen,
                          # whose lines a redraw would wipe: each frame after the last (D-UX-2).
                          clear_screen=cursor_ok(sys.stdout) and not calltrace.on_screen(),
                          appended=(dumb_terminal() or calltrace.on_screen()) and sys.stdout.isatty())
    except ReplicatorError as err:
        err.exit_code = StatusExitCode.UNAVAILABLE  # type: ignore[assignment]
        raise
    except KeyboardInterrupt:
        raise
    except Exception as exc:  # noqa: BLE001 - reported as "status unavailable"
        explained = explain(exc, account=account)
        if explained is None:
            # The exception's type is in why (the 2026-12-07 output review, E15); its crash file
            # and the read-only bug report's step (STYLE rule 32).
            explained = internal_error(exc, "status could not be determined: a bug in dfr", write=False)
        explained.exit_code = StatusExitCode.UNAVAILABLE  # type: ignore[assignment]
        raise explained from exc


def cmd_verify(args: argparse.Namespace) -> int:
    """Exit 0 when everything matches, 1 when a difference was found, 3 when a table could not be
    verified and none differed."""
    from ..services import default_services
    from .verify_cmd import run_verify, run_verify_row

    one_row = bool(args.pk)
    if one_row:
        only_with("a table verify only: one row (--pk) only reads, and asks nothing", [("--yes", args.yes)],
                  action="leave {it} out")
        named = [t for t in (args.tables or "").split(",") if t.strip()]
        if len(named) != 1:
            raise ConfigError("one row needs exactly one table: --tables SCHEMA.TABLE --pk VALUE")
        only_with("a table verify only, not to one row (--pk)",
                  [("--chunk-rows", args.chunk_rows is not None), ("--max-dsql-qps", args.max_dsql_qps is not None),
                   ("--skip-extra-rows", args.skip_extra_rows),
                   ("--wait-for-replication", args.wait_for_replication)],
                  action="leave {it} out to compare one row, or leave --pk out to verify the whole table")
    else:
        only_with("one row only (--pk)", [("--show-values", args.show_values)],
                  action="name the row with --tables and --pk, or leave {it} out")
    if args.max_dsql_qps is not None and args.max_dsql_qps <= 0:
        raise ConfigError("--max-dsql-qps must be positive")
    cfg = load_config_from_args(args)
    _require_clone(cfg, args)
    services = default_services(cfg)
    if one_row:
        return run_verify_row(cfg, services, table=named[0].strip(), pk=args.pk, show_values=args.show_values,
                              out=sys.stdout, as_json=args.as_json)
    return run_verify(cfg, services, tables=args.tables, chunk_rows=args.chunk_rows, rps=args.max_dsql_qps,
                      as_of_replicated=args.wait_for_replication, extra=not args.skip_extra_rows, out=sys.stdout,
                      as_json=args.as_json, verbose=args.verbose, gate=_gate(args))


def cmd_resync(args: argparse.Namespace) -> int:
    from ..services import default_services
    from .admin_tables import run_snapshot

    cfg = load_config_from_args(args)
    # Before a background unit or a child as dfr starts: its error would land in that unit's journal.
    _require_clone(cfg, args)
    return run_snapshot(cfg, default_services(cfg), tables=args.tables, chunk_rows=args.chunk_rows,
                        restart=args.restart, out=sys.stdout, yes=args.yes, as_json=args.as_json,
                        verbose=args.verbose, foreground=args.foreground, stdin=sys.stdin,
                        color=_color(args, sys.stdout))


# rollback --wait anywhere but alone in a terminal (D12 of batch B): a usage error, exit 2.
WAIT_ALONE = "--wait is for dfr rollback alone in a terminal (the questions follow the wait)"


def _wait_word(seconds: float) -> str:
    """``5m``, ``90s``: --wait's value as it can be typed again (``cutback_cmd.wait_text``)."""
    from .cutback_cmd import wait_text

    return wait_text(seconds)


def _refuse_wait(args: argparse.Namespace) -> None:
    """``rollback --wait`` with ``--apply``, ``--dry-run``, ``--json`` or ``--yes``: refused before
    anything is read (D12); the wait is followed by the questions."""
    if getattr(args, "wait", None) is None:
        return
    given = [flag for flag, typed in (("--apply", args.mode == "apply"), ("--dry-run", args.mode == "dry-run"),
                                      ("--json", bool(args.as_json)), ("--yes", bool(args.yes))) if typed]
    if given:
        listed = given[0] if len(given) == 1 else f"{', '.join(given[:-1])} and {given[-1]}"
        raise ConfigError(WAIT_ALONE, why=f"it was given with {listed}",
                          action=f"leave {'it' if len(given) == 1 else 'them'} out, in a terminal",
                          commands=(dfr("rollback", "--wait", _wait_word(args.wait)),))


def _wait_needs_terminal(args: argparse.Namespace) -> None:
    """``rollback --wait`` without a terminal (D12): refused once the configuration is loaded,
    before the target is opened; a usage error, exit 2."""
    from . import prompt

    if getattr(args, "wait", None) is not None and not prompt.interactive():
        raise ConfigError(WAIT_ALONE, why="standard input or output is not a terminal here",
                          action="run it in a terminal, without a pipe",
                          commands=(dfr("rollback", "--wait", _wait_word(args.wait)),))


def cmd_rollback(args: argparse.Namespace) -> int:
    from ..services import default_services
    from .cutback_cmd import CutbackOptions, run_cutback
    from .output import color_enabled

    _refuse_wait(args)
    if args.mode != "apply":
        # An option of --apply without it: the command without the option (D108), not --apply,
        # which freezes replication without asking. In a terminal, rollback alone asks for the
        # reason, and for force when a check fails (D36).
        dry = args.mode == "dry-run"
        action = ("leave {it} out: the dry run changes nothing but its audit record" if dry else
                  "leave {it} out: in a terminal, rollback asks for the reason, and for force when a check fails")
        without = dfr("rollback", *(["--dry-run"] if dry else []), *(["--verify"] if args.verify else []))
        only_with("--apply only", [("--force", args.force), ("--reason", args.reason is not None)], action=action,
                  commands=(without,))
    elif not (args.reason or "").strip():
        # The fix carries the flags as typed (A-C6 of batch A's review). Where --apply asks nothing
        # (--yes typed, or no terminal: a script) it is a script's line, with --yes and confirmed,
        # as the --json error's ``confirmed: true`` has said (S4; A-S1); at a terminal (a pipe on
        # its output or --json too: refused there until it runs without them; re-test batch 1,
        # P-26) a person's, which shows the checks and asks the word rollback (rank 9 of the
        # 2026-12-09 CLI benchmark).
        from . import prompt

        script = bool(args.yes) or not (prompt.interactive() or prompt.piped())
        again = dfr("rollback", "--apply", *(["--yes"] if script else []), *(["--force"] if args.force else []),
                    *(["--verify"] if args.verify else []), "--reason", "<why you roll back>")
        raise ConfigError("rollback --apply needs --reason",
                          action="say why, for the incident record",
                          commands=(replace(again, confirmed=True) if script else again,))
    # --yes answers --verify's question (S38) and --apply's word (a script with a terminal); rollback
    # alone asks its questions in a terminal, and the dry run asks nothing.
    only_with("rollback --apply and --verify only", [("--yes", args.yes and args.mode != "apply" and not args.verify)],
              action="leave {it} out: it answers the question of --apply or --verify")
    cfg = load_config_from_args(args)
    _wait_needs_terminal(args)
    from ..redact import redact

    # The dry run's --set values, said in its verdict and kept on its row (W13); a rollback has none
    # (main.refused_set).
    options = CutbackOptions(mode=args.mode, force=args.force, verify=args.verify, reason=args.reason,
                             chunk_rows=args.chunk_rows, yes=bool(args.yes),
                             overrides=tuple(redact(value) for value in getattr(args, "overrides", None) or ()),
                             wait=getattr(args, "wait", None))
    from .prompt import GO

    # The dry run asks nothing, but --verify records a result: it asks verify with the dry run too (S44).
    gate = GO if args.mode == "dry-run" and not args.verify else _gate(args)
    return run_cutback(cfg, default_services(cfg), config_label=resolve_config_path(args), out=sys.stdout,
                       options=options, as_json=args.as_json, color=color_enabled(sys.stdout, no_color=args.no_color),
                       verbose=args.verbose, stdin=sys.stdin, gate=gate)


def cmd_state_unfreeze(args: argparse.Namespace) -> int:
    from ..services import default_services
    from .admin_meta import run_unfreeze

    # As rollback --apply's: refused before the configuration is read (FE7).
    if args.yes and not (args.reason or "").strip():
        raise ConfigError("admin state unfreeze --yes needs --reason",
                          action="say why, for the record kept with the unfreeze",
                          # The command typed already carried --yes: its fix does too (S4).
                          commands=(replace(dfr("admin", "state", "unfreeze", "--yes", "--reason",
                                                "<why you unfreeze>"), confirmed=True),))
    cfg = load_config_from_args(args)
    _require_clone(cfg, args, what="no clone yet: nothing is frozen")
    return run_unfreeze(cfg, default_services(cfg), yes=args.yes, out=sys.stdout, reason=args.reason,
                        stdin=sys.stdin, color=_color(args, sys.stdout))


def cmd_state_reset(args: argparse.Namespace) -> int:
    from ..services import default_services
    from .admin_meta import run_reset

    cfg = load_config_from_args(args)
    _require_clone(cfg, args, what="no clone yet: no _dfr_meta to reset")
    return run_reset(cfg, default_services(cfg), yes=args.yes, out=sys.stdout, stdin=sys.stdin,
                     color=_color(args, sys.stdout))


def cmd_state_drop(args: argparse.Namespace) -> int:
    from ..services import default_services
    from .admin_meta import run_drop

    cfg = load_config_from_args(args)
    _require_clone(cfg, args, what="no clone yet: no _dfr_meta to drop")
    return run_drop(cfg, default_services(cfg), yes=args.yes, force=args.force, out=sys.stdout,
                    drop_freeze=args.drop_freeze, drop_shared_canary=args.drop_shared_canary, stdin=sys.stdin,
                    color=_color(args, sys.stdout))


def _with(args: argparse.Namespace) -> tuple[ReplicatorConfig, object]:
    """The configuration and the services of an admin verb that reads the target: refused before
    the clone (``_require_clone``)."""
    from ..services import default_services

    cfg = load_config_from_args(args)
    _require_clone(cfg, args)
    return cfg, default_services(cfg)


def cmd_checkpoint_show(args: argparse.Namespace) -> int:
    from .admin_checkpoint import run_show

    cfg, services = _with(args)
    return run_show(cfg, services, out=sys.stdout, as_json=args.as_json,  # type: ignore[arg-type]
                    verbose=args.verbose)


def cmd_checkpoint_reset(args: argparse.Namespace) -> int:
    from .admin_checkpoint import run_reset

    cfg, services = _with(args)
    oldest = args.to == "oldest"
    return run_reset(cfg, services, shards=args.shards, all_shards=args.all_shards,  # type: ignore[arg-type]
                     to="trim-horizon" if oldest else None, to_timestamp=None if oldest else args.to, yes=args.yes,
                     acknowledge_stream_replaced=args.accept_stream_replaced, out=sys.stdout,
                     as_json=args.as_json, verbose=args.verbose, stdin=sys.stdin,
                     color=not args.as_json and _color(args, sys.stdout))


def cmd_checkpoint_replay(args: argparse.Namespace) -> int:
    from .admin_checkpoint import run_replay

    cfg, services = _with(args)
    return run_replay(cfg, services, shard=args.shard, from_seq=args.from_seq, to_seq=args.to_seq,  # type: ignore[arg-type]
                      table=args.table, pk=args.pk, since=args.since, out=sys.stdout, as_json=args.as_json,
                      gate=_gate(args))


def cmd_dlq_list(args: argparse.Namespace) -> int:
    from .admin_dlq import run_list

    if not args.as_json:
        only_with("--json only", [("--raw", args.raw)], action="add --json: the raw record is part of the JSON output")
    cfg, services = _with(args)
    return run_list(cfg, services, status=args.status, table=args.table, limit=args.limit,  # type: ignore[arg-type]
                    out=sys.stdout, as_json=args.as_json, raw=args.raw, verbose=args.verbose,
                    color=not args.as_json and _color(args, sys.stdout))


def cmd_dlq_replay(args: argparse.Namespace) -> int:
    from .admin_dlq import run_replay

    cfg, services = _with(args)
    return run_replay(cfg, services, ids=args.ids, replay_all=args.every, out=sys.stdout,  # type: ignore[arg-type]
                      as_json=args.as_json, table=args.table, yes=args.yes, stdin=sys.stdin,
                      color=not args.as_json and _color(args, sys.stdout))


def cmd_dlq_purge(args: argparse.Namespace) -> int:
    from .admin_dlq import run_purge

    cfg, services = _with(args)
    return run_purge(cfg, services, ids=args.ids, purge_all=args.every, replayed=args.replayed,  # type: ignore[arg-type]
                     yes=args.yes, out=sys.stdout, stdin=sys.stdin, color=_color(args, sys.stdout))


def cmd_mapping_refresh(args: argparse.Namespace) -> int:
    from .admin_mapping import run_refresh

    cfg, services = _with(args)
    return run_refresh(cfg, services, out=sys.stdout, as_json=args.as_json,  # type: ignore[arg-type]
                       verbose=args.verbose, gate=_gate(args))


def cmd_mapping_export(args: argparse.Namespace) -> int:
    from .admin_mapping import run_export

    cfg, services = _with(args)
    return run_export(cfg, services, config_label=resolve_config_path(args), out=sys.stdout)  # type: ignore[arg-type]


def cmd_transactions_show(args: argparse.Namespace) -> int:
    from ..services import default_services
    from .ledger_cmd import run_ledger_show

    if args.limit < 1:
        raise ConfigError("--limit must be at least 1")
    cfg = load_config_from_args(args)
    _require_clone(cfg, args)
    return run_ledger_show(cfg, default_services(cfg), statuses=args.statuses or ["incomplete"], limit=args.limit,
                           as_json=args.as_json, out=sys.stdout, color=not args.as_json and _color(args, sys.stdout))


def cmd_transactions_ack(args: argparse.Namespace) -> int:
    from ..services import default_services
    from .ledger_cmd import run_ledger_ack

    cfg = load_config_from_args(args)
    _require_clone(cfg, args)
    return run_ledger_ack(cfg, default_services(cfg), tx_ids=args.tx_ids, ack_all=args.ack_all, out=sys.stdout,
                          yes=args.yes, stdin=sys.stdin, color=_color(args, sys.stdout))


# --------------------------------------------------------------------------- commands that read no configuration


def config_path(args: argparse.Namespace, environ: Optional[Mapping[str, str]] = None) -> str:
    """The configuration file a command names without reading it: the one given, DFR_CONFIG, else the
    service's (which may not exist yet: dfr config check reports that itself)."""
    environ = os.environ if environ is None else environ
    return args.config or environ.get(CONFIG_ENV) or DEFAULT_CONFIG


def _no_overrides(args: argparse.Namespace, command: str) -> None:
    """These commands take no --set: a --set would be ignored, so it is refused (as only_with
    refuses an option that does nothing), in main.set_refusal's words, which main gives first."""
    if getattr(args, "overrides", None):
        from .main import set_refusal

        raise set_refusal(tuple(command.split()), args.overrides)


def _check_config_options(args: argparse.Namespace) -> None:
    action = args.config_action
    _no_overrides(args, "config" if action == "view" else f"config {action}")
    if action == "view" and args.label is not None and args.file != "-":
        raise ConfigError("--label applies to config --file - only",
                          action="leave it out: the wrapper gives it, with the file on standard input")
    if action == "view" and args.file is not None:
        only_with("the installed configuration only, not to config --file", [("KEY", bool(args.keys)),
                                                                             ("--changed", args.changed)],
                  action="leave {it} out to check the candidate, or leave --file out to show the installed values")
    for assignment in getattr(args, "assignments", None) or ():
        key, equals, _ = assignment.partition("=")
        if not equals or not key.strip() or key.strip() in ("+", "-"):
            raise ConfigError(f"{assignment!r} is not KEY=VALUE, KEY+=ITEM, KEY-=ITEM or KEY=",
                              action="give each so, for example baseline.mode=snapshot")


def cmd_config(args: argparse.Namespace) -> int:
    """dfr config (view: show and check), config set, config set-password. It never loads the
    configuration first, so that dfr config can report a bad one."""
    _check_config_options(args)
    action = args.config_action
    if action == "set-password":
        from .password_cmd import run_password_set

        return run_password_set(args.name, config_path=config_path(args), env_path=envfile.env_file_path(os.environ),
                                out=sys.stdout, err=sys.stderr, stdin=sys.stdin, color=_color(args, sys.stdout))
    from .config_cmd import run_config

    return run_config(action, config_path=config_path(args), file=getattr(args, "file", None),
                      label=getattr(args, "label", None), keys=list(getattr(args, "keys", None) or ()),
                      assignments=list(getattr(args, "assignments", None) or ()),
                      changed=bool(getattr(args, "changed", False)), as_json=bool(getattr(args, "as_json", False)),
                      by=getattr(args, "by", None), environ=os.environ, out=sys.stdout, err=sys.stderr,
                      stdin=sys.stdin, verbose=bool(getattr(args, "verbose", False)),
                      gate=_gate(args), if_set=bool(getattr(args, "if_set", False)),
                      no_color=bool(getattr(args, "no_color", False)))


def cmd_teardown(args: argparse.Namespace) -> int:
    _no_overrides(args, "teardown")
    from .teardown_cmd import run_teardown

    return run_teardown(config_path=config_path(args), yes=args.yes, delete_clone=args.delete_clone,
                        out=sys.stdout, err=sys.stderr, stdin=sys.stdin, color=_color(args, sys.stdout))


def resolve_config_path(args: argparse.Namespace, environ: Optional[Mapping[str, str]] = None) -> str:
    environ = os.environ if environ is None else environ
    path = args.config or environ.get(CONFIG_ENV) or (DEFAULT_CONFIG if os.path.isfile(DEFAULT_CONFIG) else None)
    if not path:
        # Only without the wrapper, which always names the service's file. The commands on lines of
        # their own, not inside prose: one that names the file, and configure, not --example's
        # template (the 2026-12-07 output review, finding E19).
        from ..config.layers import write_commands
        from ..runnable import BINARY

        raise ConfigError("no configuration file was given",
                          action=f"name it first, or set {CONFIG_ENV}; to write one from a few questions",
                          commands=(Command(f"{BINARY} prod.yaml status"), *write_commands("prod.yaml")))
    return path


def load_config_from_args(
    args: argparse.Namespace, environ: Optional[Mapping[str, str]] = None
) -> ReplicatorConfig:
    if environ is None:
        # The dfr wrapper's sudo drops the shell's environment: what the service gets from its
        # EnvironmentFile (a password_env password, DFR__ overrides) comes from the file DFR_ENV_FILE
        # names. Read here, so status reports a problem with it as status unavailable (3).
        envfile.load(os.environ)
        environ = os.environ
    cfg = load_config(resolve_config_path(args, environ), environ=environ, overrides=args.overrides)
    activity.configure(cfg.observability.activity_log, cfg.observability.activity_log_verbose)
    return cfg
