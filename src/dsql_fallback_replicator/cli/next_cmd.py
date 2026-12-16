# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``dfr`` alone: what to do next on this host (design §4). Read-only: it changes nothing, and runs
nothing but ``systemctl show`` (the host's activity line is main's).

It reads, each read bounded (``Probes.timeout``, 5 seconds):

1. the configuration: missing, invalid, or loaded;
2. the unit (``systemctl show``), for the service's configuration only;
3. the state directory and the drop-ins through ``host_state`` (S12): the teardown facts and
   record and the drop marker, each unless superseded; ``<stem>.d/50-clone.yaml``;
4. the activity log: the newest ``setup`` lines (their ``tools N`` notes, S35);
5. AWS, in a thread of its own: the Kinesis stream's summary and the CDC streams that deliver to it;
6. the target as the run account, in another thread: ``_dfr_meta``'s schema version, the lease
   (held, frozen), the newest unfinished rollback apply, INIT_KEY and its digests, whether
   replication started, the stream identity, the return-to-DSQL marker (D6);
7. for an active unit: the configuration files' and the env file's modification times against the
   unit's ``since``.

Then the first of §4.2's twenty states that matches names one next step: a command (or a block of
the admin shell), or a note when nothing is left to do. One exception to the order: on a frozen
target the AWS rows (7, 8) give way to the frozen ones (12-14), since replication reads no stream
after a rollback. A read that cannot be made, or does not
answer in time, is "cannot tell" (exit 3) with ``dfr check``, never a guess (S31). A configuration
other than the service's (a rehearsal) skips the unit and names the program with its file.

``Probes`` holds every read, so that the tests give their own: ``default_probes()`` is the host's.

Before the clone, ``dfr status``, ``dfr init``, ``dfr check`` and ``run --check`` give rows 7 and 8
too (``preparation_step``, through ``host_state.before_clone``; the 2026-12-07 output review,
finding NS1): the same AWS read, in a thread capped at ``TIMEOUT``, through the command's own AWS
client, and dfr's answer as their "not yet" screen. A read that does not answer in time, or a
teardown's record that stands, sends them to ``dfr`` itself.

Re-preparing after a teardown (V5 of the 2026-12-08 changes): rows 5 and 6 read the teardown's
Kinesis stream. Once it is gone (the AWS part done) and ``config.yaml`` was written after the host
part (``host_state.configured_again``), "taken down" gives way to rows 7 onwards, as on a host
never prepared: the ``setup`` lines from before the teardown are the earlier fallback's, so row 7
gives the bootstrap block. status, init and check before the clone do the same. A teardown stopped
halfway (row 4) and an AWS part not done (row 5) come first, as before.

A rehearsal's teardown on the service's Kinesis stream (the record's ``kept_shared``): the stream
is the service's and stays, so it never says the AWS part is done, and the host cannot read the
clone or its security group (its role has no RDS or EC2 read). Row 5 then gives the AWS part,
which deletes only those two, and the deletion of the rehearsal's files after it (the runbook's
rehearsal step 7); the file written again after the host part is a new rehearsal's (V5). For
another file the host part's command is the program as root with that file
(``teardown_cmd.own_command``), never ``dfr teardown``, which takes the service's.
"""

from __future__ import annotations

import json
import os
import re
import threading
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Literal, Optional, TextIO

from .. import activity, host_state, systemd
from ..config.digest import changed, section_digests
from ..config.layers import ACCESS_DROP_IN, drop_in_dir
from ..config.model import ReplicatorConfig
from ..errors import ReplicatorError
from ..exit_codes import ExitCode
from ..host import readable_owner
from ..meta.init_record import UNKNOWN_TIME, InitRecord
from ..meta.lease import LeaseState
from ..meta.markers import ReturnToDsql
from ..meta.stream_identity import StreamIdentity
from ..runnable import (
    Command,
    in_context,
    admin_shell_setup,
    admin_shell_tools,
    config_set,
    dfr,
    init_command,
    new_shell_more,
    program_command,
    return_to_dsql_steps,
    run_command,
    shown,
    stop_command,
)
from ..source.aws import CdcStreamInfo, KinesisStreamInfo
from . import surface
from .output import (apart, cells, cited, count, format_duration, is_copy_marker, lead, marked, next_lines, padded,
                     prose_lines, quiet, title_lines, when)
from .report import json_header

WIDTH = 76
TIMEOUT = 5.0                                   # seconds, each read (S31)
CANNOT_TELL = 3                                 # the exit code of "cannot tell" (§2.8)
INSTALL = Command("sudo sh ~/dfr/deploy/install.sh")
GETTING_STARTED_TEARDOWN = "(getting started, Taking the fallback down)"
# Both parts of a teardown done (row 6): its headline in one line (V2-10 a).
TAKEN_DOWN = "taken down: both parts are done"
NOTHING_LEFT = "nothing is left to do"
# The service's taken_down screen ends with the way to a new fallback on this host (re-test P-3):
# dfr configure edits the earlier configuration until config.yaml and config.d are moved away
# (the guide's Part F, 4 has the commands). Never with a canary left, between the two parts (the
# AWS part reads the configuration) or for a rehearsal (made again under a new name). The screen's
# only (render): Next and --json are unchanged.
NEW_FALLBACK_MORE = "More: a new fallback: move config.yaml and config.d away, then dfr configure"
# The DSQL canary the host part did not drop, once the AWS part is done: the DSQL admin role's.
CANARY_LEFT = ("the host part did not drop the DSQL canary: the DSQL admin role drops it, unless another "
               "replicator on the cluster still writes it " + GETTING_STARTED_TEARDOWN)
RETURN_SECTION = "(runbook, Returning to DSQL after a rollback)"
REHEARSAL_SECTION = "(runbook, Rehearsal before the cut over)"
# The tools-only block's note (S35; V4 of the 2026-12-08 changes: "the admin shell" said twice).
TOOLS_NOTE = "the tools in ~/dfr-setup are older than this host's: write them again"
# What a read of a teardown's Kinesis stream gives once its AWS part is done (rows 5, 6).
AWS_PART_DONE = ("denied", "missing")
# The CDC stream states in which no change reaches Kinesis (row 8).
NOT_DELIVERING = ("FAILED", "DELETING", "DELETED")
# What --verbose lists, in §4.1's order (data.reads in --json).
READS = ("configuration", "unit", "state directory", "activity", "Kinesis stream", "CDC stream", "target")

# §4.2's states, in the order they are tried (the first that matches wins).
STATES = ("not_configured", "config_invalid", "not_installed", "teardown_unfinished", "teardown_aws_next",
          "taken_down", "aws_missing", "cdc_not_active", "no_clone", "cannot_tell", "dropped",
          "rollback_unfinished", "frozen_enabled", "frozen", "return_to_dsql", "no_access", "not_prepared",
          "config_changed", "running", "prepared", "stopped")
# ``data.row`` in --json: each state's number. A state added after the first twenty takes the next
# number, wherever it is tried, so that a script's row of an earlier state keeps its meaning (F-5:
# no_access, batch F, is tried before not_prepared and is row 21).
ADDED_STATES = ("no_access",)
ROWS = {state: row for row, state in enumerate([*(s for s in STATES if s not in ADDED_STATES), *ADDED_STATES],
                                               start=1)}

KinesisKind = Literal["ok", "denied", "missing", "unreachable", "error"]


# ----------------------------------------------------------------------------- what the reads find


@dataclass(frozen=True)
class KinesisRead:
    """DescribeStreamSummary of one stream: ``ok`` with its summary, else what kept it from being read
    (``unreachable``: an outage or throttling; ``error``: any other answer)."""

    kind: KinesisKind
    text: str                                  # "dfr-cdc ACTIVE, retention 168h", or the error
    info: Optional[KinesisStreamInfo] = None


@dataclass(frozen=True)
class CdcRead:
    """The CDC streams that deliver to the Kinesis stream (the configured one when the file names
    it); ``streams`` None when they could not be read."""

    streams: Optional[tuple[CdcStreamInfo, ...]]
    text: str


@dataclass(frozen=True)
class UnfinishedApply:
    started_at: datetime
    left: tuple[str, ...]                      # "sequences", "triggers": what failed; () when unknown


@dataclass(frozen=True)
class TargetFacts:
    """What ``_dfr_meta`` says, as the run account reads it."""

    schema_version: int                        # 0: _dfr_meta does not exist
    latest_version: int                        # what this build needs
    lease: Optional[LeaseState] = None
    unfinished_apply: Optional[UnfinishedApply] = None
    init: Optional[InitRecord] = None
    started: bool = False
    identity: Optional[StreamIdentity] = None
    marker: Optional[ReturnToDsql] = None
    shards_recorded: bool = False              # a checkpoint row exists (the deadline is the first start's)
    # The commands in progress and the rows left over (meta/operation; rank 2 (2) of the CLI
    # benchmark of 2026-12-09): a · item under the headline, ! for a row left over.
    in_progress: tuple[Any, ...] = ()


@dataclass
class Probes:
    """Every read ``dfr`` makes, so that tests give their own."""

    load: Callable[[str], ReplicatorConfig]                     # raises ReplicatorError when it does not load
    unit: Callable[[], Optional[systemd.UnitState]]             # None: no systemd here
    state_dir: Callable[[], Path]
    activity: Callable[[], activity.Settings]                   # the log the loaded configuration names
    kinesis: Callable[[str, str], KinesisRead]                  # (region, stream ARN)
    cdc: Callable[[ReplicatorConfig], CdcRead]
    target: Callable[[ReplicatorConfig], TargetFacts]           # raises ReplicatorError when it cannot read
    sentinel: Callable[[ReplicatorConfig, Path], bool]          # restarts stopped after repeated crashes
    place: Callable[[ReplicatorConfig], tuple[Optional[str], Optional[str]]]   # (instance id, Region)
    env_file: Callable[[], Optional[Path]]
    timeout: float = TIMEOUT


# ----------------------------------------------------------------------------- the host's reads


def _load(path: str) -> ReplicatorConfig:
    from .. import envfile
    from ..config.loader import load_config

    envfile.load(os.environ)
    cfg = load_config(path, environ=os.environ)
    activity.configure(cfg.observability.activity_log, cfg.observability.activity_log_verbose)
    return cfg


def _state_dir() -> Path:
    from ..sentinel import state_dir

    return state_dir()


def read_kinesis(region: str, arn: str, resources: Any = None) -> KinesisRead:
    """DescribeStreamSummary, classified as the start judgement classifies it (startup._kinesis).
    ``resources``: the command's own AWS client (``Services.aws``); default the Region's."""
    from ..source.aws import Boto3Resources

    try:
        info = (resources if resources is not None else Boto3Resources(region)).kinesis_stream(arn)
    except ReplicatorError as exc:
        return KinesisRead(_kinesis_kind(exc), _error_text(exc))
    return KinesisRead("ok", f"{_stream_name(arn)} {info.status}, retention {info.retention_hours}h", info)


def _kinesis_kind(exc: ReplicatorError) -> KinesisKind:
    """By the error's code (source.aws: ``aws_denied``, ``aws_not_found``), not its wording, which
    the 2026-12-07 output review changed (E4, E20)."""
    from ..source.aws import DENIED, NOT_FOUND

    if not exc.counts_as_crash:
        return "unreachable"
    if exc.code == DENIED:
        return "denied"
    if exc.code == NOT_FOUND:
        return "missing"
    return "error"


def read_cdc(cfg: ReplicatorConfig, resources: Any = None) -> CdcRead:
    """The configured CDC stream (GetStream), else the cluster's streams that deliver to the
    configured Kinesis stream (ListStreams, GetStream). A configured stream that does not exist
    reads as DELETED. ``resources``: as ``read_kinesis``'s."""
    from ..source.aws import Boto3Resources

    resources = resources if resources is not None else Boto3Resources(cfg.source.effective_region)
    source = cfg.source
    try:
        if source.cdc_stream_id:
            try:
                streams: tuple[CdcStreamInfo, ...] = (resources.cdc_stream(source.cluster_id, source.cdc_stream_id),)
            except ReplicatorError as exc:
                from ..source.aws import NOT_FOUND

                if exc.code != NOT_FOUND:
                    raise
                streams = (CdcStreamInfo(source.cluster_id, source.cdc_stream_id, "DELETED",
                                         kinesis_arn=source.kinesis_stream_arn),)
        else:
            streams = tuple(s for s in resources.cdc_streams(source.cluster_id)
                            if s.kinesis_arn == source.kinesis_stream_arn)
    except ReplicatorError as exc:
        return CdcRead(None, _error_text(exc))
    return CdcRead(streams, _cdc_text(streams))


def _cdc_text(streams: Sequence[CdcStreamInfo]) -> str:
    if not streams:
        return "none delivers to the Kinesis stream"
    return ", ".join(f"{s.stream_id} {s.status}" for s in streams)


_SEQUENCE_ACTIONS = ("advance",)
_TRIGGER_ACTIONS = ("restore trigger",)


def _left(actions: Any) -> tuple[str, ...]:
    """What an unfinished apply still has to do, from the steps it recorded as failed."""
    left: list[str] = []
    for action in actions if isinstance(actions, list) else ():
        if not isinstance(action, dict) or action.get("ok", True):
            continue
        name = str(action.get("action") or "")
        what = ("sequences" if name.startswith(_SEQUENCE_ACTIONS) else
                "triggers" if name.startswith(_TRIGGER_ACTIONS) else None)
        if what and what not in left:
            left.append(what)
    return tuple(left)


def read_target(cfg: ReplicatorConfig) -> TargetFacts:
    """``_dfr_meta`` as the run account reads it, every read ended with a rollback."""
    from ..meta import checkpoint, cutback_log, init_record, lease, markers, operation, schema, stream_identity
    from ..services import default_services

    db = default_services(cfg).open_target(cfg)
    try:
        version = schema.schema_version(db)
        db.rollback()
        latest = schema.latest_version()
        if version != latest:
            return TargetFacts(version, latest)
        state = lease.read_state(db)
        db.rollback()
        unfinished = None
        if state.frozen_at is not None:
            entry = cutback_log.last(db, cutback_log.APPLY, finished=False)
            db.rollback()
            if entry is not None and entry.finished_at is None:
                unfinished = UnfinishedApply(entry.started_at, _left(entry.actions))
        marker = markers.return_to_dsql(db)
        db.rollback()
        record = init_record.read(db)
        db.rollback()
        started = init_record.replication_started(db)
        identity = stream_identity.read_identity(db)
        db.rollback()
        recorded = bool(checkpoint.load_progress(db))
        db.rollback()
        running = tuple(operation.read(db))      # tolerant: who holds a lock is a look, never a refusal
        return TargetFacts(version, latest, state, unfinished, record, started, identity, marker, recorded, running)
    finally:
        db.close()


def _sentinel(cfg: ReplicatorConfig, directory: Path) -> bool:
    from ..sentinel import Sentinel, SentinelError, SentinelUnreadable

    try:
        Sentinel.for_config(cfg, directory).check()
    except SentinelUnreadable:
        return False                 # not this command's to judge: dfr start shows it
    except SentinelError:
        return True
    return False


def _place(cfg: ReplicatorConfig) -> tuple[Optional[str], Optional[str]]:
    from .. import host

    found = host.instance_place()
    return host.ec2_instance_id(), found[0] if found else cfg.source.effective_region


def _env_file() -> Optional[Path]:
    from ..envfile import env_file_path

    return Path(env_file_path(os.environ))


def default_probes() -> Probes:
    """The host's reads: the configuration as the service reads it, ``systemctl show``, the state
    directory, the activity log, AWS and the target."""
    return Probes(load=_load, unit=systemd.read_unit, state_dir=_state_dir, activity=lambda: activity.current,
                  kinesis=read_kinesis, cdc=read_cdc, target=read_target, sentinel=_sentinel, place=_place,
                  env_file=_env_file)


# ----------------------------------------------------------------------------- reads with a time limit


class _TimedOut(Exception):
    pass


class _Read:
    """A read in a daemon thread of its own: one that hangs never keeps the process from ending."""

    def __init__(self, function: Callable[..., Any], *args: Any) -> None:
        self.value: Any = None
        self.error: Optional[BaseException] = None
        self._done = threading.Event()
        self._started = time.monotonic()
        threading.Thread(target=self._run, args=(function, *args), name="dfr-next-read", daemon=True).start()

    def _run(self, function: Callable[..., Any], *args: Any) -> None:
        try:
            self.value = function(*args)
        except BaseException as exc:  # noqa: BLE001 - every failure is "cannot tell", never a crash
            self.error = exc
        finally:
            self._done.set()

    def result(self, timeout: float) -> Any:
        if not self._done.wait(max(0.0, self._started + timeout - time.monotonic())):
            raise _TimedOut()
        if self.error is not None:
            raise self.error
        return self.value


# ----------------------------------------------------------------------------- the answer


@dataclass(frozen=True)
class Next:
    state: str
    headline: str
    note: Optional[str] = None
    commands: tuple[Command, ...] = ()
    block: tuple[str, ...] = ()               # lines for the admin shell (the bootstrap or tools-only block)
    then_note: Optional[str] = None
    then: tuple[Command, ...] = ()
    exit_code: int = int(ExitCode.OK)
    # Rows 7 and 8: what is missing, for another command's "not yet" screen (preparation_step).
    missing: Optional[str] = None
    item: Optional[str] = None
    # A further line of the "not yet" error's why, for --verbose and --json only (V2-01: the CDC
    # stream's id, which the state's words leave out).
    aside: Optional[str] = None
    # The step is said by the headline, or by its ! item: the screen prints no next: (V2-10 a: next:
    # always introduces an action), and --json keeps next.note.
    closed: bool = False
    # A leftover that needs a person, as a ! item under the headline: (label, text).
    look: Optional[tuple[str, str]] = None

    @property
    def main(self) -> Optional[str]:
        """What the activity line names: the one command, the admin shell's block, or nothing."""
        if self.then:
            return self.then[0].text
        if self.commands:
            return self.commands[0].text
        return "the admin shell's block" if self.block else None


def _utc(moment: datetime, *, seconds: bool = False) -> str:
    """``2026-12-05 08:00 UTC``: a configuration's value (``cutover_at``, with its seconds), or a
    moment without a day to compare with (``_clock`` otherwise)."""
    utc = moment.astimezone(timezone.utc)
    return f"{utc:%Y-%m-%d %H:%M:%S} UTC" if seconds else f"{utc:%Y-%m-%d %H:%M} UTC"


def _zulu(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _clock(moment: datetime, now: datetime) -> str:
    """``05:12 UTC`` today, ``2026-11-30 05:12 UTC`` another day: ``output.when`` without the age
    (STYLE rule 4; the 2026-12-07 output review, findings X10, S16, NEXT-6)."""
    return when(moment, now, ago=False)


def _left_text(delta: timedelta) -> str:
    """``4d 23h``: ``format_duration``, never below ``0s``."""
    return format_duration(max(0, int(delta.total_seconds())))


# A time of systemd's with its seconds (``05:00:12 UTC``): a headline gives the minute (NEXT-6).
_SECONDS = re.compile(r"\b(\d\d:\d\d):\d\d UTC")


def _stopped_how(unit: systemd.UnitState, now: datetime) -> str:
    """How the stopped unit stopped, in a headline's words (the 2026-12-07 output review, finding
    NEXT-6): ``(since 05:00 UTC)``, ``(it failed: stopped by a signal)``, ``(it failed: exit 1 at
    05:00 UTC)``. systemd's ``inactive (dead)``, the seconds and an exit code's meaning stay in the
    --verbose unit row (``systemd.describe``): exit 1's, "a crash: systemd restarts it", said of a
    unit systemd left failed, contradicted "stopped now"."""
    text = _SECONDS.sub(r"\1 UTC", systemd.describe(unit, now))
    if unit.active == "failed":
        ending = text.removeprefix("failed: ")
        for meaning in systemd.EXIT_MEANINGS.values():
            ending = ending.removesuffix(f" ({meaning})")
        return f"; it failed: {ending}" if "(" in ending else f" (it failed: {ending})"
    if unit.active == "inactive" and unit.since is not None:
        return f" (since {_clock(unit.since, now)})"
    return f" (the unit is {text})"


def _stream_name(arn: str) -> str:
    return arn.rsplit("/", 1)[-1]


def _region_of(arn: str, default: str) -> str:
    parts = arn.split(":")
    return parts[3] if len(parts) > 3 and parts[3] else default


# The error code of botocore's text: "An error occurred (AccessDeniedException) when calling ...".
_AWS_ERROR = re.compile(r"An error occurred \((\w+)\)")


def _error_text(exc: BaseException) -> str:
    """The error in a headline: its what, with its why when short, else the AWS error code the why
    names (``(AccessDeniedException)``). An AccessDenied's why is always longer than 120
    characters, and dropping it left no reason anywhere (the 2026-12-07 output review, finding
    NEXT-1): ``_full_text`` gives --verbose's row the whole why."""
    if isinstance(exc, ReplicatorError):
        if exc.why and len(exc.why) < 120:
            return f"{exc.what} ({exc.why})"
        found = _AWS_ERROR.search(exc.why or "")
        return exc.what + (f" ({found.group(1)})" if found else "")
    return str(exc) or type(exc).__name__


def _full_text(exc: BaseException) -> str:
    """The error whole, for a --verbose row (and ``data.reads`` in --json): its what and its why on
    one line, which the row wraps at its text column."""
    if isinstance(exc, ReplicatorError) and exc.why:
        return f"{exc.what}: {' '.join(exc.why.split())}"
    return _error_text(exc)


def _invalid_text(exc: ReplicatorError, path: str) -> str:
    """``2 problems, the first mapping.exclude_tabels (config.d/90-local.yaml:2)``: the count, the
    first key and where it is set, from ``ConfigInvalid.problems`` (the 2026-12-07 output review,
    finding NEXT-4: "the configuration does not load: the configuration in <path> is invalid" said
    neither); a whole message can be four lines. Another error (not YAML, not readable): its own
    words."""
    problems = getattr(exc, "problems", None)
    if not problems:
        return exc.what
    first = problems[0]
    where = next((origin.label(Path(path).parent) for origin in first.origins if origin.kind != "default"), None)
    at = f" ({where})" if where else ""
    if len(problems) == 1:
        return f"1 problem, {first.dotted}{at}"
    return f"{count(len(problems), 'problem')}, the first {first.dotted}{at}"


def _aws_code(read: KinesisRead) -> str:
    """``AccessDenied``, ``it does not exist``: the short reason a headline gives."""
    return {"denied": "AccessDenied", "missing": "it does not exist"}.get(read.kind, read.text)


@dataclass
class _Context:
    config_path: str
    service: bool
    now: datetime
    probes: Probes
    reads: dict[str, str] = field(default_factory=dict)
    cfg: Optional[ReplicatorConfig] = None
    unit: Optional[systemd.UnitState] = None
    settings: Optional[activity.Settings] = None
    # A teardown's host part, on a host configured again since (V5): the setup lines before it are
    # the earlier fallback's, so the preparation is as on a host never prepared.
    since: Optional[datetime] = None
    # The commands in progress the target read found (TargetFacts.in_progress).
    in_progress: tuple[Any, ...] = ()

    def program(self, *words: str) -> Command:
        return program_command(self.config_path, *words)

    def command(self, *words: str) -> Command:
        """``dfr <words>`` for the service's configuration, the program with the file for another."""
        return dfr(*words) if self.service else self.program(*words)

    def rehearsal_config(self) -> Optional[str]:
        return None if self.service else self.config_path

    @property
    def host_part(self) -> str:
        """Which teardown took the host part down, after its time: ``(dfr teardown)`` for the
        service's configuration (V2-01: the host part, as against ./dfr-run teardown); another
        file's is its own (``teardown``), never dfr teardown, which is the service's (the review of
        the safety batch, W2)."""
        return "(dfr teardown)" if self.service else "(this file's own teardown)"

    def teardown(self) -> Command:
        """The host part's command: ``dfr teardown`` for the service's configuration; for another
        file the program as root with that file (``teardown_cmd.own_command``), never ``dfr
        teardown``, which takes the service's, nor the program as the service user, which teardown
        refuses (it runs as root)."""
        from .teardown_cmd import own_command

        return dfr("teardown") if self.service else own_command(self.config_path, "teardown")


def _admin_shell_run(ctx: _Context, form: str) -> Command:
    return run_command(form, ctx.rehearsal_config())


def _newest_setup(ctx: _Context) -> Optional[activity.SetupLine]:
    """The newest preparation printed on this host (exit 0), after ``ctx.since`` when it is set."""
    lines = [line for line in activity.setup_lines(ctx.settings) if line.form == "prepare" and line.exit_code == 0
             and (ctx.since is None or line.at > ctx.since)]
    return lines[-1] if lines else None


def _newest_tools(ctx: _Context) -> Optional[activity.SetupLine]:
    """The newest line that wrote the admin shell's tools (exit 0): a preparation's, or the
    tools-only block's (``activity.TOOLS_FORM``, no preparation; the review of V1-V7, F1), after
    ``ctx.since`` when it is set."""
    lines = [line for line in activity.setup_lines(ctx.settings)
             if line.form in ("prepare", activity.TOOLS_FORM) and line.exit_code == 0
             and (ctx.since is None or line.at > ctx.since)]
    return lines[-1] if lines else None


# A clone's script fetched less than this long ago may still run (other20 of the 2026-12-09 CLI
# benchmark, D42): a clone takes some tens of minutes, and the host's drop-in comes at its end.
CLONE_RUNNING = timedelta(minutes=60)


def clone_running_note(ctx: _Context) -> Optional[str]:
    """dfr alone's note before the clone when this configuration's clone script was fetched less
    than ``CLONE_RUNNING`` ago (the newest ``setup clone`` line, exit 0, of this file:
    ``activity.FOR_FILE``; after ``ctx.since``): ``the clone's script was fetched at 05:01 UTC (12m
    ago) and may still run; let it end, or if it stopped, run it again in the same admin shell``.
    None otherwise (then the state's own note). No "by": the log's user is the host's (root,
    ssm-user). No colon inside it: a wrap after one reads as the end of next:'s label."""
    wanted = None if ctx.service else os.path.abspath(ctx.config_path)
    lines = [line for line in activity.setup_lines(ctx.settings) if line.form == "clone" and line.config == wanted
             and (ctx.since is None or line.at > ctx.since)]
    if not lines or lines[-1].exit_code != 0 or not timedelta(0) <= ctx.now - lines[-1].at < CLONE_RUNNING:
        return None
    return (f"the clone's script was fetched at {when(lines[-1].at, ctx.now)} and may still run; let it end, or if "
            "it stopped, run it again in the same admin shell")


def _activity_text(ctx: _Context) -> str:
    """The activity read (--verbose): the newest preparation line, with its tools, and the
    tools-only block's line after it, if any."""
    newest = _newest_setup(ctx)
    if newest is None:
        return "no setup line" + (" since the teardown" if ctx.since is not None else "")
    text = f"setup at {_clock(newest.at, ctx.now)}" + (f", tools {newest.tools}" if newest.tools else "")
    tools = _newest_tools(ctx)
    if tools is not None and tools.form == activity.TOOLS_FORM and tools.at > newest.at:
        text += f"; tools {tools.tools or '?'} written {_clock(tools.at, ctx.now)}"
    return text


def _with_tools(ctx: _Context, answer: Next) -> Next:
    """S35: an admin-shell command after an old preparation line (tools older than this host's
    ``surface.TOOLS_VERSION``, or no ``tools N``): the tools-only block first under ``TOOLS_NOTE``,
    the command under ``then:``. The tools are the newest line's that wrote them (``_newest_tools``:
    the tools-only block's too). The version is read when it is asked, never kept from the import."""
    newest = _newest_tools(ctx) if _newest_setup(ctx) is not None else None
    if newest is None or (newest.tools or 0) >= surface.TOOLS_VERSION or not answer.commands:
        return answer
    assert ctx.cfg is not None
    instance, region = ctx.probes.place(ctx.cfg)
    return replace(answer, note=TOOLS_NOTE,
                   block=tuple(admin_shell_tools(instance, region, ctx.rehearsal_config())), commands=(),
                   then_note=answer.note, then=answer.commands)


def _not_installed(unit: Optional[systemd.UnitState]) -> bool:
    return unit is not None and unit.load == "not-found"


def _running(unit: Optional[systemd.UnitState]) -> bool:
    return unit is not None and unit.active in ("active", "activating", "reloading")


def _enabled(unit: Optional[systemd.UnitState]) -> bool:
    return unit is not None and (unit.enabled or "").startswith("enabled")


def _changed_files(ctx: _Context) -> list[str]:
    """The configuration files and the env file written after the unit started (row 18). Not the
    access script's record (``50-access.yaml``): run applies none of it (the digests leave it out),
    and the script writes it on every run, its read-only check again while run is going (F-7)."""
    unit = ctx.unit
    if unit is None or unit.since is None:
        return []
    base = Path(ctx.config_path)
    files = [base, *sorted(path for path in drop_in_dir(base).glob("*.yaml") if path.name != ACCESS_DROP_IN)]
    env = ctx.probes.env_file()
    found = []
    for path in [*files, *([env] if env is not None else [])]:
        try:
            moment = datetime.fromtimestamp(path.stat().st_mtime, timezone.utc)
        except OSError:
            continue
        if moment > unit.since:
            found.append("the env file" if env is not None and path == env else
                         str(path.relative_to(base.parent)) if path.is_relative_to(base.parent) else str(path))
    return found


def _reads_unit(ctx: _Context) -> None:
    if not ctx.service:
        ctx.reads["unit"] = "not read: the unit runs only the service's configuration"
        return
    ctx.unit = ctx.probes.unit()
    ctx.reads["unit"] = systemd.describe(ctx.unit, ctx.now) if ctx.unit is not None else "no systemd here"


def _decide(ctx: _Context) -> Next:
    """§4.2: the first state that matches."""
    path = ctx.config_path
    if not os.path.isfile(path):
        ctx.reads["configuration"] = f"{path} is not there"
        headline = f"no configuration yet: {path} is not there"
        if not ctx.service:
            return Next("not_configured", headline, note=f"write it as {REHEARSAL_SECTION} says")
        return Next("not_configured", headline,
                    note="write it from a few questions (getting started, Write the configuration)",
                    commands=(dfr("configure"),))
    try:
        cfg = ctx.probes.load(path)
    except ReplicatorError as exc:
        ctx.reads["configuration"] = f"{path} does not load: {exc.what}"
        return Next("config_invalid", f"the configuration does not load: {_invalid_text(exc, path)}",
                    note="see every problem and where it is", commands=(ctx.command("config"),))
    ctx.cfg = cfg
    ctx.settings = ctx.probes.activity()
    drop_ins = sorted(str(p) for p in drop_in_dir(path).glob("*.yaml"))
    ctx.reads["configuration"] = path + (f" and {', '.join(drop_ins)}" if drop_ins else "")
    ctx.reads["activity"] = _activity_text(ctx)

    _reads_unit(ctx)
    if ctx.service and _not_installed(ctx.unit):
        return Next("not_installed", "configured; the service is not installed: systemd has no unit "
                    f"{systemd.UNIT}", note="install it", commands=(INSTALL,))

    from .teardown_cmd import TEARDOWN_FACTS

    directory = ctx.probes.state_dir()
    try:
        facts = host_state.kept_facts_stand(directory, config_path=path)
        record = host_state.current_teardown(directory, config_path=path, settings=ctx.settings)
        marker = host_state.read_drop_marker(directory, host=cfg.target.host, port=cfg.target.effective_port,
                                             database=cfg.target.database, config_path=path)
    except ReplicatorError as exc:
        ctx.reads["state directory"] = _error_text(exc)
        return _cannot_tell(ctx, exc.what)
    except OSError as exc:           # the directory itself cannot be read (not the service user)
        ctx.reads["state directory"] = f"{directory} cannot be read: {exc.strerror or exc}"
        return _cannot_tell(ctx, f"the state directory {directory} cannot be read ({exc.strerror or exc})")
    ctx.reads["state directory"] = (", ".join(
        [*([TEARDOWN_FACTS] if facts else []),
         *([f"teardown.json (host part {_clock(record.host_done_at, ctx.now)})"] if record else []),
         *([f"state-dropped.json ({_clock(marker.dropped_at, ctx.now)})"] if marker else [])])
        or f"{directory}: no record")
    if facts:
        # Facts that name this file are its own host part's (teardown_cmd.kept_facts_json); facts
        # that name none are the service's, or of an earlier version.
        if not ctx.service and not _facts_name(directory / TEARDOWN_FACTS, path):
            return Next("teardown_unfinished", "cannot tell: a teardown stopped halfway on this host, and the "
                        "teardown is the service's configuration's", exit_code=CANNOT_TELL,
                        note="the service's configuration says what is next on this host")
        return Next("teardown_unfinished", f"a teardown stopped halfway: {directory / TEARDOWN_FACTS} is there",
                    note="finish it (it shows what is left, then asks)", commands=(ctx.teardown(),))

    clone_at = host_state.clone_drop_in_at(path)
    timeout = ctx.probes.timeout
    known: Optional[KinesisRead] = None          # the teardown's read of this configuration's stream (V5)
    if record is not None:
        kinesis = _timed(ctx, "Kinesis stream", ctx.probes.kinesis,
                         _region_of(record.kinesis_stream_arn, record.region), record.kinesis_stream_arn)
        when = _clock(record.host_done_at, ctx.now)
        canary_left = record.canary in ("unchecked", "failed")
        # A rehearsal's on the service's stream: the stream stays, and never says the AWS part is done.
        shared = record.kept_shared
        if not shared and (kinesis is None or kinesis.kind not in AWS_PART_DONE):
            # The AWS part and dfr teardown read this configuration and refuse one that does not
            # match the record: a configuration installed again (or changed) before the AWS part
            # is set back first (the review of V1-V7, F2).
            changed = _record_mismatch(cfg, record)
            if changed is not None:
                return _set_back(ctx, when, changed)
            if canary_left:
                why = "DSQL did not answer" if record.canary == "unchecked" else "a statement failed"
                return Next("teardown_aws_next", f"the host part was taken down at {when} {ctx.host_part}; it did "
                            f"not drop the DSQL canary ({why})",
                            note="check the DSQL canary again before the AWS part deletes this host's policies "
                                 "(it drops only what is left, then prints the AWS part)",
                            commands=(ctx.teardown(),))
            return _with_tools(ctx, Next("teardown_aws_next", f"the host part was taken down at {when} {ctx.host_part}",
                                         note="take the AWS part down " + GETTING_STARTED_TEARDOWN,
                                         commands=(_admin_shell_run(ctx, "teardown"),)))
        again = host_state.configured_again(path, record.host_done_at)
        if again is None and shared:
            return _shared_aws_next(ctx, cfg, record, when)
        if again is None:
            # No next: without a command (V2-10 a): the closing sentence, then (render) the
            # service's More line of a new fallback; the host part's time is in --verbose's state
            # directory row, and how the stream reads as gone in its Kinesis stream row. --json
            # keeps the note as it was.
            note = ("the DSQL canary may be left in DSQL (the host part did not drop it), for the DSQL admin role "
                    "to drop unless another replicator on the cluster still writes it; nothing else is left "
                    if canary_left else "nothing is left for the tool to do ") + GETTING_STARTED_TEARDOWN
            if canary_left:
                # Unless it is shared: up to 5 replicators on a DSQL cluster write one canary, and
                # the host part's drop keeps it then (R2-1-SHARED-CANARY-DROP). A leftover that needs
                # a person is a ! item.
                return Next("taken_down", TAKEN_DOWN, note=note, closed=True, look=("canary", CANARY_LEFT))
            return Next("taken_down", f"{TAKEN_DOWN}; {NOTHING_LEFT}", note=note, closed=True)
        # V5: both parts are done and the host was configured again since: a new fallback's
        # preparation, as on a host never prepared (the setup lines before it are the earlier
        # fallback's). The record stays for the AWS part, which reads it.
        ctx.since = record.host_done_at
        ctx.reads["configuration"] += f"; written {_clock(again, ctx.now)}, after the teardown"
        ctx.reads["activity"] = _activity_text(ctx)
        # A stream that is gone says rows 7 and 8; the service's (shared) is read again, with its CDC.
        if record.kinesis_stream_arn == cfg.source.kinesis_stream_arn and not shared:
            known = kinesis

    # The one test of every command (S15); clone_at, the drop-in's time, is for the records' age.
    no_clone = host_state.no_clone(cfg, path) is not None
    aws_read = _Read(_aws, ctx.probes, cfg) if known is None else _Read(lambda: (known, None))
    target_read = None if no_clone else _Read(ctx.probes.target, cfg)
    kinesis_read: Optional[KinesisRead]
    cdc_read: Optional[CdcRead]
    try:
        kinesis_read, cdc_read = aws_read.result(timeout)
    except _TimedOut:
        kinesis_read, cdc_read = None, None
        ctx.reads["Kinesis stream"] = ctx.reads["CDC stream"] = f"timed out after {timeout:g}s"
    except Exception as exc:  # noqa: BLE001 - a read that fails is "cannot tell"; Ctrl-C goes through
        kinesis_read = KinesisRead("error", _error_text(exc))
        cdc_read = None
        ctx.reads["Kinesis stream"], ctx.reads["CDC stream"] = kinesis_read.text, "not read"
    else:
        ctx.reads["Kinesis stream"] = kinesis_read.text
        ctx.reads["CDC stream"] = cdc_read.text if cdc_read is not None else "not read"

    aws_unknown, aws_answer = _aws_answer(ctx, cfg, kinesis_read, cdc_read, target_read)
    # Rows 7 and 8 unless the target is frozen: after a rollback replication reads no stream again,
    # and what is left of the rollback (rows 12-14) comes before creating AWS resources.
    if aws_answer is not None and not _frozen(target_read, timeout):
        return aws_answer()

    if no_clone:
        ctx.reads["target"] = "not read: no clone yet"
        # status's words for the state (V2-01: one wording per state), and what dfr read besides.
        # A clone's script fetched within the hour (other20, D42): it may still run.
        # A rehearsal's clone comes before the cut over, once the CDC stream is ACTIVE (D-UX-1).
        rehearsal = in_context(ctx.config_path)
        state = host_state.REHEARSAL_NO_CLONE_STATE if rehearsal else host_state.NO_CLONE_STATE
        action = host_state.REHEARSAL_NO_CLONE_ACTION if rehearsal else host_state.NO_CLONE_ACTION
        # The running note keeps the action's citation (the review of batch D, D-UX-11).
        running = clone_running_note(ctx)
        cited = re.search(r" \([^()]*\)$", action)
        return _with_tools(ctx, Next(
            "no_clone", f"{state}; the preparation is done" if aws_unknown is None else state,
            note=(running + (cited.group(0) if cited else "")) if running else action,
            commands=(_admin_shell_run(ctx, "clone"),)))

    assert target_read is not None
    try:
        target = target_read.result(timeout)
    except _TimedOut as exc:
        ctx.reads["target"] = f"timed out after {timeout:g}s"
        # A database that exists now (batch F, NC-31): no answer before its access is granted is the
        # access script's step, while the access record is absent or says the host did not reach it.
        access = _access_answer(ctx, cfg, exc, aws_unknown)
        if access is not None:
            return access
        return _cannot_tell(ctx, "the target does not answer "
                                 f"({cfg.target.host}:{cfg.target.effective_port}: timed out after {timeout:g}s)")
    except KeyboardInterrupt:
        raise                           # Ctrl-C is the command's (main(): interrupted), never "cannot tell"
    except BaseException as exc:  # noqa: BLE001 - a read that fails is "cannot tell"
        ctx.reads["target"] = _full_text(exc)
        access = _access_answer(ctx, cfg, exc, aws_unknown)
        if access is not None:
            return access
        return _cannot_tell(ctx, f"the target cannot be read: {_error_text(exc)}")
    ctx.reads["target"] = _target_text(target, ctx.now)
    ctx.in_progress = tuple(getattr(target, "in_progress", ()) or ())
    if target.schema_version > target.latest_version:
        # Written by a newer build (D17 of batch C): this one cannot read it, and its init and start
        # refuse it, so dfr check would only say the same; the build that wrote it is the way back.
        # The state and exit 3 as before.
        return Next("cannot_tell", f"cannot tell: _dfr_meta is at schema version {target.schema_version}, newer "
                    f"than this replicator ({target.latest_version})", note=NEWER_SCHEMA_NOTE, exit_code=CANNOT_TELL)
    answer = _after_target(ctx, cfg, target, marker, kinesis_read, clone_at)
    if aws_unknown is not None and answer.state in ("not_prepared", "prepared", "stopped"):
        return _cannot_tell(ctx, aws_unknown)
    return answer


def _aws_answer(ctx: _Context, cfg: ReplicatorConfig, kinesis_read: Optional[KinesisRead],
                cdc_read: Optional[CdcRead],
                target_read: Optional[_Read]) -> tuple[Optional[str], Optional[Callable[[], Next]]]:
    """Rows 7 and 8 from the AWS read: (why it cannot tell, None), (None, the answer), or (None,
    None) when the AWS side is there. A CDC read that failed decides nothing (only row 8 needs it)."""
    arn = cfg.source.kinesis_stream_arn
    name = _stream_name(arn)
    if kinesis_read is None:
        return f"AWS does not answer (the Kinesis stream {name}: timed out after {ctx.probes.timeout:g}s)", None
    if kinesis_read.kind in ("denied", "missing"):
        code = _aws_code(kinesis_read)
        if kinesis_read.kind == "denied" and _newest_setup(ctx) is None:
            # No preparation on this host yet, which grants that access: "(AccessDenied)" sent the
            # operator to IAM (the 2026-12-07 output review, finding NEXT-2). With a setup line it
            # is a real permission problem, and says so. status, init and check say it in the same
            # words (``missing``, after their "not yet"); how dfr knows it is not yet is --verbose's
            # (V2-01), in the Kinesis stream's row.
            if "Kinesis stream" in ctx.reads:
                ctx.reads["Kinesis stream"] += "; the preparation grants it"
            return None, lambda: _aws_missing(ctx, f"the host has no access to the Kinesis stream {name}")
        return None, lambda: _aws_missing(ctx, f"the host cannot read the Kinesis stream {name}: {code}")
    if kinesis_read.kind != "ok":
        return f"the Kinesis stream {name} cannot be read: {kinesis_read.text}", None
    if cdc_read is None or cdc_read.streams is None:
        return None, None
    streams = cdc_read.streams
    if not streams:
        return None, lambda: _aws_missing(
            ctx, f"no CDC stream of cluster {cfg.source.cluster_id} delivers to the Kinesis stream {name}")
    if not [s for s in streams if s.status not in NOT_DELIVERING]:
        bad = next((s for s in streams if s.status == "FAILED"), streams[-1])
        return None, lambda: _cdc_not_active(ctx, bad, target_read)
    return None, None


def _aws(probes: Probes, cfg: ReplicatorConfig) -> tuple[KinesisRead, Optional[CdcRead]]:
    """The AWS thread: the Kinesis stream, then (when it is there) the CDC streams. A CDC read that
    raises is a CDC stream not read, never the Kinesis stream's failure."""
    arn = cfg.source.kinesis_stream_arn
    kinesis = probes.kinesis(_region_of(arn, cfg.source.effective_region), arn)
    if kinesis.kind != "ok":
        return kinesis, None
    try:
        return kinesis, probes.cdc(cfg)
    except Exception as exc:  # noqa: BLE001 - only rows 7 and 8 depend on it
        return kinesis, CdcRead(None, _error_text(exc))


def _frozen(target_read: Optional[_Read], timeout: float) -> bool:
    """The target read says frozen (it runs beside the AWS read: no wait past its own limit)."""
    if target_read is None:
        return False
    try:
        facts = target_read.result(timeout)
    except Exception:  # noqa: BLE001 - not read: rows 7 and 8 stand (Ctrl-C goes through)
        return False
    lease = getattr(facts, "lease", None)
    return lease is not None and lease.frozen_at is not None


def _timed(ctx: _Context, label: str, function: Callable[..., KinesisRead], *args: Any) -> Optional[KinesisRead]:
    try:
        found: KinesisRead = _Read(function, *args).result(ctx.probes.timeout)
    except _TimedOut:
        ctx.reads[label] = f"timed out after {ctx.probes.timeout:g}s"
        return None
    except KeyboardInterrupt:
        raise                           # Ctrl-C is the command's, as at every other read
    except BaseException as exc:  # noqa: BLE001
        ctx.reads[label] = _error_text(exc)
        return None
    ctx.reads[label] = found.text
    return found


def _access_answer(ctx: _Context, cfg: ReplicatorConfig, error: BaseException,
                   aws_unknown: Optional[str]) -> Optional[Next]:
    """The no_access state (batch F, NC-31; ``host_state.access_step``), or None: status's words, the
    preparation done when the AWS read answered, and the access script of this configuration."""
    missing = host_state.access_step(cfg, error, config_path=ctx.config_path, state_dir=ctx.probes.state_dir())
    if missing is None:
        return None
    headline = (f"{host_state.NO_ACCESS_ALONE}; the preparation is done" if aws_unknown is None
                else host_state.NO_ACCESS_STATE)
    return _with_tools(ctx, Next("no_access", headline, note=host_state.NO_ACCESS_ACTION,
                                 commands=(_admin_shell_run(ctx, "access"),), item=missing.item))


def _cannot_tell(ctx: _Context, why: str) -> Next:
    return Next("cannot_tell", f"cannot tell: {why}", note="see what the checks say",
                commands=(ctx.command("check"),),
                exit_code=CANNOT_TELL)


def _aws_missing(ctx: _Context, missing: str) -> Next:
    """Row 7: the bootstrap block when no preparation was printed on this host (the activity log
    has no ``setup`` line), else ``./dfr-run prepare``. The headline is the "not yet" state of
    status, init and check (V2-01: one wording per state; rule 11's row 7 since the 2026-12-09
    visual style v2): ``not yet: the AWS preparation is not done (<missing>)``; ``missing`` is said
    after their "not yet" too (NS1)."""
    headline = f"{host_state.NOT_YET}: {host_state.AWS_NOT_DONE} ({missing})"
    item = f"{host_state.NOT_YET}: {missing}"
    if _newest_setup(ctx) is None:
        assert ctx.cfg is not None
        instance, region = ctx.probes.place(ctx.cfg)
        return Next("aws_missing", headline, note=host_state.AWS_BLOCK_NOTE,
                    block=tuple(admin_shell_setup(instance, region, "prepare", ctx.rehearsal_config())),
                    missing=missing, item=item)
    return _with_tools(ctx, Next("aws_missing", headline, note=host_state.AWS_RUN_NOTE,
                                 commands=(_admin_shell_run(ctx, "prepare"),), missing=missing, item=item))


def _cdc_not_active(ctx: _Context, stream: CdcStreamInfo, target_read: Optional[_Read]) -> Next:
    started = False
    if target_read is not None:
        try:
            started = bool(target_read.result(ctx.probes.timeout).started)
        except Exception:  # noqa: BLE001 - only the note's citation depends on it (Ctrl-C goes through)
            started = False
    why = f" ({stream.error})" if stream.error else ""
    # The stream's 26-character id is --verbose's (V2-01): its CDC stream row, and the error's why.
    said = f"the CDC stream is {stream.status}{why}: no change reaches Kinesis"
    return _with_tools(ctx, Next(
        "cdc_not_active", said, note="create a new CDC stream" + (" (runbook, CDC stream FAILED)" if started else ""),
        commands=(_admin_shell_run(ctx, "stream"),), missing=f"the CDC stream is {stream.status}", item=said,
        aside=f"the CDC stream {stream.stream_id} is {stream.status}"))


def _target_text(target: TargetFacts, now: datetime) -> str:
    if target.schema_version == 0:
        return "_dfr_meta does not exist"
    if target.schema_version != target.latest_version:
        return f"_dfr_meta at schema version {target.schema_version} (this version needs {target.latest_version})"
    parts = [f"_dfr_meta schema version {target.schema_version}"]
    if target.init is not None:
        passed = target.init.passed_at
        parts.append("init passed" + (f" at {_clock(passed, now)}" if passed > UNKNOWN_TIME else ""))
    else:
        parts.append("no init passed")
    parts.append("replication started" if target.started else "replication not started")
    if target.lease is not None and target.lease.frozen_at is not None:
        parts.append(f"frozen at {_clock(target.lease.frozen_at, now)}")
    elif target.lease is not None and target.lease.held:
        parts.append(f"lease held by {readable_owner(target.lease.owner_id)}")
    if target.marker is not None:
        parts.append(f"unfrozen at {_clock(target.marker.unfrozen_at, now)}")
    return ", ".join(parts)


# _dfr_meta at an older schema: its migration is one way, which the note says before the question
# does (rank 14 (1) of the 2026-12-09 CLI benchmark, batch C), after the cut over day's timing
# when replication never started and no clone is configured (OLDER_CUTOVER). Newer than this
# build (dfr cannot tell its state): the build that wrote it, never dfr check or a new
# preparation, which this build's init refuses (D17).
OLDER_CUTOVER = "migrate _dfr_meta and start replication, one way: an older version cannot read it after"
OLDER_NOTE = f"{OLDER_CUTOVER} (it shows what init changes, then asks)"
REHEARSAL_OLDER_NOTE = ("migrate _dfr_meta with its init, one way: an older version cannot read it after (it shows "
                        "what init changes, then asks)")
NEWER_SCHEMA_NOTE = ("install the build that wrote it: this one is older and cannot read it (runbook, Upgrading the "
                     "replicator)")


def _not_prepared(cfg: ReplicatorConfig, target: TargetFacts) -> Optional[str]:
    """Why the target is not prepared for this configuration (row 17), or None when it is."""
    if target.schema_version == 0:
        return "_dfr_meta does not exist on it"
    if target.schema_version != target.latest_version:
        return f"_dfr_meta is at schema version {target.schema_version}; this version needs {target.latest_version}"
    if target.init is None:
        return "init has not passed on it"
    if not target.started and target.init.digests:
        sections = changed(target.init.digests, section_digests(cfg))
        if sections:
            return f"the configuration changed since init passed ({', '.join(sections)})"
    if target.identity is None:
        return "init has not recorded the stream identity"
    return None


def _frozen_headline(lease: LeaseState, now: datetime) -> str:
    assert lease.frozen_at is not None
    who = readable_owner(lease.frozen_by) if lease.frozen_by else None
    detail = ": ".join(part for part in (who, lease.frozen_reason) if part)
    return (f"frozen by rollback at {_clock(lease.frozen_at, now)}" + (f" ({detail})" if detail else "")
            + ": the target is the application's database")


def _baseline_rebuilt(cfg: ReplicatorConfig) -> bool:
    base = cfg.baseline
    return base.mode == "snapshot" and base.start == "at-timestamp" and base.cutover_at is not None


def _rebuild(ctx: _Context, cfg: ReplicatorConfig, moment: datetime) -> Command:
    """The first step of the rebuild from DSQL: the baseline from ``moment``, as dfr config set."""
    assignments = ("baseline.mode=snapshot", "baseline.start=at-timestamp", f"baseline.cutover_at={_zulu(moment)}")
    return config_set(*assignments) if ctx.service else ctx.program("config", "set", *assignments)


def _deadline(cfg: ReplicatorConfig, target: TargetFacts, kinesis: Optional[KinesisRead]) -> Optional[datetime]:
    """When the records the first start has to read can begin to expire from Kinesis."""
    from ..source.retention import CLOCK_MARGIN, Retention, stream_floor

    if target.started or target.shards_recorded or kinesis is None or kinesis.info is None:
        return None
    created = target.identity.kinesis_created_at if target.identity is not None else kinesis.info.created_at
    try:
        floor = stream_floor(created, cfg.baseline.cutover_at)
        return Retention(timedelta(hours=kinesis.info.retention_hours)).expires_at(floor) - CLOCK_MARGIN
    except (TypeError, ValueError):
        return None


def _after_target(ctx: _Context, cfg: ReplicatorConfig, target: TargetFacts, marker: Optional[host_state.DropMarker],
                  kinesis: Optional[KinesisRead], clone_at: Optional[datetime]) -> Next:
    """Rows 11–20: what the target says."""
    init = target.init
    if marker is not None and (init is None or init.passed_at <= marker.dropped_at):
        command = init_command() if _baseline_rebuilt(cfg) else _rebuild(ctx, cfg, marker.dropped_at)
        if not ctx.service and command.text == "dfr init":
            command = ctx.program("init")
        step = "the next step" if _baseline_rebuilt(cfg) else "this is the first step"
        return Next("dropped", f"the replication state of this target was dropped at "
                    f"{_clock(marker.dropped_at, ctx.now)} ({marker.by}, dfr admin state drop); dfr start does not "
                    "prepare it again",
                    note=f"rebuild it from DSQL; {step} {RETURN_SECTION}", commands=(command,))
    lease = target.lease
    if lease is not None and lease.frozen_at is not None:
        unfinished = target.unfinished_apply
        if unfinished is not None:
            left = unfinished.left
            what = (f"{len(left)} step{'s' if len(left) != 1 else ''} {'are' if len(left) != 1 else 'is'} left "
                    f"({', '.join(left)})" if left else "the steps after the freeze did not all run")
            return Next("rollback_unfinished", f"the rollback of {_clock(unfinished.started_at, ctx.now)} did not "
                        "finish: the "
                        f"target is frozen and {what}", note="finish it (it shows what is left, then asks)",
                        commands=(ctx.command("rollback"),))
        headline = _frozen_headline(lease, ctx.now)
        if not ctx.service:
            # Nothing to run: a closing sentence on the headline, no next: (V2-10 a).
            return Next("frozen", f"{headline}; nothing to run", note="nothing to run: the target is frozen",
                        closed=True)
        if _enabled(ctx.unit):
            return Next("frozen_enabled", headline, note="keep run off at boot", commands=(stop_command(disable=True),))
        return Next("frozen", headline, note="when the application runs on the target and the fallback is no longer "
                    "needed, take it down (it shows what it removes, then asks)", commands=(dfr("teardown"),))
    if target.marker is not None:
        return _return_to_dsql(ctx, cfg, target)
    unprepared = _not_prepared(cfg, target)
    if unprepared is not None:
        if clone_at is not None and cfg.baseline.cutover_at is not None:
            headline = (f"the clone is in the configuration (cutover_at {_utc(cfg.baseline.cutover_at, seconds=True)});"
                        " the target is not prepared yet")
        else:
            headline = f"the target is not prepared yet: {unprepared}"
        older = 0 < target.schema_version < target.latest_version
        if not ctx.service:
            return Next("not_prepared", headline, note=REHEARSAL_OLDER_NOTE if older else
                        "prepare it (it shows what init changes, then asks)", commands=(ctx.program("init"),))
        # An older _dfr_meta's migration is one way (OLDER_NOTE); a target that never started
        # replication and has no clone keeps the cut over day's timing with it (batch C's review,
        # C-REV-1: a _dfr_meta made earlier by an older build's init, or by a DBA's setup ddl).
        if target.started:
            note = OLDER_NOTE if older else ("prepare it again and start replication (it shows what init changes, "
                                             "then asks)")
        elif clone_at is not None:
            note = OLDER_NOTE if older else "prepare it and start replication (it shows what it changes, then asks)"
        elif getattr(cfg.target, "existing", None):
            # A database that exists now (NC-34): what its owner must change first, read-only;
            # then the start, which shows what init changes on it and asks for its name.
            existing = cfg.target.existing
            when = f"once nothing replicates from {existing} into DSQL"
            if older:
                note = f"{when}, {OLDER_CUTOVER} (it shows what init changes and asks)"
                return Next("not_prepared", headline, note=note, commands=(dfr("start"),))
            return Next("not_prepared", headline, note=f"see now what {existing}'s owner must change (read-only)",
                        commands=(dfr("check"),), then_note=f"{when}, start replication (it shows what init changes "
                        f"on {existing}, then asks)", then=(dfr("start"),))
        else:
            step = OLDER_CUTOVER if older else "prepare it and start replication"
            note = (f"on the cut over day, once the migration's replication has stopped, {step} (it shows what init "
                    "changes and asks)")
        return Next("not_prepared", headline, note=note, commands=(dfr("start"),))
    unit = ctx.unit
    held = lease is not None and lease.held
    if ctx.service and _running(unit):
        assert unit is not None
        running = _running_headline(ctx, unit, lease)
        files = _changed_files(ctx)
        if files:
            return Next("config_changed", f"{running}; the configuration changed since it started "
                        f"({', '.join(files)})", note="apply it (it checks, shows what it changes, then restarts run)",
                        commands=(dfr("start"),))
        return Next("running", running, note="to see how it is doing", commands=(dfr("status"),))
    if held:
        running = _running_headline(ctx, None, lease)
        if ctx.service:
            return Next("running", running, note="to see how it is doing", commands=(dfr("status"),))
        return Next("running", running, note="to follow it", commands=(ctx.program("status", "--watch"),))
    assert init is not None
    passed = f" (init passed at {_clock(init.passed_at, ctx.now)})" if init.passed_at > UNKNOWN_TIME else ""
    if not target.started:
        headline = f"prepared{passed}; replication not started"
        if not ctx.service:
            return Next("prepared", headline, note="run it in a terminal (it asks first; the systemd unit runs only "
                        "the service's configuration)", commands=(ctx.program("run"),))
        deadline = _deadline(cfg, target, kinesis)
        note = (f"start replication before {_clock(deadline, ctx.now)} (in {_left_text(deadline - ctx.now)})"
                if deadline is not None else "start replication (it checks, then asks)")
        return Next("prepared", headline, note=note, commands=(dfr("start"),))
    stopped = "replication started earlier and is stopped now"
    if ctx.service and unit is not None:
        stopped += _stopped_how(unit, ctx.now)
    if not ctx.service:
        return Next("stopped", stopped, note="run it in a terminal (it asks first; the systemd unit runs only the "
                    "service's configuration)", commands=(ctx.program("run"),))
    if ctx.probes.sentinel(cfg, ctx.probes.state_dir()):
        return Next("stopped", f"{stopped}; restarts are stopped after repeated crashes",
                    note="start it (it clears the restart stop after showing why)", commands=(dfr("start"),))
    return Next("stopped", stopped, note="start it (it checks first)", commands=(dfr("start"),))


def _running_headline(ctx: _Context, unit: Optional[systemd.UnitState], lease: Optional[LeaseState]) -> str:
    details = []
    if unit is not None and unit.main_pid:
        details.append(f"pid {unit.main_pid}")
    if unit is not None and unit.since is not None:
        details.append(f"since {_clock(unit.since, ctx.now)}")
    if not details and lease is not None and lease.held:
        details.append(readable_owner(lease.owner_id))
    return "replication is running" + (f" ({', '.join(details)})" if details else "")


def _return_to_dsql(ctx: _Context, cfg: ReplicatorConfig, target: TargetFacts) -> Next:
    """Row 15: the first step of ``return_to_dsql_steps()`` not done yet."""
    marker = target.marker
    assert marker is not None
    unfrozen = marker.unfrozen_at
    steps = return_to_dsql_steps(unfrozen_at=_zulu(unfrozen))
    init_after = target.init is not None and target.init.passed_at > unfrozen
    running = _running(ctx.unit) or (target.lease is not None and target.lease.held)
    if not _baseline_rebuilt(cfg):
        number, command = 1, _rebuild(ctx, cfg, unfrozen)
    elif not init_after:
        number, command = 2, steps[1] if ctx.service else ctx.program("init")
    elif not running:
        number, command = 3, steps[2] if ctx.service else ctx.program("run")
    else:
        number, command = 4, steps[3] if ctx.service else ctx.program("admin", "resync", "--all")
    return Next("return_to_dsql", f"replication was unfrozen at {_clock(unfrozen, ctx.now)} after a rollback; the "
                "tables are "
                "not loaded from DSQL again yet", note=f"return to DSQL {RETURN_SECTION}; step {number} of "
                f"{len(steps)}, which asks first", commands=(command,))


# ----------------------------------------------------------------------------- before the clone, for other commands


def _command_probes(aws: Any, timeout: float) -> Probes:
    """The reads of rows 7 and 8 through a command's own AWS client (``Services.aws``); None: not
    there (a stand-in without one), which reads as an error: cannot tell."""
    def kinesis(region: str, arn: str) -> KinesisRead:
        if aws is None:
            raise ReplicatorError("no AWS client to read the Kinesis stream with")
        return read_kinesis(region, arn, aws)

    def cdc(cfg: ReplicatorConfig) -> CdcRead:
        if aws is None:
            raise ReplicatorError("no AWS client to read the CDC streams with")
        return read_cdc(cfg, aws)

    def unread(*_: Any) -> Any:
        raise AssertionError("not read before the clone")

    return Probes(load=unread, unit=lambda: None, state_dir=_state_dir, activity=lambda: activity.current,
                  kinesis=kinesis, cdc=cdc, target=unread, sentinel=lambda cfg, directory: False,
                  place=lambda cfg: _place(cfg), env_file=lambda: None, timeout=timeout)


def _alone(ctx: _Context) -> Command:
    """``dfr`` alone, or the program with a rehearsal's file (§4: it names the program then)."""
    return host_state.alone(None if ctx.service else ctx.config_path)


def _record_mismatch(cfg: ReplicatorConfig, record: Any) -> Optional[str]:
    """What the configuration names otherwise than the teardown's record, as the AWS part refuses
    it (``setup_forms._of_this_configuration``), with the record's value first; None when it
    matches."""
    from .setup_forms import _of_this_configuration

    try:
        _of_this_configuration(cfg, record)
    except ReplicatorError as exc:
        return (exc.why or exc.what).replace("it names ", "the record names ", 1).replace(
            "; this configuration ", "; the configuration ", 1).replace("; the configuration now ",
                                                                         "; the configuration ", 1)
    return None


def _facts_name(path: Path, config_path: str) -> bool:
    """The kept facts at ``path`` name ``config_path`` (``config``: another file's host part
    writes it, ``teardown_cmd.kept_facts_json``); False when they name none, or cannot be read."""
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return False
    return isinstance(document, dict) and document.get("config") == os.path.abspath(config_path)


def _set_back(ctx: _Context, when: str, changed: str) -> Next:
    """Row 5 for a configuration that no longer matches the teardown's record (``changed``): the
    AWS part and dfr teardown read it and refuse it, so it is set back first (the review of
    V1-V7, F2)."""
    return _with_tools(ctx, Next(
        "teardown_aws_next", f"the host part was taken down at {when} {ctx.host_part} with another "
        f"configuration: {changed}",
        note="set the configuration back as it was (the AWS part reads it), then take the AWS part "
             "down " + GETTING_STARTED_TEARDOWN,
        commands=(_admin_shell_run(ctx, "teardown"),)))


def _shared_aws_next(ctx: _Context, cfg: ReplicatorConfig, record: Any, when: str) -> Next:
    """Row 5 for a rehearsal's host part on the service's Kinesis stream (``kept_shared``): its AWS
    part deletes only the clone and its security group, which the host cannot read (its role has
    no RDS or EC2 read), and the stream it reads stays, the service's. So the next step is the AWS
    part, then the rehearsal's files (the runbook's rehearsal step 7), until the file is written
    again (V5). A configuration changed since the host part is set back first, as for any record."""
    changed = _record_mismatch(cfg, record)
    if changed is not None:
        return _set_back(ctx, when, changed)
    files = f"{os.path.basename(ctx.config_path)} and {drop_in_dir(ctx.config_path).name}/"
    return _with_tools(ctx, Next(
        "teardown_aws_next", f"the host part was taken down at {when} {ctx.host_part}",
        note=f"take the AWS part down (only the clone and its security group: the service uses the rest), then "
             f"delete {files} {REHEARSAL_SECTION}",
        commands=(_admin_shell_run(ctx, "teardown"),)))


def _aws_part_done(ctx: _Context, record: Any) -> Optional[KinesisRead]:
    """The read of a teardown's Kinesis stream (``record``'s) when it says the AWS part is done
    (the stream gone: rows 5, 6); None when it does not, or does not answer in time."""
    arn = record.kinesis_stream_arn
    try:
        found: KinesisRead = _Read(ctx.probes.kinesis, _region_of(arn, record.region), arn).result(ctx.probes.timeout)
    except Exception:  # noqa: BLE001 - not read: dfr says what is left of the teardown (Ctrl-C goes through)
        return None
    return found if found.kind in AWS_PART_DONE else None


# dfr's row 7 or 8 -> the "not yet" error's own why (status prints it under the state).
_WHYS = {"aws_missing": host_state.AWS_NOT_DONE_WHY, "cdc_not_active": host_state.CDC_NOT_ACTIVE_WHY}


def preparation_step(missing: host_state.NotYet, cfg: ReplicatorConfig, *, aws: Any = None,
                     state_dir: Optional[Path] = None, timeout: float = TIMEOUT,
                     now: Optional[datetime] = None) -> host_state.NotYet:
    """Before the clone, for status, init, check, ``run --check`` and ``run --dry-run``
    (``host_state.before_clone``; the 2026-12-07 output review, finding NS1), and before the access
    to a database that exists now (``host_state.before_access``, batch F): dfr's rows 7 and 8
    from one AWS read through ``aws`` (the command's ``Services.aws``), in a thread of its own
    capped at ``timeout``. The target is never opened.

    - The AWS side is there: ``missing`` (the clone's script), after the tools-only block when
      the admin shell's tools are old, as dfr says it (S35, ``host_state.with_tools``).
    - It is not (AccessDenied, a stream that does not exist, no CDC stream delivering to it, a CDC
      stream FAILED or deleted): dfr's answer as a "not yet" error (``host_state.preparation_missing``),
      the bootstrap block included when no preparation was printed on this host.
    - The read did not answer in time or failed: ``missing`` with dfr itself as the next step
      (``host_state.see_next_step``). A teardown's record stands (dfr's rows 4-6 come first):
      the same, in neutral words (``teardown=True``). Unless (V5) its AWS part is done (its
      Kinesis stream gone, read first) and the host was configured again since
      (``host_state.configured_again``): the preparation then, as on a host never prepared. A
      rehearsal's record on the service's stream (``kept_shared``), whose stream stays: the file
      configured again alone (the runbook's rehearsal step 7 deletes it after the AWS part).

    Ctrl-C while it waits is the command's: ``KeyboardInterrupt`` goes through (main() says
    ``stopped (Ctrl-C): nothing changed (it only reads)``, exit 130), never a read that cannot tell."""
    path = str(missing.config_path) if missing.config_path is not None else host_state.HOST_CONFIG
    service = os.path.abspath(path) == host_state.HOST_CONFIG
    ctx = _Context(config_path=path, service=service, now=now or datetime.now(timezone.utc),
                   probes=_command_probes(aws, timeout))
    ctx.cfg, ctx.settings = cfg, activity.current
    try:
        directory = Path(state_dir) if state_dir is not None else _state_dir()
        facts = host_state.kept_facts_stand(directory, config_path=path)
        record = None if facts else host_state.current_teardown(directory, config_path=path, settings=ctx.settings)
    except (ReplicatorError, OSError):
        facts, record = True, None      # a record that cannot be read: dfr says what it is
    known: Optional[KinesisRead] = None
    if record is not None:
        again = host_state.configured_again(path, record.host_done_at) is not None
        if record.kept_shared:
            # A rehearsal's on the service's stream, which stays: the file written again is the sign.
            if not again:
                return host_state.see_next_step(missing, _alone(ctx), teardown=True)
        else:
            done = _aws_part_done(ctx, record) if again else None
            if done is None:
                return host_state.see_next_step(missing, _alone(ctx), teardown=True)
            known = done if record.kinesis_stream_arn == cfg.source.kinesis_stream_arn else None
        ctx.since = record.host_done_at
    if facts:
        return host_state.see_next_step(missing, _alone(ctx), teardown=True)
    kinesis_read: Optional[KinesisRead]
    cdc_read: Optional[CdcRead]
    try:
        kinesis_read, cdc_read = (known, None) if known is not None else _Read(_aws, ctx.probes, cfg).result(timeout)
    except _TimedOut:
        kinesis_read, cdc_read = None, None
    except Exception as exc:  # noqa: BLE001 - a read that fails is "cannot tell"; Ctrl-C goes through
        kinesis_read, cdc_read = KinesisRead("error", _error_text(exc)), None
    unknown, answer = _aws_answer(ctx, cfg, kinesis_read, cdc_read, None)
    if answer is not None:
        found = answer()
        why = _WHYS.get(found.state, host_state.AWS_NOT_DONE_WHY) + (f"\n{found.aside}" if found.aside else "")
        return host_state.preparation_missing(missing, code=found.state, missing=found.missing or found.headline,
                                              item=found.item or found.headline, why=why,
                                              note=found.note, commands=found.commands, block=found.block,
                                              then_note=found.then_note, then=found.then)
    if unknown is not None:
        return host_state.see_next_step(missing, _alone(ctx))
    tools = _with_tools(ctx, Next(missing.code, missing.what, note=missing.action, commands=missing.commands))
    if tools.block:
        return host_state.with_tools(missing, note=tools.note or "", block=tools.block)
    return missing


# ----------------------------------------------------------------------------- the screen


def in_progress_lines(entries: Sequence[Any], now: datetime, *, color: bool = False) -> list[str]:
    """The commands in progress under the headline (STYLE rule 31), laid out as the ``!`` look
    item: ``  · in progress  dfr rollback by alice since 10:04 UTC, at its questions; a rollback,
    resync or teardown is refused until it ends``; a row whose process ended without taking it
    away, for ``operation.LEFT_OVER`` after its start, ``  ! left over    …`` (the JSON keeps it
    after that). The labels are padded to one width, as status's are (batch B's review, B-UX-14)."""
    lines: list[str] = []
    width = cells("in progress")
    for entry in entries:
        if not entry.shown(now):
            continue
        mark, label = ("!", "left over") if entry.stale else ("·", "in progress")
        lines += [marked(line, color=color) for line in prose_lines(
            entry.text(now, refusing=not entry.stale), indent=0, hang=4 + width + 2, width=WIDTH,
            lead=f"  {mark} {padded(label, width)}  ")]
    return lines


def let_it_finish(ctx: _Context, answer: Next) -> Next:
    """A step that a command in progress would refuse (``operation.blocking``: a rollback, a resync
    or a teardown while one of the lock matrix's holds its lock) waits for it (batch B's review,
    B-UX-1): ``next:`` is the refusal's way out (``operation.way_out``: answer it or let it finish)
    with ``dfr status``, and the step itself follows under ``then:`` once it has finished. The
    headline and the exit code stay; the in-progress line above names who holds it."""
    from ..meta import operation

    if answer.closed or answer.block or answer.then or not ctx.in_progress:
        return answer
    found = next((entry for entry in (operation.blocking(command, ctx.in_progress) for command in answer.commands)
                  if entry is not None), None)
    if found is None:
        return answer
    return replace(answer, note=operation.way_out(found), commands=(ctx.command("status"),),
                   then_note=f"once it has finished, {answer.note}" if answer.note else "once it has finished",
                   then=answer.commands)


def render(answer: Next, *, config_path: str, service: bool, verbose: bool, reads: Mapping[str, str],
           color: bool = False, in_progress: Sequence[Any] = (), now: Optional[datetime] = None) -> str:
    """dfr alone's screen: the title (``--verbose``, or a rehearsal's file), the headline, a ``!``
    item for a leftover that needs a person (``Next.look``), the reads (``--verbose``), then one
    blank line and the step (``output.next_lines``: its block one to copy, bold with ``color``; R-A
    and R-D of the 2026-12-08 output batch). A step with nothing to run (``Next.closed``) is said by
    the headline: no ``next:`` (V2-10 a); the service's taken_down ends with ``NEW_FALLBACK_MORE`` as
    a dim ``More:`` line (re-test P-3). The title is every command's (``output.title_lines``,
    V2-09) without a command: ``dfr 0.1.0: <path>`` (never ``next:``, the step's label: NEXT-5);
    the configuration's row names its files relative to the title's directory (V2-07).

    A step that runs in the admin shell and shows no block ends with ``new_shell_more``'s dim
    ``More:`` line (benchmark rank 7 (c), batch C): ``dfr setup tools`` for an admin shell whose
    ~/dfr-setup is not the one the tools were written in. Not a ``·`` item under ``next:``, whose
    lines at indent 4 are commands; none with a block (the tools-only block writes the tools, the
    bootstrap block too), none for a closed step. ``--json`` is unchanged (``to_json``)."""
    lines: list[str] = []
    if verbose or not service:
        lines += title_lines(None, config_path, color=color, width=WIDTH)
    headline = prose_lines(answer.headline, indent=0, hang=0, width=WIDTH, clauses=True)
    # Only the state's lead is painted (V2-01): not yet:, no configuration yet:, taken down: bold,
    # cannot tell: bold red; a headline without one of them stays plain.
    lines += [lead(headline[0], color=color, phrases=False), *headline[1:]]
    if answer.look is not None:
        label, text = answer.look
        lines += [marked(line, color=color) for line in prose_lines(
            text, indent=0, hang=4 + cells(label) + 2, width=WIDTH, lead=f"  ! {label}  ")]
    lines += in_progress_lines(in_progress, now or datetime.now(timezone.utc), color=color)
    if verbose and reads:
        label_width = max(cells(label) for label in reads)
        lines.append("")
        for label, value in sorted(reads.items(), key=lambda item: READS.index(item[0])):
            if label == "configuration":
                value = _relative(value, config_path)
            lines += prose_lines(value, indent=0, hang=label_width + 4, width=WIDTH,
                                 lead=f"  {padded(label, label_width)}  ")
    if not answer.closed:
        lines += next_lines(answer.note, answer.commands, here="host", block=answer.block,
                            then_note=answer.then_note, then=answer.then, width=WIDTH, color=color)
        if not answer.block and any(command.where == "admin shell" for command in (*answer.commands, *answer.then)):
            lines = with_new_shell_more(lines, None if service else os.path.abspath(config_path), color=color)
    elif answer.state == "taken_down" and answer.look is None and service:
        lines += ["", *(quiet(line, color=color) for line in prose_lines(NEW_FALLBACK_MORE, indent=0, hang=6,
                                                                          width=WIDTH))]
    return "\n".join(cited(line, color=color) for line in apart(lines))


def with_new_shell_more(lines: Sequence[str], config: Optional[str], *, color: bool = False) -> list[str]:
    """``lines`` with ``runnable.new_shell_more`` after them as a section of its own (V2-04): a blank
    line before it, none after a closing copy marker, which separates already (as ``report``'s
    More line); wrapped at a hang of 6 within 76 and dim, as every More line (V2-11). ``config``: a
    rehearsal's file, None for the service's. dfr alone's screen and the host part's done screen
    (``teardown_cmd._done_screen``)."""
    last = lines[-1].split("\n")[-1] if lines else ""
    more = [quiet(line, color=color) for line in prose_lines(new_shell_more(config), indent=0, hang=6, width=WIDTH)]
    return [*lines, *([] if not last.strip() or is_copy_marker(last) else [""]), *more]


def _relative(value: str, config_path: str) -> str:
    """The configuration's row with its files named relative to the title's directory (V2-07):
    ``config.yaml and config.d/90-local.yaml``; the title above it names the whole path."""
    directory = os.path.dirname(os.path.abspath(config_path))
    return value.replace(directory + os.sep, "") if directory != os.sep else value


def _command_json(command: Command) -> dict[str, Any]:
    return {"text": shown(command.text), "where": command.where, **({"confirmed": True} if command.confirmed else {})}


def to_json(answer: Next, *, config_path: str, reads: Mapping[str, str],
            in_progress: Sequence[Any] = ()) -> dict[str, Any]:
    header = json_header(command="next", config=config_path, exit_code=answer.exit_code)
    exit_code = header.pop("exit_code")
    document: dict[str, Any] = {**header, "ok": answer.exit_code == 0, "exit_code": exit_code,
                                "verdict": answer.headline,
                                "next": {"note": answer.note, "commands": [_command_json(c) for c in answer.commands],
                                         **({"lines": list(answer.block), "where": "admin shell"}
                                            if answer.block else {})}}
    if answer.then:
        document["then"] = {"note": answer.then_note, "commands": [_command_json(c) for c in answer.then]}
    document["data"] = {"state": answer.state, "row": ROWS[answer.state],
                        "reads": {label: reads[label] for label in READS if label in reads},
                        # The commands in progress and the rows left over (D8): only when there is one.
                        **({"in_progress": [entry.as_json() for entry in in_progress]} if in_progress else {})}
    return document


def run_next(*, config_path: str, service: bool, out: TextIO, as_json: bool = False, verbose: bool = False,
             now: Optional[datetime] = None, probes: Optional[Probes] = None, color: bool = False) -> int:
    """``config_path``: the configuration the command names; ``service``: it is the service's own
    (``/etc/dsql-fallback-replicator/config.yaml``), else a rehearsal's. Prints the next step and
    returns 0, or 3 when it cannot tell (S31). Changes nothing."""
    ctx = _Context(config_path=config_path, service=service, now=now or datetime.now(timezone.utc),
                   probes=probes or default_probes())
    answer = let_it_finish(ctx, _decide(ctx))
    if answer.main:
        activity.note(f"next: {answer.main}")
    if as_json:
        out.write(json.dumps(to_json(answer, config_path=config_path, reads=ctx.reads, in_progress=ctx.in_progress),
                             indent=2) + "\n")
    else:
        out.write(render(answer, config_path=config_path, service=service, verbose=verbose, reads=ctx.reads,
                         color=color, in_progress=ctx.in_progress, now=ctx.now) + "\n")
    return answer.exit_code


__all__ = ["ADDED_STATES", "CANNOT_TELL", "CdcRead", "KinesisRead", "Next", "Probes", "ROWS", "STATES", "TargetFacts", "UnfinishedApply",
           "default_probes", "preparation_step", "read_cdc", "read_kinesis", "read_target", "render", "run_next",
           "to_json"]
