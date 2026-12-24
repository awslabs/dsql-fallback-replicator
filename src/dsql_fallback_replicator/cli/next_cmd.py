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
6. the target as the replicator's account, in another thread: ``_dfr_meta``'s schema version, the lease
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
    config_set,
    dfr,
    init_command,
    program_command,
    return_to_dsql_steps,
    run_command,
    shown,
    stop_command,
)
from ..source.aws import CdcStreamInfo, KinesisStreamInfo
from . import surface
from .output import (GLUE, GO_ON_AGAIN, apart, blocker_row, cells, count, format_duration, labelled_rows, look_row,
                     next_block, padded, prose_lines, say_details, state_line, title_lines, when)
from .report import json_header

WIDTH = 76
TIMEOUT = 5.0                                   # seconds, each read (S31)
CANNOT_TELL = 3                                 # the exit code of "cannot tell" (§2.8)
INSTALL = Command("sudo sh ~/dfr/deploy/install.sh")
# Both parts of a teardown done (row 6, canonical 1): line 1, the service's next: the move-away
# block of a new fallback (host_state.NEW_FALLBACK_NOTE, host_state.move_away_commands).
TAKEN_DOWN = "done: the fallback is taken down"
# Between the two parts (row 5, G02-teardown-aws-next, G11-04): line 1 and next:'s label, which
# the host part's done screen gives the AWS part too (G11-03: one constant, host_state's; kept
# in this namespace for its readers).
AWS_PART_STATE = "not yet: the AWS part of the teardown is not done"
AWS_PART_NOTE = host_state.AWS_PART_NOTE
# The oldest admin shell tools whose dfr-run runs this version's teardown script (G11-04, G11-05:
# old tools still work), so bare dfr between a teardown's two parts asks for no tools step then.
TEARDOWN_TOOLS = 5
# The DSQL canary the host part did not drop, once the AWS part is done: the DSQL admin role's,
# unless another replicator on the cluster still writes it (the runbook's (m) says how).
CANARY_LEFT = "the host part did not drop the DSQL canary"
CANARY_NOTE = "read what to do with the DSQL canary"
CANARY_HELP = dfr("help", "m")
# The runbook's sections bare dfr reads with dfr help (conventions §3: "read how", no citation).
REHEARSAL_HELP = dfr("help", "Rehearsal before the cut over")
UPGRADE_HELP = dfr("help", "Upgrading the replicator")
# The tools-only block's note, for dfr setup tools and its own screens (commands.py; S35). dfr
# alone says the fact instead (TOOLS_FACT, a ✗ row) over one block that writes the tools and runs
# the step (G02-no-clone-old-tools).
TOOLS_NOTE = "the tools in ~/dfr-setup are older than this host's: write them again"
TOOLS_FACT = host_state.TOOLS_FACT
# A clone's script fetched within the hour (G02-no-clone-clone-running, G05-dfr-clone-running).
CLONE_WAITING = "the clone's script may still run"
CLONE_AGAIN = "if the clone script stopped, run it again in that shell"
FETCHED_AT = "fetched at "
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
    """What ``_dfr_meta`` says, as the replicator's account reads it."""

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
        kind = _kinesis_kind(exc)
        return KinesisRead(kind, _kinesis_text(kind, exc, _stream_name(arn)))
    return KinesisRead("ok", f"{_stream_name(arn)} {info.status}, retention {info.retention_hours}h", info)


def _kinesis_text(kind: KinesisKind, exc: ReplicatorError, name: str) -> str:
    """The Kinesis stream's --verbose row by its short name (G02-aws-missing, G02-taken-down):
    ``dfr-cdc does not exist``, ``dfr-cdc: this host may not read it (AccessDeniedException)``;
    another error in its own words."""
    if kind == "missing":
        return f"{name} does not exist"
    if kind == "denied":
        found = _AWS_ERROR.search(f"{getattr(exc, 'detail', None) or ''} {exc.why or ''}")
        return f"{name}: this host may not read it ({found.group(1) if found else 'AccessDenied'})"
    return _error_text(exc)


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
    """``_dfr_meta`` as the replicator's account reads it, every read ended with a rollback. The commands
    in progress are read at any schema version: a teardown holds its lock past the drop of
    ``_dfr_meta`` (``operation.read`` reads the lock without the table)."""
    from ..meta import checkpoint, cutback_log, init_record, lease, markers, operation, schema, stream_identity
    from ..services import default_services
    from ..target.credentials import BRIEF_TRIES

    services = default_services(cfg)
    services.resolver.denied_tries = BRIEF_TRIES         # this read has TIMEOUT seconds in all
    db = services.open_target(cfg)
    try:
        version = schema.schema_version(db)
        db.rollback()
        latest = schema.latest_version()
        if version != latest:
            return TargetFacts(version, latest, in_progress=tuple(operation.read(db)))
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
    """dfr's answer: one state (§4.2), its screen (``render``) and its document (``to_json``).

    The screen (the 2026-12-18 redesign, conventions §1-3): line 1 is ``headline``, or the first of
    ``short`` (shorter forms, longest first) that fits 76 cells; then the ✗ rows (``blocks``: what
    blocks, as facts), the labelled rows (``pairs``: a stop's ``done`` and ``to do``), the ! row
    (``look``), the commands in progress; then one ``next:`` with ``label`` (else ``note``) over
    ``commands``, or the admin shell's ``block``. ``closed``: no ``next:`` (nothing for the tool
    to run). --json keeps its keys: ``verdict`` the headline, ``next.note`` the note."""

    state: str
    headline: str
    note: Optional[str] = None
    commands: tuple[Command, ...] = ()
    block: tuple[str, ...] = ()               # lines for the admin shell (the bootstrap or tools block)
    # An older caller's second step, for --json and the "not yet" errors only: never on the screen
    # (conventions §3: one next:).
    then_note: Optional[str] = None
    then: tuple[Command, ...] = ()
    exit_code: int = int(ExitCode.OK)
    # Rows 7 and 8: what is missing, for another command's "not yet" screen (preparation_step).
    missing: Optional[str] = None
    item: Optional[str] = None
    # A further line of the "not yet" error's why, for --verbose and --json only (V2-01: the CDC
    # stream's id, which the state's words leave out).
    aside: Optional[str] = None
    closed: bool = False
    # A leftover that needs a person: one ``!`` row under line 1.
    look: Optional[str] = None
    blocks: tuple[str, ...] = ()
    short: tuple[str, ...] = ()
    pairs: tuple[tuple[str, str], ...] = ()
    # next:'s label on the screen when it is not the note (the note stays --json's).
    label: Optional[str] = None
    # What the block runs at its end (the tools block's step): the "not yet" errors' commands.
    runs: tuple[Command, ...] = ()
    # The command in progress the step waits for (let_it_finish): its row is a ✗.
    holder: Any = None
    # The command in progress line 1 names (a teardown that runs, let_it_finish): no row of its own.
    # Out of the repr, which the clone-mode golden renders pin.
    named: Any = field(default=None, repr=False)

    @property
    def main(self) -> Optional[str]:
        """What the activity line names: the command (the last of several: ``dfr configure`` after
        the move-away lines), the step a block runs at its end, the admin shell's block, or
        nothing."""
        if self.then:
            return self.then[0].text
        if self.commands:
            return self.commands[-1].text
        if self.runs:
            return self.runs[-1].text           # the step the block runs at its end (old tools)
        return "the admin shell's block" if self.block else None


def _zulu(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _clock(moment: datetime, now: datetime) -> str:
    """``05:12 UTC`` today, ``2026-11-30 05:12 UTC`` another day: ``output.when`` without the age
    (STYLE rule 4; the 2026-12-07 output review, findings X10, S16, NEXT-6)."""
    return when(moment, now, ago=False)


# A time of systemd's with its seconds (``05:00:12 UTC``), and an age with them (``13m 12s ago``):
# the screens give the minute (NEXT-6; G02-running's unit row).
_SECONDS = re.compile(r"\b(\d\d:\d\d):\d\d UTC")
_AGE_SECONDS = re.compile(r"\b(\d+[mhd]) \d+s ago\)")


def _minutes(text: str) -> str:
    """systemd's words without seconds: ``active (running), pid 16941, since 03:06 UTC (13m ago)``."""
    return _AGE_SECONDS.sub(r"\1 ago)", _SECONDS.sub(r"\1 UTC", text))


def _untimed(unit: systemd.UnitState) -> bool:
    """A unit stopped of which systemd keeps no time: it forgets them at boot (and when it unloads
    a disabled unit), so ``systemd.describe``'s "never started" may be of a unit that ran."""
    return unit.load != "not-found" and unit.active == "inactive" and unit.since is None and unit.exited_at is None


def _unit_text(unit: systemd.UnitState, now: datetime) -> str:
    """The unit's --verbose row: systemd's words at the minute (``_minutes``), and only ``inactive
    (dead)`` for a unit of which systemd keeps no time (``_untimed``)."""
    if _untimed(unit):
        return f"inactive ({unit.sub or 'dead'})"
    return _minutes(systemd.describe(unit, now))


def _stopped_line(unit: Optional[systemd.UnitState], now: datetime) -> tuple[str, tuple[str, ...]]:
    """Line 1 of a stopped unit (row 20) and its shorter form: ``stopped: replication is off (since
    05:00 UTC)``, ``stopped: replication failed (exit 1 at 05:00 UTC)``. systemd's ``inactive
    (dead)``, the seconds and an exit code's meaning stay in the --verbose unit row
    (``systemd.describe``): exit 1's "a crash: systemd restarts it", said of a unit systemd left
    failed, contradicted "stopped now". A unit of which systemd keeps no time: the state alone."""
    off = "stopped: replication is off"
    if unit is None or _untimed(unit):
        return off, ()
    text = _minutes(systemd.describe(unit, now))
    if unit.active == "failed":
        ending = text.removeprefix("failed: ")
        for meaning in systemd.EXIT_MEANINGS.values():
            ending = ending.removesuffix(f" ({meaning})")
        said = f"stopped: replication failed: {ending}" if "(" in ending else f"stopped: replication failed ({ending})"
        return said, ("stopped: replication failed",)
    if unit.active == "inactive" and unit.since is not None:
        return f"{off} (since {_clock(unit.since, now)})", (off,)
    return f"{off} (the unit is {text})", (off,)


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
    # The teardown's read of this configuration's Kinesis stream, once its AWS part is done (V5).
    known: Optional[KinesisRead] = None

    def program(self, *words: str) -> Command:
        return program_command(self.config_path, *words)

    def command(self, *words: str) -> Command:
        """``dfr <words>`` for the service's configuration, the program with the file for another."""
        return dfr(*words) if self.service else self.program(*words)

    def rehearsal_config(self) -> Optional[str]:
        return None if self.service else self.config_path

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


def clone_fetched_at(ctx: _Context) -> Optional[datetime]:
    """When this configuration's clone script was fetched, when less than ``CLONE_RUNNING`` ago
    (the newest ``setup clone`` line, exit 0, of this file: ``activity.FOR_FILE``; after
    ``ctx.since``): dfr alone then says it may still run (``CLONE_WAITING``). None otherwise. No
    "by": the log's user is the host's (root, ssm-user)."""
    wanted = None if ctx.service else os.path.abspath(ctx.config_path)
    lines = [line for line in activity.setup_lines(ctx.settings) if line.form == "clone" and line.config == wanted
             and (ctx.since is None or line.at > ctx.since)]
    if not lines or lines[-1].exit_code != 0 or not timedelta(0) <= ctx.now - lines[-1].at < CLONE_RUNNING:
        return None
    return lines[-1].at


def _tools_older(ctx: _Context) -> Optional[activity.SetupLine]:
    """The newest line that wrote the admin shell's tools when they are older than this host's
    (``surface.TOOLS_VERSION``, or no ``tools N``), after a preparation; None otherwise. The version
    is read when it is asked, never kept from the import."""
    newest = _newest_tools(ctx) if _newest_setup(ctx) is not None else None
    if newest is None or (newest.tools or 0) >= surface.TOOLS_VERSION:
        return None
    return newest


def _activity_text(ctx: _Context) -> str:
    """The activity read (--verbose): the newest preparation line, with its tools, the tools-only
    block's line after it, if any, and this host's tools when they are newer (G02-no-clone-old-tools:
    ``setup at 02:45 UTC, tools 4 (this host's: 5)``)."""
    newest = _newest_setup(ctx)
    if newest is None:
        return "no setup line" + (" since the teardown" if ctx.since is not None else "")
    # A teardown's script fetched after it ends it, as version.tools_line says: the admin shell may
    # have removed ~/dfr-setup since.
    last = next((line for line in reversed(activity.setup_lines(ctx.settings)) if line.exit_code == 0
                 and line.form in ("prepare", activity.TOOLS_FORM, "teardown")
                 and (ctx.since is None or line.at > ctx.since)), None)
    if last is not None and last.form == "teardown":
        return "no setup line since the teardown"
    text = f"setup at {_clock(newest.at, ctx.now)}, tools {newest.tools or '?'}"
    tools = _newest_tools(ctx)
    if tools is not None and tools.form == activity.TOOLS_FORM and tools.at > newest.at:
        text += f"; tools {tools.tools or '?'} written {_clock(tools.at, ctx.now)}"
    if _tools_older(ctx) is not None:
        text += f" (this host's: {surface.TOOLS_VERSION})"
    return text


def _with_tools(ctx: _Context, answer: Next, form: str) -> Next:
    """S35, as the 2026-12-18 redesign says it (G02-no-clone-old-tools): an admin-shell step after
    an old preparation line (``_tools_older``) is one block that writes the tools and then runs the
    step (``runnable.admin_shell_setup`` for ``form``: its last ``if`` runs ``./dfr-run FORM``;
    the preparation's is the bootstrap block), under the step's own label, with the ✗ row
    ``TOOLS_FACT``. No ``then:``. --json: ``next.lines`` the block, ``next.note`` the step's."""
    if _tools_older(ctx) is None or not answer.commands:
        return answer
    assert ctx.cfg is not None
    instance, region = ctx.probes.place(ctx.cfg)
    return replace(answer, block=tuple(admin_shell_setup(instance, region, form, ctx.rehearsal_config())),
                   commands=(), runs=answer.commands, blocks=(*answer.blocks, TOOLS_FACT), then_note=None, then=())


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
    ctx.reads["unit"] = _unit_text(ctx.unit, ctx.now) if ctx.unit is not None else "no systemd here"


def _decide(ctx: _Context) -> Next:
    """§4.2: the first state that matches."""
    path = ctx.config_path
    if not os.path.isfile(path):
        ctx.reads["configuration"] = f"{path} is not there"
        headline = f"{host_state.NOT_YET}: the configuration is not written"
        if not ctx.service:
            return Next("not_configured", headline, note="write the rehearsal's configuration; read how",
                        commands=(REHEARSAL_HELP,))
        return Next("not_configured", headline, note="write the configuration", commands=(dfr("configure"),))
    try:
        cfg = ctx.probes.load(path)
    except ReplicatorError as exc:
        ctx.reads["configuration"] = f"{path} does not load: {exc.what}"
        invalid = _invalid_text(exc, path)
        counted = invalid.split(", the first ", 1)[0]
        shorter = [form for form in dict.fromkeys((re.sub(r" \([^()]*\)$", "", invalid), counted)) if form != invalid]
        return Next("config_invalid", f"error: the configuration does not load: {invalid}",
                    short=(*(f"error: the configuration does not load: {form}" for form in shorter),
                           "error: the configuration does not load"),
                    note="see every problem and where it is", commands=(ctx.command("config"),))
    ctx.cfg = cfg
    ctx.settings = ctx.probes.activity()
    drop_ins = sorted(str(p) for p in drop_in_dir(path).glob("*.yaml"))
    ctx.reads["configuration"] = path + (f" + {', '.join(drop_ins)}" if drop_ins else "")
    ctx.reads["activity"] = _activity_text(ctx)

    _reads_unit(ctx)
    if ctx.service and _not_installed(ctx.unit):
        return Next("not_installed", f"{host_state.NOT_YET}: the service is not installed", note="install it",
                    commands=(INSTALL,))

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
        return _cannot_tell(ctx, f"the state directory {directory} cannot be read ({exc.strerror or exc})",
                            "the state directory cannot be read")
    ctx.reads["state directory"] = (", ".join(
        [*([TEARDOWN_FACTS] if facts else []),
         *([f"teardown.json (host part {_clock(record.host_done_at, ctx.now)})"] if record else []),
         *([f"state-dropped.json ({_clock(marker.dropped_at, ctx.now)}, by {marker.by})"] if marker else [])])
        or f"{directory}: no record")
    answer = _teardown_rows(ctx, cfg, directory, facts, record)
    if answer is not None:
        if facts and answer.exit_code == 0 and host_state.no_clone(cfg, path) is None:
            _read_in_progress(ctx, cfg)
        return answer
    known = ctx.known

    clone_at = host_state.clone_drop_in_at(path)
    timeout = ctx.probes.timeout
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

    aws_unknown, aws_answer = _aws_answer(ctx, cfg, kinesis_read, cdc_read)
    # Rows 7 and 8 unless the target is frozen: after a rollback replication reads no stream again,
    # and what is left of the rollback (rows 12-14) comes before creating AWS resources.
    if aws_answer is not None and not _frozen(target_read, timeout):
        return aws_answer()

    if no_clone:
        ctx.reads["target"] = "not read: no clone yet"
        return _no_clone(ctx)

    assert target_read is not None
    try:
        target = target_read.result(timeout)
    except _TimedOut as exc:
        ctx.reads["target"] = f"timed out after {timeout:g}s"
        # A database that exists now (batch F, NC-31): no answer before its access is granted is the
        # access script's step, while the access record is absent or says the host did not reach it.
        access = _access_answer(ctx, cfg, exc)
        if access is not None:
            return access
        return _cannot_tell(ctx, "the target does not answer "
                                 f"({cfg.target.host}:{cfg.target.effective_port}: timed out after {timeout:g}s)",
                            f"the target does not answer (timed out after {timeout:g}s)")
    except KeyboardInterrupt:
        raise                           # Ctrl-C is the command's (main(): interrupted), never "cannot tell"
    except BaseException as exc:  # noqa: BLE001 - a read that fails is "cannot tell"
        ctx.reads["target"] = _full_text(exc)
        access = _access_answer(ctx, cfg, exc)
        if access is not None:
            return access
        code = _AWS_ERROR.search(f"{getattr(exc, 'detail', None) or ''} {getattr(exc, 'why', None) or ''}")
        return _cannot_tell(ctx, f"the target cannot be read: {_error_text(exc)}",
                            *([f"the target cannot be read ({code.group(1)})"] if code else []),
                            "the target cannot be read")
    ctx.reads["target"] = _target_text(target, ctx.now)
    ctx.in_progress = tuple(getattr(target, "in_progress", ()) or ())
    if target.schema_version > target.latest_version:
        # Written by a newer build (D17 of batch C): this one cannot read it, and its init and start
        # refuse it, so dfr check would only say the same; the build that wrote it is the way back.
        # The state and exit 3 as before.
        return Next("cannot_tell", f"cannot tell: _dfr_meta is at schema version {target.schema_version}, newer "
                    f"than this replicator ({target.latest_version})",
                    short=("cannot tell: _dfr_meta is newer than this replicator",),
                    note=NEWER_SCHEMA_NOTE, commands=(UPGRADE_HELP,),
                    exit_code=CANNOT_TELL)
    answer = _after_target(ctx, cfg, target, marker, kinesis_read, clone_at)
    if aws_unknown is not None and answer.state in ("not_prepared", "prepared", "stopped"):
        return _cannot_tell(ctx, *aws_unknown)
    return answer


def decide(ctx: _Context) -> Next:
    """Bare dfr's answer for ``ctx`` (§4.2, and a command in progress the step waits for:
    ``let_it_finish``), its reads in ``ctx.reads``: what configure prints after a write (G03)."""
    return let_it_finish(ctx, _decide(ctx))


def teardown_answer(ctx: _Context) -> Optional[Next]:
    """Rows 4-6 alone (G03-configure-edit-mode-taken-down): what is left of a teardown on this host
    (``teardown_unfinished``, ``teardown_aws_next``, ``taken_down``), or None when none stands, or
    both parts are done and the host was configured again since (V5). The state directory's read
    in ``ctx.reads``; one that cannot be read, or a configuration that does not load: None (bare dfr
    says what it is)."""
    path = ctx.config_path
    if ctx.cfg is None:
        try:
            ctx.cfg = ctx.probes.load(path)
        except ReplicatorError:
            return None
    if ctx.settings is None:
        ctx.settings = ctx.probes.activity()
    ctx.reads.setdefault("activity", _activity_text(ctx))
    directory = ctx.probes.state_dir()
    try:
        facts = host_state.kept_facts_stand(directory, config_path=path)
        record = host_state.current_teardown(directory, config_path=path, settings=ctx.settings)
    except (ReplicatorError, OSError):
        return None
    if record is not None:
        ctx.reads["state directory"] = f"teardown.json (host part {_clock(record.host_done_at, ctx.now)})"
    return _teardown_rows(ctx, ctx.cfg, directory, facts, record)


def _no_clone(ctx: _Context) -> Next:
    """Row 9: status's words for the state (V2-01: one wording per state); a rehearsal's clone
    comes before the cut over, once the CDC stream is ACTIVE (D-UX-1). A clone's script fetched
    within the hour (other20, D42; G02-no-clone-clone-running): it may still run, so line 1 waits
    and next: runs it again only if it stopped. Old tools: one block (``_with_tools``)."""
    rehearsal = in_context(ctx.config_path)
    state = host_state.REHEARSAL_NO_CLONE_STATE if rehearsal else host_state.NO_CLONE_STATE
    action = host_state.REHEARSAL_NO_CLONE_ACTION if rehearsal else host_state.NO_CLONE_ACTION
    fetched = clone_fetched_at(ctx)
    if fetched is not None:
        ctx.reads["activity"] += f"; the clone's script {FETCHED_AT}{_clock(fetched, ctx.now)}"
        age = format_duration(max(0, int((ctx.now - fetched).total_seconds())))
        state, action = f"waiting: {CLONE_WAITING} (fetched {age} ago)", CLONE_AGAIN
    return _with_tools(ctx, Next("no_clone", state, note=action, commands=(_admin_shell_run(ctx, "clone"),)), "clone")


def _teardown_rows(ctx: _Context, cfg: ReplicatorConfig, directory: Path, facts: bool, record: Any) -> Optional[Next]:
    """Rows 4-6, what is left of a teardown, or None (then rows 7 onwards). A teardown whose both
    parts are done and a host configured again since (V5) gives None and sets ``ctx.since`` and
    ``ctx.known`` (the teardown's read of this configuration's stream)."""
    from .teardown_cmd import TEARDOWN_FACTS

    path = ctx.config_path
    if facts:
        # Facts that name this file are its own host part's (teardown_cmd.kept_facts_json); facts
        # that name none are the service's, or of an earlier version.
        if not ctx.service and not _facts_name(directory / TEARDOWN_FACTS, path):
            return Next("teardown_unfinished", "cannot tell: a teardown of the service stopped halfway on this host",
                        exit_code=CANNOT_TELL, note="see what is next for the service",
                        commands=(host_state.alone(None),))
        return Next("teardown_unfinished", "stopped at the teardown's host part", note=GO_ON_AGAIN,
                    commands=(ctx.teardown(),))
    if record is None:
        return None
    kinesis = _timed(ctx, "Kinesis stream", ctx.probes.kinesis,
                     _region_of(record.kinesis_stream_arn, record.region), record.kinesis_stream_arn)
    canary_left = record.canary in ("unchecked", "failed")
    # A rehearsal's on the service's stream: the stream stays, and never says the AWS part is done.
    shared = record.kept_shared
    if not shared and (kinesis is None or kinesis.kind not in AWS_PART_DONE):
        # The AWS part and dfr teardown read this configuration and refuse one that does not match
        # the record: a configuration installed again (or changed) before the AWS part is set back
        # first (the review of V1-V7, F2).
        changed = _record_mismatch(cfg, record)
        if changed is not None:
            return _set_back(ctx, changed)
        if canary_left:
            why = "DSQL did not answer" if record.canary == "unchecked" else "a statement failed"
            return Next("teardown_aws_next", f"{host_state.NOT_YET}: the DSQL canary is not dropped ({why})",
                        short=(f"{host_state.NOT_YET}: the DSQL canary is not dropped",),
                        note="drop the DSQL canary while this host still has access", commands=(ctx.teardown(),))
        answer = Next("teardown_aws_next", AWS_PART_STATE, note=AWS_PART_NOTE,
                      commands=(_admin_shell_run(ctx, "teardown"),))
        # Tools TEARDOWN_TOOLS or newer run this teardown script (G11-04: no tools step is
        # needed); only older ones, or none named, get the block that writes them first.
        older = _tools_older(ctx)
        if older is None or (older.tools or 0) >= TEARDOWN_TOOLS:
            return answer
        return _with_tools(ctx, answer, "teardown")
    again = host_state.configured_again(path, record.host_done_at)
    if again is None and shared:
        return _shared_aws_next(ctx, cfg, record)
    if again is None:
        return _taken_down(ctx, canary_left, record.host_done_at)
    # V5: both parts are done and the host was configured again since: a new fallback's
    # preparation, as on a host never prepared (the setup lines before it are the earlier
    # fallback's). The record stays for the AWS part, which reads it.
    ctx.since = record.host_done_at
    ctx.reads["configuration"] += f", written {_clock(again, ctx.now)}, after the teardown"
    ctx.reads["activity"] = _activity_text(ctx)
    # A stream that is gone says rows 7 and 8; the service's (shared) is read again, with its CDC.
    if record.kinesis_stream_arn == cfg.source.kinesis_stream_arn and not shared:
        ctx.known = kinesis
    return None


def _taken_down(ctx: _Context, canary_left: bool, host_done_at: datetime) -> Next:
    """Row 6 (canonical 1): ``done: the fallback is taken down``. The service's next: moves its
    files away and configures again (``host_state.move_away_commands``: dfr configure edits the
    earlier configuration until they are moved), into a directory named after the host part's
    time, so that the block is safe to paste twice; a canary left needs a person first (the
    runbook's (m): unless another replicator on the cluster still writes it,
    R2-1-SHARED-CANARY-DROP), and no block then. A rehearsal is made again under a new name:
    nothing for the tool to run."""
    if canary_left:
        return Next("taken_down", TAKEN_DOWN, look=CANARY_LEFT, note=CANARY_NOTE, commands=(CANARY_HELP,))
    if not ctx.service:
        return Next("taken_down", TAKEN_DOWN, note="nothing is left for the tool to do", closed=True)
    return Next("taken_down", TAKEN_DOWN, note=host_state.NEW_FALLBACK_NOTE,
                commands=host_state.move_away_commands(ctx.config_path, host_done_at))


def _aws_answer(ctx: _Context, cfg: ReplicatorConfig, kinesis_read: Optional[KinesisRead],
                cdc_read: Optional[CdcRead]) -> tuple[Optional[tuple[str, ...]], Optional[Callable[[], Next]]]:
    """Rows 7 and 8 from the AWS read: (why it cannot tell, in its forms longest first, None),
    (None, the answer), or (None, None) when the AWS side is there. A CDC read that failed decides
    nothing (only row 8 needs it). Each answer has its fact (G02-aws-missing-rerun) and the older
    ``missing`` (the "not yet" items of status, init and check)."""
    arn = cfg.source.kinesis_stream_arn
    name = _stream_name(arn)
    if kinesis_read is None:
        timeout = f"timed out after {ctx.probes.timeout:g}s"
        return (f"AWS does not answer (the Kinesis stream {name}: {timeout})", f"AWS does not answer ({timeout})"), None
    if kinesis_read.kind in ("denied", "missing"):
        code = _aws_code(kinesis_read)
        if kinesis_read.kind == "denied" and _newest_setup(ctx) is None:
            # No preparation on this host yet, which grants that access: "(AccessDenied)" sent the
            # operator to IAM (the 2026-12-07 output review, finding NEXT-2). How dfr knows it is
            # not yet is --verbose's (V2-01), in the Kinesis stream's row.
            if "Kinesis stream" in ctx.reads:
                ctx.reads["Kinesis stream"] += "; the preparation grants it"
            return None, lambda: _aws_missing(ctx, f"the host has no access to the Kinesis stream {name}",
                                              f"this host may not read the Kinesis stream {name}")
        fact = (f"this host may not read the Kinesis stream {name}" if kinesis_read.kind == "denied"
                else f"the Kinesis stream {name} does not exist")
        return None, lambda: _aws_missing(ctx, f"the host cannot read the Kinesis stream {name}: {code}", fact)
    if kinesis_read.kind != "ok":
        return (f"the Kinesis stream {name} cannot be read: {kinesis_read.text}",
                f"the Kinesis stream {name} cannot be read"), None
    if cdc_read is None or cdc_read.streams is None:
        return None, None
    streams = cdc_read.streams
    if not streams:
        return None, lambda: _aws_missing(
            ctx, f"no CDC stream of cluster {cfg.source.cluster_id} delivers to the Kinesis stream {name}",
            f"no CDC stream delivers to the Kinesis stream {name}")
    if not [s for s in streams if s.status not in NOT_DELIVERING]:
        bad = next((s for s in streams if s.status == "FAILED"), streams[-1])
        return None, lambda: _cdc_not_active(ctx, bad)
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


def _read_in_progress(ctx: _Context, cfg: ReplicatorConfig) -> None:
    """The commands in progress on the target, beside a host part's kept facts (row 4): a teardown
    that runs now writes them once past its question, so the facts alone cannot tell a stop from a
    run (``let_it_finish`` then says it runs). Only those that hold their lock: the stopped host
    part's own row left over adds nothing to its stop. A read that fails or does not answer in
    time finds none: the row stands, and a second dfr teardown is refused by the lock anyway."""
    try:
        target = _Read(ctx.probes.target, cfg).result(ctx.probes.timeout)
    except _TimedOut:
        ctx.reads["target"] = f"timed out after {ctx.probes.timeout:g}s"
        return
    except KeyboardInterrupt:
        raise                           # Ctrl-C is the command's, as at every other read
    except BaseException as exc:  # noqa: BLE001 - not read: the row stands
        ctx.reads["target"] = _full_text(exc)
        return
    ctx.reads["target"] = _target_text(target, ctx.now)
    ctx.in_progress = tuple(entry for entry in getattr(target, "in_progress", ()) or () if not entry.stale)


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


def _access_answer(ctx: _Context, cfg: ReplicatorConfig, error: BaseException) -> Optional[Next]:
    """The no_access state (batch F, NC-31; ``host_state.access_step``), or None: status's words and
    the access script of this configuration (old tools: one block, ``_with_tools``)."""
    missing = host_state.access_step(cfg, error, config_path=ctx.config_path, state_dir=ctx.probes.state_dir())
    if missing is None:
        return None
    return _with_tools(ctx, Next("no_access", host_state.NO_ACCESS_STATE, note=host_state.NO_ACCESS_ACTION,
                                 commands=(_admin_shell_run(ctx, "access"),), item=missing.item), "access")


def _cannot_tell(ctx: _Context, why: str, *shorter: str) -> Next:
    """``cannot tell: <why>`` (exit 3, S31), with ``shorter`` forms of the why for a line 1 that
    would pass 76 cells; the whole why stays --json's verdict and the reads' row."""
    return Next("cannot_tell", f"cannot tell: {why}", short=tuple(f"cannot tell: {form}" for form in shorter),
                note="see what the checks say", commands=(ctx.command("check"),), exit_code=CANNOT_TELL)


def _aws_missing(ctx: _Context, missing: str, fact: str) -> Next:
    """Row 7 (G02-aws-missing): with no preparation printed on this host (the activity log has no
    ``setup`` line), ``not yet: the AWS resources are not created`` and the bootstrap block; after
    one, ``not yet: the AWS preparation is not complete``, ``fact`` as its ✗ row and ``./dfr-run
    prepare`` again (old tools: the bootstrap block, ``_with_tools``). ``missing`` is the older
    words of status, init and check's "not yet" item (NS1), for them and --json."""
    item = f"{host_state.NOT_YET}: {missing}"
    if _newest_setup(ctx) is None:
        assert ctx.cfg is not None
        instance, region = ctx.probes.place(ctx.cfg)
        return Next("aws_missing", f"{host_state.NOT_YET}: {host_state.AWS_NOT_DONE}", note=host_state.AWS_BLOCK_NOTE,
                    block=tuple(admin_shell_setup(instance, region, "prepare", ctx.rehearsal_config())),
                    missing=missing, item=item)
    return _with_tools(ctx, Next("aws_missing", f"{host_state.NOT_YET}: {host_state.AWS_NOT_COMPLETE}",
                                 note=host_state.AWS_AGAIN_NOTE, commands=(_admin_shell_run(ctx, "prepare"),),
                                 blocks=(fact,), missing=missing, item=item), "prepare")


def _cdc_not_active(ctx: _Context, stream: CdcStreamInfo) -> Next:
    """Row 8: no CDC stream that delivers is left (FAILED, DELETING, DELETED): a new one."""
    why = f" ({stream.error})" if stream.error else ""
    # The stream's 26-character id is --verbose's (V2-01): its CDC stream row, and the error's why.
    said = f"the CDC stream is {stream.status}{why}: no change reaches Kinesis"
    return _with_tools(ctx, Next(
        "cdc_not_active", f"error: {said}", short=(*([f"error: the CDC stream is {stream.status}{why}"] if why else []),
                                                   f"error: the CDC stream is {stream.status}: no change reaches Kinesis",
                                                   f"error: the CDC stream is {stream.status}"),
        note="create a new CDC stream", commands=(_admin_shell_run(ctx, "stream"),),
        missing=f"the CDC stream is {stream.status}", item=said,
        aside=f"the CDC stream {stream.stream_id} is {stream.status}"), "stream")


def _target_text(target: TargetFacts, now: datetime) -> str:
    """The target's --verbose row: ``_dfr_meta schema version 2; init passed at 03:06 UTC; lease
    held by dfr on i-0abc (pid 16941)`` (G02-running). Line 1 says whether replication started."""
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
    lease = target.lease
    if lease is not None and lease.frozen_at is not None:
        who = readable_owner(lease.frozen_by) if lease.frozen_by else None
        parts.append(f"frozen at {_clock(lease.frozen_at, now)}" + (f" by {who}" if who else "")
                     + (f" ({lease.frozen_reason})" if lease.frozen_reason else ""))
    elif lease is not None and lease.held:
        parts.append(f"lease held by {readable_owner(lease.owner_id)}")
    if target.marker is not None:
        parts.append(f"unfrozen at {_clock(target.marker.unfrozen_at, now)}")
    return "; ".join(parts)


# _dfr_meta at an older schema: its migration is one way, which start's preview says before its
# question (rank 14 (1) of the 2026-12-09 CLI benchmark, batch C). Newer than this build (dfr
# cannot tell its state): the build that wrote it, never dfr check or a new preparation, which
# this build's init refuses (D17).
OLDER_NOTE = "migrate _dfr_meta and start replication"
NEWER_SCHEMA_NOTE = "install the build that wrote it; read how"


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


def _baseline_rebuilt(cfg: ReplicatorConfig) -> bool:
    base = cfg.baseline
    return base.mode == "snapshot" and base.start == "at-timestamp" and base.cutover_at is not None


def _rebuild(ctx: _Context, cfg: ReplicatorConfig, moment: datetime) -> Command:
    """The first step of the rebuild from DSQL: the baseline from ``moment``, as dfr config set."""
    assignments = ("baseline.mode=snapshot", "baseline.start=at-timestamp", f"baseline.cutover_at={_zulu(moment)}")
    return config_set(*assignments) if ctx.service else ctx.program("config", "set", *assignments)


def _deadline(cfg: ReplicatorConfig, target: TargetFacts, kinesis: Optional[KinesisRead]) -> Optional[datetime]:
    """When the records the first start has to read can begin to expire from Kinesis
    (``host_state.start_deadline``, which check, status, verify and the clone's end share)."""
    if target.started or target.shards_recorded or kinesis is None or kinesis.info is None:
        return None
    created = target.identity.kinesis_created_at if target.identity is not None else kinesis.info.created_at
    return host_state.start_deadline(cfg.baseline.cutover_at, created, kinesis.info.retention_hours)


def _after_target(ctx: _Context, cfg: ReplicatorConfig, target: TargetFacts, marker: Optional[host_state.DropMarker],
                  kinesis: Optional[KinesisRead], clone_at: Optional[datetime]) -> Next:
    """Rows 11–20: what the target says."""
    init = target.init
    if marker is not None and (init is None or init.passed_at <= marker.dropped_at):
        command = init_command() if _baseline_rebuilt(cfg) else _rebuild(ctx, cfg, marker.dropped_at)
        if not ctx.service and command.text == "dfr init":
            command = ctx.program("init")
        note = ("to rebuild it from DSQL, prepare it again" if _baseline_rebuilt(cfg)
                else "to rebuild it from DSQL, set the baseline first")
        return Next("dropped", "stopped: the target's replication state was dropped (dfr admin state drop)",
                    short=("stopped: the target's replication state was dropped",), note=note, commands=(command,))
    lease = target.lease
    if lease is not None and lease.frozen_at is not None:
        unfinished = target.unfinished_apply
        if unfinished is not None:
            to_do = ", ".join(unfinished.left) if unfinished.left else "the steps after the freeze"
            return Next("rollback_unfinished", "stopped at the rollback's last steps",
                        pairs=(("done", f"the freeze ({_clock(unfinished.started_at, ctx.now)})"), ("to do", to_do)),
                        note=GO_ON_AGAIN, commands=(ctx.command("rollback"),))
        headline = "done: the target is the application's database since the rollback"
        if not ctx.service:
            # Nothing to run: line 1 says it, no next: (V2-10 a).
            return Next("frozen", headline, note="nothing to run: the target is frozen", closed=True)
        if _enabled(ctx.unit):
            return Next("frozen_enabled", headline, note="keep replication off at boot",
                        commands=(stop_command(disable=True),))
        return Next("frozen", headline, note="once the fallback is no longer needed, take it down",
                    commands=(dfr("teardown"),))
    if target.marker is not None:
        return _return_to_dsql(ctx, cfg, target)
    unprepared = _not_prepared(cfg, target)
    if unprepared is not None:
        return _unprepared(ctx, cfg, target, unprepared, kinesis, clone_at)
    unit = ctx.unit
    held = lease is not None and lease.held
    if ctx.service and _running(unit):
        assert unit is not None
        files = _changed_files(ctx)
        if files:
            ctx.reads["unit"] += f"; changed since: {', '.join(files)}"
            return Next("config_changed", "running: replication is on, but not with the changed configuration",
                        note="restart replication to apply it", commands=(dfr("start"),))
        return Next("running", _running_headline(ctx, unit), note="see how it is doing", commands=(dfr("status"),))
    if held:
        if ctx.service:
            return Next("running", _running_headline(ctx, None), note="see how it is doing", commands=(dfr("status"),))
        return Next("running", _running_headline(ctx, None), note="see how it is doing",
                    commands=(ctx.program("status", "--watch"),))
    assert init is not None
    if not target.started:
        if not ctx.service:
            return Next("prepared", host_state.NOT_STARTED, note="run it in a terminal", commands=(ctx.program("run"),))
        return Next("prepared", host_state.NOT_STARTED, note=host_state.start_label(_deadline(cfg, target, kinesis)),
                    commands=(dfr("start"),))
    if not ctx.service:
        return Next("stopped", "stopped: replication is off", note="run it in a terminal",
                    commands=(ctx.program("run"),))
    if ctx.probes.sentinel(cfg, ctx.probes.state_dir()):
        return Next("stopped", "stopped: restarts are stopped after repeated crashes", note="start replication again",
                    commands=(dfr("start"),))
    headline, short = _stopped_line(unit, ctx.now)
    return Next("stopped", headline, short=short, note="start replication again", commands=(dfr("start"),))


def _unprepared(ctx: _Context, cfg: ReplicatorConfig, target: TargetFacts, why: str,
                kinesis: Optional[KinesisRead], clone_at: Optional[datetime]) -> Next:
    """Row 17: the target is not prepared for this configuration (``why``). A clone made and never
    started is the main path's (G02-clone-made-not-prepared): ``not yet: replication has not
    started``, the first start's deadline closing the label. An older ``_dfr_meta``: its migration
    with the start (one way: start's preview says so). A database that exists now (NC-34): what
    its owner must change first, read-only."""
    older = 0 < target.schema_version < target.latest_version
    plain = f"{host_state.NOT_YET}: the target is not prepared ({why})"
    short = (f"{host_state.NOT_YET}: the target is not prepared",)
    if not ctx.service:
        return Next("not_prepared", host_state.OLDER_VERSION if older else plain, short=() if older else short,
                    note=host_state.REHEARSAL_ACTION, commands=(ctx.program("init"),))
    start = (dfr("start"),)
    if target.started:
        if older:
            return Next("not_prepared", host_state.OLDER_VERSION, note=OLDER_NOTE, commands=start)
        return Next("not_prepared", plain, short=short, note="prepare it again and start replication", commands=start)
    if clone_at is not None:
        if older:
            return Next("not_prepared", host_state.OLDER_VERSION, note=OLDER_NOTE, commands=start)
        headline = host_state.NOT_STARTED if cfg.baseline.cutover_at is not None else plain
        return Next("not_prepared", headline, short=() if headline == host_state.NOT_STARTED else short,
                    note=host_state.start_label(_deadline(cfg, target, kinesis)), commands=start)
    existing = getattr(cfg.target, "existing", None)
    if existing:
        if older:
            return Next("not_prepared", host_state.OLDER_VERSION, note=host_state.START_ACTION, commands=start)
        return Next("not_prepared", host_state.NOT_STARTED, note=f"see what {existing}'s owner must change first",
                    commands=(dfr("check"),))
    return Next("not_prepared", host_state.OLDER_VERSION if older else plain, short=() if older else short,
                note=host_state.NO_CLONE_ACTION, commands=start)


def _running_headline(ctx: _Context, unit: Optional[systemd.UnitState]) -> str:
    """``running: replication is on (since 03:06 UTC)`` (G02-running); without the unit's time (a
    lease held: a terminal's run, another host's), ``running: replication is on``."""
    if unit is not None and unit.since is not None:
        return f"running: replication is on (since {_clock(unit.since, ctx.now)})"
    return "running: replication is on"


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
    return Next("return_to_dsql", f"{host_state.NOT_YET}: the tables are not loaded from DSQL again since the unfreeze",
                note=f"return to DSQL (step {number} of {len(steps)})", commands=(command,))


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


# What _set_back names when the AWS part refuses the configuration on a read this module does not
# know (it never should: test_next_step pins that the two agree): no value to name, one line.
_SOME_MISMATCH = ("configuration", None, None)


def _record_mismatch(cfg: ReplicatorConfig, record: Any) -> Optional[tuple[str, Optional[str], Optional[str]]]:
    """What the configuration names otherwise than the teardown's record, as the AWS part refuses
    it (``setup_forms._of_this_configuration`` judges): ``(what, the record's, the configuration's)``,
    the first that differs, in that function's order (the Kinesis stream, the Region, the original,
    the clone, the DSQL cluster, the database); None when it matches."""
    from .setup_forms import _of_this_configuration
    from .teardown_cmd import _clone_name

    try:
        _of_this_configuration(cfg, record)
    except ReplicatorError:
        pass
    else:
        return None
    clone = _clone_name(cfg)
    if clone is not None and clone == cfg.target.clone_of:
        clone = None                    # target.host names the original: the host part records no clone
    for what, given, own in (("Kinesis stream", record.kinesis_stream_arn, cfg.source.kinesis_stream_arn),
                             ("Region", record.region, cfg.source.effective_region),
                             ("original", record.original, cfg.target.clone_of),
                             ("clone", record.clone, clone),
                             ("DSQL cluster", record.dsql_cluster or cfg.source.cluster_id, cfg.source.cluster_id),
                             ("database", record.existing, cfg.target.existing)):
        if given != own:
            return what, given, own
    return _SOME_MISMATCH


def _facts_name(path: Path, config_path: str) -> bool:
    """The kept facts at ``path`` name ``config_path`` (``config``: another file's host part
    writes it, ``teardown_cmd.kept_facts_json``); False when they name none, or cannot be read."""
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return False
    return isinstance(document, dict) and document.get("config") == os.path.abspath(config_path)


def _set_back(ctx: _Context, changed: tuple[str, Optional[str], Optional[str]]) -> Next:
    """Row 5 for a configuration that no longer matches the teardown's record (``changed``:
    ``_record_mismatch``'s): the AWS part and dfr teardown read it and refuse it, so it is set back
    first (the review of V1-V7, F2): the fact a ✗ row of one line (conventions §2: what differs
    and the host part's value, a Kinesis stream by its name), the precondition opening next:'s
    label. Both values, whole, in the state directory's read (--verbose, the activity record)."""
    from .setup_forms import _named

    what, given, own = changed
    if (what, given, own) == _SOME_MISMATCH:
        row = "the configuration is not the one the host part took down"
    else:
        short = given
        if what == "Kinesis stream":
            short = _stream_name(given) if given else None
            if short == _stream_name(own or ""):
                short = given           # the same name in another account or Region: the ARN tells them apart
        row = f"the {what} is not the host part's ({short or 'it had none'})"
        ctx.reads["state directory"] = "; ".join(
            [*filter(None, [ctx.reads.get("state directory")]),
             f"the record names {_named(what, given)}", f"the configuration {_named(what, own)}"])
    return _with_tools(ctx, Next(
        "teardown_aws_next", AWS_PART_STATE, blocks=(row,),
        note="once it is set back, delete the AWS resources", commands=(_admin_shell_run(ctx, "teardown"),)),
        "teardown")


def _shared_aws_next(ctx: _Context, cfg: ReplicatorConfig, record: Any) -> Next:
    """Row 5 for a rehearsal's host part on the service's Kinesis stream (``kept_shared``): its AWS
    part deletes only the clone and its security group, which the host cannot read (its role has
    no RDS or EC2 read), and the stream it reads stays, the service's. So the next step is the AWS
    part, then the rehearsal's files (the runbook's rehearsal step 7: a ! row), until the file is
    written again (V5). A configuration changed since the host part is set back first, as for any
    record."""
    changed = _record_mismatch(cfg, record)
    if changed is not None:
        return _set_back(ctx, changed)
    files = f"{os.path.basename(ctx.config_path)} and {drop_in_dir(ctx.config_path).name}/"
    return _with_tools(ctx, Next(
        "teardown_aws_next", AWS_PART_STATE, look=f"once it is done, delete {files}",
        note="delete the clone and its security group", commands=(_admin_shell_run(ctx, "teardown"),)), "teardown")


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
    unknown, answer = _aws_answer(ctx, cfg, kinesis_read, cdc_read)
    if answer is not None:
        found = answer()
        why = _WHYS.get(found.state, host_state.AWS_NOT_DONE_WHY) + (f"\n{found.aside}" if found.aside else "")
        # dfr's line 1 and ✗ rows (G02-aws-missing): a CDC stream that delivers no more is a
        # preparation not complete, its state the fact (the error's own line 1 is dfr's).
        state, rows = found.headline, found.blocks
        if found.state == "cdc_not_active":
            state = f"{host_state.NOT_YET}: {host_state.AWS_NOT_COMPLETE}"
            rows = (found.missing or found.headline, *found.blocks)
        return host_state.preparation_missing(missing, code=found.state, missing=found.missing or found.headline,
                                              item=found.item or found.headline, why=why,
                                              note=found.note, commands=found.commands, block=found.block,
                                              state=state, rows=rows, runs=found.runs)
    if unknown is not None:
        return host_state.see_next_step(missing, _alone(ctx))
    form = "access" if isinstance(missing, host_state.NoAccess) else "clone"
    tools = _with_tools(ctx, Next(missing.code, missing.what, note=missing.action, commands=missing.commands), form)
    if tools.block:
        return host_state.with_tools(missing, note=tools.note or "", block=tools.block)
    return missing


# ----------------------------------------------------------------------------- the screen


def in_progress_text(entry: Any, now: datetime) -> str:
    """One command in progress as dfr's row says it (G02-running-in-progress): ``dfr teardown by
    ssm-user waits at its question (since 03:19 UTC)``, ``… is running (since …)`` past its
    question; one whose row is not written yet, ``dfr rollback is running (its details are not
    written yet)``; one left over, ``dfr teardown by carol ended without finishing (04:00 UTC)``,
    and that it may have changed something when that fits the row (--json has its phase)."""
    from ..meta import operation

    if entry.stale:
        said = entry.who() + " ended without finishing" + (f" ({_clock(entry.since, now)})" if entry.since else "")
        more = f"{said}; it may have changed something"
        changed_something = bool(entry.phase) and entry.phase not in operation.UNCHANGED
        return more if changed_something and cells(more) <= WIDTH - 4 else said
    if not entry.written:
        return f"{entry.name} is running (its details are not written yet)"
    at = f" (since {_clock(entry.since, now)})" if entry.since is not None else ""
    if entry.phase in operation.ASKING:
        return f"{entry.who()} waits {entry.phase}{at}"
    return f"{entry.who()} is running{at}"


def in_progress_lines(entries: Sequence[Any], now: datetime, *, color: bool = False, holder: Any = None) -> list[str]:
    """The commands in progress under line 1 (STYLE rule 31; conventions §2): one ``!`` row each
    (``in_progress_text``), shown while in progress or for ``operation.LEFT_OVER`` after a left
    over one's start (the JSON keeps it after that). ``holder``: the one the next step waits for
    (``let_it_finish``), a ``✗`` row: it blocks."""
    lines: list[str] = []
    for entry in entries:
        if not entry.shown(now):
            continue
        text = in_progress_text(entry, now)
        lines.append(blocker_row(text, color=color) if holder is not None and entry == holder
                     else look_row(text, color=color))
    return lines


def let_it_finish(ctx: _Context, answer: Next) -> Next:
    """A step that a command in progress would refuse (``operation.blocking``: a rollback, a resync
    or a teardown while one of the lock matrix's holds its lock) waits for it (batch B's review,
    B-UX-1): its row is a ✗ (``holder``), and ``next:`` is ``dfr status`` under the way out (one
    that waits at its question: who can answer or end it; a later phase: let it finish). The step
    itself is dfr's again once it has ended: no ``then:`` (conventions §3). Line 1 and the exit
    code stay; --json's next.note is ``operation.way_out``'s whole sentence.

    A teardown in progress holds back every step but a look at the status (G02-running-in-progress
    keeps ``dfr status`` under a teardown at its question), and past its question it is the state
    itself (``_teardown_running``): nothing else holds while it takes the fallback down."""
    from ..meta import operation

    if not ctx.in_progress:
        return answer
    running = teardown_running(ctx.in_progress)
    if running is not None:
        return _teardown_running(ctx, running)
    teardown = next((entry for entry in ctx.in_progress if entry.kind == "teardown" and not entry.stale), None)
    if answer.closed or answer.block:
        return answer
    found = next((entry for entry in (operation.blocking(command, ctx.in_progress) for command in answer.commands)
                  if entry is not None), None)
    looks = {ctx.command("status").text, ctx.command("status", "--watch").text}
    if found is None and teardown is not None and not all(command.text in looks for command in answer.commands):
        found = teardown
    if found is None:
        return answer
    if not found.written:
        label = "see where it stands"
    elif found.phase in operation.ASKING:
        label = f"once {found.by or 'whoever started it'} answers or ends it, see where it stands"
    else:
        label = LET_IT_FINISH
    return replace(answer, note=operation.way_out(found), label=label, commands=(ctx.command("status"),),
                   then_note=None, then=(), holder=found)


def _teardown_running(ctx: _Context, entry: Any) -> Next:
    """A teardown past its question, or one whose row is not written (its first moment, or past
    the drop of ``_dfr_meta``): it is taking the fallback down now, whatever the host says
    meanwhile (replication on or off, ``_dfr_meta`` there or not, its host part's kept facts), so
    line 1 says it runs and the one next step is to let it finish. A second session was told to
    start replication again in the middle of one (problem 63 of the 2026-12-19 guide run).
    --json: row 4's state (``teardown_unfinished``), exit 0, ``data.in_progress`` as ever."""
    from ..meta import operation

    said, *short = teardown_running_forms(entry, ctx.now)
    return Next("teardown_unfinished", f"waiting: {said}", short=tuple(f"waiting: {text}" for text in short),
                note=operation.FINISH_NOTE, label=LET_IT_FINISH, commands=(ctx.command("status"),), named=entry)


# The one step while a teardown takes the fallback down (bare dfr's and status's).
LET_IT_FINISH = "let it finish; see when it ends"


def teardown_running(entries: Sequence[Any]) -> Optional[Any]:
    """The teardown that takes the fallback down now (``_teardown_running``): in progress, not left
    over, and past its question or its row not written yet."""
    from ..meta import operation

    return next((entry for entry in entries
                 if entry.kind == "teardown" and not entry.stale and entry.phase not in operation.ASKING), None)


def teardown_running_forms(entry: Any, now: datetime) -> list[str]:
    """A running teardown as line 1 says it, longest first: ``dfr teardown by ssm-user is running
    (since 14:31 UTC)``, then without the time, then without who (status puts its word first)."""
    said = in_progress_text(entry, now) if entry.written else f"{entry.name} is running"
    return [said, f"{entry.who()} is running", f"{entry.name} is running"]


def _first_line(answer: Next, *, color: bool) -> str:
    """Line 1 (conventions §1): ``<lead>: <reason>`` from the headline, or the first of its shorter
    forms that fits 76 cells, else the last one cut with ``…`` (it never wraps); recorded as this
    command's line 1 (``activity.said``)."""
    lead_text, _, _ = answer.headline.partition(": ")
    forms = [text.partition(": ")[2] if ": " in text else "" for text in (answer.headline, *answer.short)
             if text.partition(": ")[0] == lead_text or ": " not in text]
    last = forms[-1] if forms else ""
    room = WIDTH - cells(f"{lead_text}: ")
    if last and cells(last) > room:
        cut = last
        while cut and cells(cut) > room - 1:
            cut = cut[:-1]
        forms.append(cut.rstrip() + "…")
    return state_line(lead_text, forms, color=color)


def render(answer: Next, *, config_path: str, service: bool, verbose: bool, reads: Mapping[str, str],
           color: bool = False, in_progress: Sequence[Any] = (), now: Optional[datetime] = None) -> str:
    """dfr alone's screen (the 2026-12-18 redesign; G02): a rehearsal's title (``output.title_lines``:
    the only sign that it judges another file), line 1 (``_first_line``), the ✗ rows
    (``Next.blocks``), the labelled rows (``Next.pairs``), the ! row (``Next.look``), the commands in
    progress; with ``verbose`` the reads (the configuration's files named relative to its
    directory, V2-07; a missing one by its whole path); then one blank line and the one ``next:``
    (``output.next_block``: the tag always printed, a block of 2 or more lines between copy
    markers, bold with ``color``). A step with nothing to run (``Next.closed``) has no ``next:``
    (V2-10 a). No citation, no ``then:``, no ``More:`` (conventions §3)."""
    lines: list[str] = []
    if not service:
        lines += title_lines(None, config_path, color=color, width=WIDTH)
    lines.append(_first_line(answer, color=color))
    lines += [blocker_row(text, color=color) for text in answer.blocks]
    lines += labelled_rows(answer.pairs, width=WIDTH)
    if answer.look is not None:
        lines.append(look_row(answer.look, color=color))
    lines += in_progress_lines([entry for entry in in_progress if entry is not answer.named],
                               now or datetime.now(timezone.utc), color=color, holder=answer.holder)
    if verbose and reads:
        label_width = max(cells(label) for label in reads)
        lines.append("")
        for label, value in sorted(reads.items(), key=lambda item: READS.index(item[0])):
            if label == "configuration" and answer.state != "not_configured":
                value = _relative(value, config_path)
            # The clone script's time reads whole on its line (G02-no-clone-clone-running).
            value = value.replace(FETCHED_AT, FETCHED_AT.replace(" ", GLUE))
            lines += prose_lines(value, indent=0, hang=label_width + 4, width=WIDTH,
                                 lead=f"  {padded(label, label_width)}  ")
    shown = next_of(answer, color=color)
    lines += ["", *shown] if shown else []
    return "\n".join(apart(lines))


def next_of(answer: Next, *, color: bool = False) -> list[str]:
    """The answer's one ``next:`` (``output.next_block``): ``Next.label`` (else its note) over its
    commands, or the admin shell's block; nothing for a closed answer. dfr alone's, and configure's
    end after a write (G03: ``decide``)."""
    if answer.closed:
        return []
    return next_block(answer.label or answer.note or "", answer.commands, block=answer.block,
                      where="admin shell" if answer.block else None, color=color, width=WIDTH)


def _relative(value: str, config_path: str) -> str:
    """The configuration's row with its files named relative to its directory (V2-07):
    ``config.yaml + config.d/90-local.yaml``."""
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
        return answer.exit_code
    shown = dict(config_path=config_path, service=service, reads=ctx.reads, in_progress=ctx.in_progress, now=ctx.now)
    screen = render(answer, verbose=verbose, color=color, **shown)
    # Bare dfr is no view (canonical 3): its record keeps the full rendering, the reads included
    # (what --verbose prints), plain; the terminal gets the screen asked for.
    full = screen if verbose and not color else render(answer, verbose=True, color=False, **shown)
    activity.show(out, screen + "\n", full=full + "\n")
    # The details line after cannot tell only (canonical 3): an invalid configuration's next:
    # (dfr config) already shows every problem and where it is, more than its record holds.
    if not verbose and answer.exit_code == CANNOT_TELL:
        say_details(out, color=color)
    return answer.exit_code


__all__ = ["ADDED_STATES", "AWS_PART_NOTE", "AWS_PART_STATE", "CANNOT_TELL", "CdcRead", "KinesisRead", "Next", "Probes",
           "ROWS", "STATES", "TAKEN_DOWN", "TargetFacts", "UnfinishedApply", "decide", "default_probes", "next_of",
           "preparation_step", "read_cdc", "read_kinesis", "read_target", "render", "run_next", "teardown_answer",
           "to_json"]
