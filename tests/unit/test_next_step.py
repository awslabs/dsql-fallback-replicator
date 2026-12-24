# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``dfr`` alone (design §4): one test per state of §4.2, for the service's configuration and a
rehearsal's; the reads' time limit; the teardown superseded by a new setup; the tools prefix (S35)."""

from __future__ import annotations

import copy
import io
import json
import os
import subprocess
import threading
from collections.abc import Iterator
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Optional, Union

import pytest
import yaml

from dsql_fallback_replicator import __version__, activity, host_state, runnable, systemd
from dsql_fallback_replicator.cli import next_cmd
from dsql_fallback_replicator.cli.next_cmd import CdcRead, KinesisRead, Probes, TargetFacts, UnfinishedApply
from dsql_fallback_replicator.cli.output import copy_marker, plain
from dsql_fallback_replicator.cli.surface import TOOLS_VERSION
from dsql_fallback_replicator.cli.teardown_cmd import TEARDOWN_FACTS, TEARDOWN_RECORD, TeardownRecord, record_json
from dsql_fallback_replicator.cli.teardown_cmd import from_json as teardown_from_json
from dsql_fallback_replicator.config.digest import section_digests
from dsql_fallback_replicator.config.loader import load_config
from dsql_fallback_replicator.config.model import ReplicatorConfig
from dsql_fallback_replicator.errors import ReplicatorError
from dsql_fallback_replicator.meta import schema
from dsql_fallback_replicator.meta.init_record import InitRecord
from dsql_fallback_replicator.meta.lease import LeaseState
from dsql_fallback_replicator.meta.markers import ReturnToDsql
from dsql_fallback_replicator.meta.stream_identity import StreamIdentity
from dsql_fallback_replicator.source.aws import CdcStreamInfo, KinesisStreamInfo

from .conftest import KINESIS_ARN, SECRET_ARN
from .runnable_checks import problems, rendered_problems

utc = timezone.utc
NOW = datetime(2026, 12, 3, 6, 0, 0, tzinfo=utc)
LATEST = schema.latest_version()
INSTANCE = "i-0abc1234def567890"
CLONE_HOST = "app-fallback.cluster-c1a2b3.ap-northeast-2.rds.amazonaws.com"
CUTOVER = datetime(2026, 12, 3, 4, 59, 0, tzinfo=utc)

CONFIG: dict[str, Any] = {
    "source": {"cluster_id": "exampleclusterid0123456789", "kinesis_stream_arn": KINESIS_ARN},
    "target": {"engine": "aurora-postgresql", "host": "app.cluster-c1a2b3.ap-northeast-2.rds.amazonaws.com",
               "credentials": {"secret_arn": SECRET_ARN}},
}


@pytest.fixture(autouse=True)
def _no_notes() -> Iterator[None]:
    activity._notes.clear()
    yield
    activity._notes.clear()


def _unit(active: str = "inactive", *, enabled: str = "enabled", since: Optional[datetime] = None,
          load: str = "loaded", pid: Optional[int] = None) -> systemd.UnitState:
    return systemd.UnitState(load=load, active=active, sub="running" if active == "active" else "dead",
                             result="success", exit_code=None, main_pid=pid, restarts=0,
                             since=since or NOW - timedelta(hours=1), exited_at=None, enabled=enabled)


def _lease(*, held: bool = False, frozen: bool = False) -> LeaseState:
    return LeaseState(owner_id="dfr@i-0abc1234def567890:41234:1795751922" if held else None,
                      instance_id=INSTANCE if held else None, acquired_at=None, heartbeat_at=None,
                      seconds_since_heartbeat=3.0 if held else None, ttl_seconds=60, heartbeat_seq=0,
                      frozen_at=datetime(2026, 12, 4, 10, 3, tzinfo=utc) if frozen else None,
                      frozen_by="jdoe" if frozen else None,
                      frozen_reason="DSQL incident INC-1234" if frozen else None)


def _kinesis_ok() -> KinesisRead:
    info = KinesisStreamInfo(KINESIS_ARN, "ACTIVE", NOW - timedelta(days=2), 168)
    return KinesisRead("ok", "dfr-cdc ACTIVE, retention 168h", info)


def _cdc(status: str = "ACTIVE") -> CdcRead:
    stream = CdcStreamInfo("exampleclusterid0123456789", "a1b2c3d4e5f6a7b8c9d0e1f2a3", status,
                           error="the role was deleted" if status == "FAILED" else None, kinesis_arn=KINESIS_ARN)
    return CdcRead((stream,), f"{stream.stream_id} {status}")


@dataclass
class World:
    """One host: its configuration, unit, state directory, activity log and what AWS and the target say."""

    tmp: Path
    service: bool = True
    config: Optional[dict[str, Any]] = field(default_factory=lambda: copy.deepcopy(CONFIG))
    text: Optional[str] = None               # the configuration file as written (an invalid one)
    # When the configuration file was written: None, as the run writes it (the clock's time). A
    # teardown is of the fallback configured before it (re-preparing: test_reprepare_after_teardown).
    written: Optional[datetime] = None
    unit: Optional[systemd.UnitState] = field(default_factory=_unit)
    kinesis: Union[KinesisRead, str] = field(default_factory=_kinesis_ok)      # "hang": never answers
    cdc: CdcRead = field(default_factory=_cdc)
    target: Union[TargetFacts, BaseException, str, None] = None                 # None: prepared, not started
    sentinel: bool = False
    timeout: float = 5.0
    calls: list[str] = field(default_factory=list)
    release: threading.Event = field(default_factory=threading.Event)

    @property
    def path(self) -> Path:
        return self.tmp / ("config.yaml" if self.service else "rehearsal.yaml")

    @property
    def state_dir(self) -> Path:
        folder = self.tmp / "state"
        if not folder.is_dir():
            folder.mkdir()
        return folder

    @property
    def log(self) -> Path:
        return self.tmp / "activity.log"

    def cfg(self) -> ReplicatorConfig:
        return load_config(self.path, environ={})

    def write(self) -> None:
        if self.text is not None:
            self.path.write_text(self.text)
        elif self.config is not None:
            self.path.write_text(yaml.safe_dump(self.config))
        else:
            return
        if self.written is not None:
            os.utime(self.path, (self.written.timestamp(),) * 2)

    def drop_in(self, name: str, data: dict[str, Any], at: datetime) -> Path:
        folder = self.path.with_name(self.path.stem + ".d")
        folder.mkdir(exist_ok=True)
        path = folder / name
        path.write_text(yaml.safe_dump(data))
        os.utime(path, (at.timestamp(), at.timestamp()))
        return path

    def clone(self, at: datetime = NOW - timedelta(minutes=50)) -> None:
        """target.clone_of in the configuration, and the clone's drop-in written at ``at``."""
        self.clone_of()
        self.drop_in("50-clone.yaml", {"target": {"host": CLONE_HOST},
                                       "baseline": {"start": "at-timestamp",
                                                    "cutover_at": CUTOVER.isoformat()}}, at)

    def clone_of(self) -> None:
        """target.clone_of in the configuration (its host the clone's endpoint, as configure writes it)."""
        assert self.config is not None
        self.config["target"]["clone_of"] = "app"
        self.config["target"]["host"] = CLONE_HOST

    def setup_line(self, at: datetime, *, form: Optional[str] = None,
                   tools: Optional[int] = TOOLS_VERSION, shown: bool = False) -> None:
        """A dfr setup line; ``shown``: typed in a terminal, which showed the admin shell's block
        and no script (cmd_setup's note, CRIT-04)."""
        words = ["setup", *([form] if form else [])]
        result = "exit 0 · 0.4s" + (f" · tools {tools}" if tools else "") + (
            f" · {activity.SHOWN_BLOCK}" if shown else "")
        with self.log.open("a") as handle:
            handle.write(activity.line(words, result=result, now=at, user="ssm-user") + "\n")

    def teardown(self, at: datetime, canary: Optional[str] = None, *, kept_shared: bool = False) -> None:
        """The host part's record, done ``at``, on a host configured the day before (unless
        ``written`` says when). ``kept_shared``: a rehearsal's on the service's Kinesis stream, which
        names its file (``config``), as its host part writes it."""
        if self.written is None:
            self.written = at - timedelta(days=1)
        # Of this configuration, as its host part writes it: its original and clone (the AWS part,
        # and dfr alone before it, refuse another's; the review of V1-V7, F2).
        clone = original = None
        if self.config is not None:
            from dsql_fallback_replicator.cli.teardown_cmd import _clone_name

            original = self.config["target"].get("clone_of")
            clone = _clone_name(ReplicatorConfig.model_validate(self.config))
            clone = None if clone == original else clone
        record = TeardownRecord(host_done_at=at, by="jdoe", rolled_back=False, delete_clone=False,
                                clone=clone, original=original, region="ap-northeast-2",
                                kinesis_stream_arn=KINESIS_ARN, cdc_stream_id=None, instance_id=INSTANCE, role=None,
                                canary=canary, config=os.path.abspath(self.path) if kept_shared else None,
                                kept_shared=kept_shared)
        (self.state_dir / TEARDOWN_RECORD).write_text(json.dumps(record_json(record)))

    def facts_for(self, cfg: ReplicatorConfig) -> TargetFacts:
        return prepared(cfg)

    def probes(self) -> Probes:
        def kinesis(region: str, arn: str) -> KinesisRead:
            self.calls.append(f"kinesis {arn}")
            if self.kinesis == "hang":
                self.release.wait(10)
                raise ReplicatorError("released")
            assert isinstance(self.kinesis, KinesisRead)
            return self.kinesis

        def cdc(cfg: ReplicatorConfig) -> CdcRead:
            self.calls.append("cdc")
            return self.cdc

        def target(cfg: ReplicatorConfig) -> TargetFacts:
            self.calls.append("target")
            found = self.target
            if found == "hang":
                self.release.wait(10)
                raise ReplicatorError("released")
            if isinstance(found, BaseException):
                raise found
            if found is None:
                return prepared(cfg)
            assert isinstance(found, TargetFacts)
            return found

        return Probes(load=lambda path: load_config(path, environ={}), unit=lambda: self.unit,
                      state_dir=lambda: self.state_dir, activity=lambda: activity.Settings(path=str(self.log)),
                      kinesis=kinesis, cdc=cdc, target=target, sentinel=lambda cfg, directory: self.sentinel,
                      place=lambda cfg: (INSTANCE, "ap-northeast-2"), env_file=lambda: self.tmp / "env",
                      timeout=self.timeout)

    def run(self, *, verbose: bool = False, as_json: bool = False) -> tuple[int, str]:
        self.write()
        self.release = threading.Event()
        out = io.StringIO()
        try:
            code = next_cmd.run_next(config_path=str(self.path), service=self.service, out=out, as_json=as_json,
                                     verbose=verbose, now=NOW, probes=self.probes())
        finally:
            self.release.set()
        return code, out.getvalue()


def prepared(cfg: ReplicatorConfig, **changes: Any) -> TargetFacts:
    """A target that init prepared for ``cfg``, replication not started."""
    record = InitRecord(passed_at=datetime(2026, 12, 2, 3, 10, tzinfo=utc), version="0.1.0", build=None,
                        digests=section_digests(cfg))
    identity = StreamIdentity(cfg.source.cluster_id, "a1b2c3d4e5f6a7b8c9d0e1f2a3", KINESIS_ARN,
                              NOW - timedelta(days=2), cfg.target.engine)
    facts = TargetFacts(LATEST, LATEST, lease=_lease(), init=record, identity=identity)
    return replace(facts, **changes)


@pytest.fixture
def world(tmp_path: Path) -> World:
    return World(tmp_path)


def _command_lines(text: str) -> list[str]:
    """The commands of the screen's next: block, joined back from their wrapped lines; a row
    above it that wraps (at indent 4 too) is not one."""
    found: list[str] = []
    lines = text.splitlines()
    begun = False
    for number, line in enumerate(lines):
        begun = begun or line.startswith("next: ")
        if not begun or not line.startswith("    ") or line.startswith("      "):
            continue
        parts = [line]
        follow = number + 1
        while parts[-1].endswith(" \\") and follow < len(lines):
            parts.append(lines[follow])
            follow += 1
        found.append(" ".join(part.strip().removesuffix(" \\").rstrip() for part in parts))
    return found


def _check_screen(text: str) -> None:
    assert rendered_problems(text, strict_width=True, tolerate=()) == []
    assert all(len(line) <= 76 or len(line.strip().removesuffix(" \\").split()) <= 1
               for line in text.splitlines()), text


def _expect(world: World, *, state: str, first: str, command: Optional[str], code: int = 0) -> str:
    """Run dfr alone and check the state, the first line, the one command and the exit code."""
    result, text = world.run()
    assert result == code, text
    _check_screen(text)
    lines = text.splitlines()
    if world.service:
        assert lines[0].startswith(first), text
    else:
        # The title names the file, not "next:", the step's label (NEXT-5): "dfr 0.1.0: <path>"
        # (V2-09), the path alone on the next line when it does not fit.
        assert lines[0].startswith("dfr ") and lines[0].split()[1] == f"{__version__}:", text
        assert "next:" not in lines[0], text
        assert first in " ".join(lines[1:5]), text
    commands = _command_lines(text)
    if command is None:
        assert commands == [], text
    else:
        assert commands and commands[-1].endswith(command), text
    _, document = world.run(as_json=True)
    assert json.loads(document)["data"]["state"] == state
    return text


def _rehearsal_command(world: World, *words: str) -> str:
    return " ".join(["sudo -u dfr DFR_STATE_DIR=/var/lib/dsql-fallback-replicator",
                     "DFR_ENV_FILE=/etc/dsql-fallback-replicator/env",
                     "/opt/dsql-fallback-replicator/bin/dsql-fallback-replicator", str(world.path), *words])


# ----------------------------------------------------------------------------- 1. not configured


def test_not_configured(world: World) -> None:
    """G02-not-configured: a lead of the closed list, the path in --verbose's configuration row
    only (whole: the file is not there to be named relative to), no citation."""
    world.config = None
    text = _expect(world, state="not_configured", first="not yet: the configuration is not written",
                   command="dfr configure")
    assert text == "not yet: the configuration is not written\n\nnext: [host] write the configuration:\n" \
                   "    dfr configure\n", text
    assert world.calls == []
    verbose = world.run(verbose=True)[1]
    assert f"  configuration  {world.path} is not there" in " ".join(verbose.split("\n")).replace("  is", " is") \
        or f"{world.path}" in verbose, verbose
    document = json.loads(world.run(as_json=True)[1])
    assert document["verdict"] == "not yet: the configuration is not written"
    assert document["next"]["note"] == "write the configuration"


def test_not_configured_rehearsal(world: World) -> None:
    world.service, world.config = False, None
    text = _expect(world, state="not_configured", first="not yet: the configuration is not written",
                   command='dfr help "Rehearsal before the cut over"')
    assert "next: [host] write the rehearsal's configuration; read how:" in text, text
    assert "(runbook," not in text, text


# ----------------------------------------------------------------------------- 2. invalid


def test_config_invalid(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    world.text = "source: 3\n"
    _expect(world, state="config_invalid", first="error: the configuration does not load", command="dfr config")
    assert world.calls == []
    # One place to look (canonical 3): next: (dfr config) shows every problem and where it is,
    # more than the record holds, so no details: line even when the record holds the screen.
    monkeypatch.setattr(activity, "holds_detail", lambda settings=None: True)
    assert "details:" not in world.run()[1]


def test_config_invalid_names_the_count_the_first_key_and_its_file(world: World) -> None:
    """NEXT-4 (the 2026-12-07 output review): the count, the first key and where it is set, on
    line 1 when it fits (conventions §1: it never wraps; a shorter form otherwise)."""
    world.write()
    world.drop_in("90-local.yaml", {"mapping": {"exclude_tabels": ["app.audit"]}}, NOW - timedelta(minutes=5))
    text = _expect(world, state="config_invalid", first="error: the configuration does not load",
                   command="dfr config")
    # The whole reason is 89 cells: line 1 drops where it is set (conventions §1: never wraps).
    assert text.splitlines()[0] == "error: the configuration does not load: 1 problem, mapping.exclude_tabels", text
    document = json.loads(world.run(as_json=True)[1])
    assert document["verdict"] == ("error: the configuration does not load: 1 problem, mapping.exclude_tabels "
                                   "(config.d/90-local.yaml:2)")
    (world.path.with_name("config.d") / "90-local.yaml").unlink()
    world.text = "source: 3\ntarget: 4\n"
    assert world.run()[1].startswith("error: the configuration does not load: 2 problems, the first source\n")
    world.text = "source: [\n"                      # not YAML: the error's own words
    assert world.run()[1].startswith("error: the configuration does not load")


def test_config_invalid_rehearsal(world: World) -> None:
    world.service, world.text = False, "source: 3\n"
    _expect(world, state="config_invalid", first="error: the configuration does not load",
            command=_rehearsal_command(world, "config"))


# ----------------------------------------------------------------------------- 3. not installed


def test_not_installed(world: World) -> None:
    world.unit = _unit(load="not-found")
    _expect(world, state="not_installed", first="not yet: the service is not installed",
            command="sudo sh ~/dfr/deploy/install.sh")


def test_not_installed_is_skipped_for_a_rehearsal(world: World) -> None:
    world.service, world.unit = False, _unit(load="not-found")
    _expect(world, state="prepared", first=host_state.NOT_STARTED, command=_rehearsal_command(world, "run"))


# ----------------------------------------------------------------------------- 4. a teardown stopped halfway


def test_teardown_unfinished(world: World) -> None:
    """A stop (conventions §6): ``stopped at <step>``, and the way on from there."""
    (world.state_dir / TEARDOWN_FACTS).write_text("{}")
    text = _expect(world, state="teardown_unfinished", first="stopped at the teardown's host part",
                   command="dfr teardown")
    assert "next: [host] to go on from there, run it again:" in text, text
    assert "then asks" not in text, text


def test_teardown_unfinished_rehearsal_cannot_tell(world: World) -> None:
    world.service = False
    (world.state_dir / TEARDOWN_FACTS).write_text("{}")
    text = _expect(world, state="teardown_unfinished",
                   first="cannot tell: a teardown of the service stopped halfway on this host", command="dfr",
                   code=3)
    assert "next: [host] see what is next for the service:" in text, text


def _own_teardown(world: World) -> str:
    """A rehearsal's host part: the program as root with its file, as the wrapper's state
    directory and environment file give it (teardown_cmd.own_command), never dfr teardown."""
    return " ".join(["sudo DFR_STATE_DIR=/var/lib/dsql-fallback-replicator",
                     "DFR_ENV_FILE=/etc/dsql-fallback-replicator/env",
                     "/opt/dsql-fallback-replicator/bin/dsql-fallback-replicator", str(world.path), "teardown"])


def test_teardown_unfinished_of_the_rehearsal_s_own_file(world: World) -> None:
    """Facts that name the rehearsal's file are its own host part's (teardown_cmd.kept_facts_json):
    finish it with the program as root and that file, never dfr teardown (the service's), nor the
    program as the service user (teardown runs as root)."""
    world.service = False
    (world.state_dir / TEARDOWN_FACTS).write_text(json.dumps({"config": os.path.abspath(world.path)}))
    text = _expect(world, state="teardown_unfinished", first="stopped at the teardown's host part",
                   command=_own_teardown(world))
    assert "dfr teardown" not in text and "sudo -u dfr" not in text, text


# ----------------------------------------------------------------------------- 5., 6. taken down


def test_teardown_aws_part_next(world: World) -> None:
    """G02-teardown-aws-next, G11-04: line 1 and next:'s label (one constant with the host part's
    done screen); the host part's time is --verbose's state directory row."""
    world.teardown(NOW - timedelta(hours=1))
    text = _expect(world, state="teardown_aws_next", first=next_cmd.AWS_PART_STATE,
                   command="cd ~/dfr-setup && ./dfr-run teardown")
    assert text == (f"{next_cmd.AWS_PART_STATE}\n\nnext: [admin shell] {next_cmd.AWS_PART_NOTE}:\n"
                    "    cd ~/dfr-setup && ./dfr-run teardown\n"), text
    assert "teardown.json (host part 05:00 UTC)" in world.run(verbose=True)[1]
    assert "target" not in world.calls


def test_teardown_aws_part_next_rehearsal(world: World) -> None:
    world.service = False
    world.teardown(NOW - timedelta(hours=1))
    text = _expect(world, state="teardown_aws_next", first=next_cmd.AWS_PART_STATE,
                   command="cd ~/dfr-setup && ./dfr-run teardown-rehearsal")
    # Never dfr teardown, the service's, for a host part dfr teardown cannot take down (the review
    # of the safety batch, W2).
    assert "dfr teardown" not in text and "dfr teardown" not in world.run(as_json=True)[1], text


def test_teardown_aws_part_next_when_aws_is_out_of_reach(world: World) -> None:
    world.teardown(NOW - timedelta(hours=1))
    world.kinesis = KinesisRead("unreachable", "cannot read the Kinesis stream (timeout)")
    _expect(world, state="teardown_aws_next", first=next_cmd.AWS_PART_STATE,
            command="cd ~/dfr-setup && ./dfr-run teardown")


def test_a_configuration_changed_since_the_host_part_is_set_back_first(world: World) -> None:
    """The AWS part and dfr teardown refuse a configuration that does not match the teardown's
    record (the review of V1-V7, F2): the fact a ✗ row, the precondition opening next:'s label."""
    world.clone(at=NOW - timedelta(days=2))          # before the host part (a later one supersedes it)
    world.teardown(NOW - timedelta(hours=1))
    assert world.config is not None
    world.config["target"]["clone_of"] = "another"
    text = _expect(world, state="teardown_aws_next", first=next_cmd.AWS_PART_STATE,
                   command="cd ~/dfr-setup && ./dfr-run teardown")
    lines = text.splitlines()
    # One line (conventions §2): what differs and the host part's value; both values whole in
    # --verbose's state directory row (and the activity record, which keeps that rendering).
    assert lines[1] == "  ✗ the original is not the host part's (app)", text
    assert lines[2] == "", text
    assert "next: [admin shell] once it is set back, delete the AWS resources:" in text, text
    assert rendered_problems(text, strict_width=True) == [], text
    verbose = " ".join(world.run(verbose=True)[1].split())
    assert "the record names the original app; the configuration the original another" in verbose, verbose


@pytest.mark.parametrize("field, value, what", [
    ("kinesis_stream_arn", KINESIS_ARN + "-earlier", "Kinesis stream"),
    ("region", "us-east-1", "Region"),
    ("original", "another", "original"),
    ("clone", "another-fallback", "clone"),
    ("dsql_cluster", "earlierclusterid0123456789", "DSQL cluster"),
    ("existing", "shop", "database"),
])
def test_the_set_back_row_names_what_the_aws_part_refuses(world: World, field: str, value: str, what: str) -> None:
    """Bare dfr's ✗ row and the AWS part judge the same record alike: next_cmd names the field
    that differs only when setup_forms._of_this_configuration refuses it (and none when it takes
    it), so the two cannot drift apart."""
    from dsql_fallback_replicator.cli import setup_forms

    world.clone(at=NOW - timedelta(days=2))
    world.teardown(NOW - timedelta(hours=1))
    world.write()
    cfg = load_config(str(world.path), environ={})
    record = teardown_from_json(json.loads((world.state_dir / TEARDOWN_RECORD).read_text()))
    setup_forms._of_this_configuration(cfg, record)                 # this configuration's own: taken
    assert next_cmd._record_mismatch(cfg, record) is None
    other = replace(record, **{field: value})
    with pytest.raises(ReplicatorError):
        setup_forms._of_this_configuration(cfg, other)
    changed = next_cmd._record_mismatch(cfg, other)
    assert changed is not None and changed[:2] == (what, value), changed


@pytest.mark.parametrize("canary", [None, "unchecked"])
def test_a_rehearsal_s_teardown_on_the_service_s_stream(world: World, canary: Optional[str]) -> None:
    """A rehearsal's host part on the service's Kinesis stream (kept_shared): the stream is the
    service's and stays there, and the host cannot read the clone or its security group, so the
    next step is the AWS part (which deletes only those two), then the rehearsal's files (the
    runbook's rehearsal step 7, a ! row); never "taken down" from the stream, nor the canary
    first: the service's host keeps its policies, and the canary is the service's too."""
    world.service = False
    world.teardown(NOW - timedelta(hours=1), canary=canary, kept_shared=True)
    text = _expect(world, state="teardown_aws_next", first=next_cmd.AWS_PART_STATE,
                   command="cd ~/dfr-setup && ./dfr-run teardown-rehearsal")
    assert "  ! once it is done, delete rehearsal.yaml and rehearsal.d/" in text.splitlines(), text
    assert "next: [admin shell] delete the clone and its security group:" in text, text
    assert "canary" not in text and "taken down" not in text, text
    assert rendered_problems(text, strict_width=True) == [], text
    # The stream gone too (the service taken down as well) says nothing more of the rehearsal's part.
    world.kinesis = KinesisRead("missing", "dfr-cdc does not exist")
    _expect(world, state="teardown_aws_next", first=next_cmd.AWS_PART_STATE,
            command="cd ~/dfr-setup && ./dfr-run teardown-rehearsal")


def test_a_rehearsal_s_teardown_on_the_service_s_stream_ends_when_its_file_is_written_again(world: World) -> None:
    """The rehearsal's file written after the host part (step 7 deletes it after the AWS part) is
    a new rehearsal's (V5): its rows, as with no record, and the service's stream read again with
    its CDC streams (the teardown's read was not of a stream gone)."""
    world.service = False
    world.write()
    expected = world.run()
    world.calls.clear()
    world.written = NOW - timedelta(minutes=10)
    world.teardown(NOW - timedelta(hours=1), kept_shared=True)
    assert world.run() == expected
    assert world.calls == [f"kinesis {KINESIS_ARN}", f"kinesis {KINESIS_ARN}", "cdc", "target"], world.calls


def test_a_rehearsal_s_canary_left_is_checked_again_by_its_own_command(world: World) -> None:
    """The canary first, for a rehearsal on a stream of its own: the program as root with its
    file (teardown_cmd.own_command), never the program as the service user."""
    world.service = False
    world.teardown(NOW - timedelta(hours=1), canary="unchecked")
    text = _expect(world, state="teardown_aws_next", first="not yet: the DSQL canary is not dropped (DSQL did not "
                   "answer)", command=_own_teardown(world))
    assert "sudo -u dfr" not in text and "dfr teardown" not in text, text


def _move_away(world: World, named: str = "20261203-0500") -> list[str]:
    """The block for the host part at 05:00 UTC (the tests' teardown an hour before NOW)."""
    folder = world.path.with_name(world.path.stem + ".d")
    moved = "$E/config.yaml" + (" $E/config.d" if folder.is_dir() else "")
    return [f"E={world.tmp}", f"D=$E/taken-down-{named} &&", 'sudo mkdir "$D" &&',
            f'sudo mv {moved} "$D"/ &&', "dfr configure"]


@pytest.mark.parametrize("service", [True, False])
def test_taken_down(world: World, service: bool) -> None:
    """G02-taken-down (canonical 1): ``done: the fallback is taken down``; the service's next:
    moves its files away and configures again, a block of 5 lines between copy markers (each
    within 76 cells, paste-safe: no continuation), one chain that stops at its first failure,
    into a directory named after the host part's time (problem 11 of the 2026-12-19 guide run:
    safe to paste twice); a rehearsal is made again under a new name: nothing for the tool to
    run, no next:."""
    world.service = service
    world.teardown(NOW - timedelta(hours=1))
    world.kinesis = KinesisRead("missing", "dfr-cdc does not exist")
    text = _expect(world, state="taken_down", first=next_cmd.TAKEN_DOWN,
                   command="dfr configure" if service else None)
    lines = text.splitlines()
    if service:
        block = _move_away(world)
        assert lines == [next_cmd.TAKEN_DOWN, "", f"next: [host] {host_state.NEW_FALLBACK_NOTE}:",
                         copy_marker(5, indent=2), *(f"    {line}" for line in block), copy_marker(None, indent=2)], text
        assert all(line.endswith(" &&") for line in block[1:-1]) and not any(line.endswith("\\") for line in block)
    else:
        assert lines[-1] == next_cmd.TAKEN_DOWN and "next:" not in text, text
    verbose = world.run(verbose=True)[1]
    assert "teardown.json (host part 05:00 UTC)" in verbose and "dfr-cdc does not exist" in verbose, verbose
    document = json.loads(world.run(as_json=True)[1])
    assert document["verdict"] == next_cmd.TAKEN_DOWN
    if service:
        assert document["next"]["note"] == host_state.NEW_FALLBACK_NOTE
        assert [c["text"] for c in document["next"]["commands"]] == _move_away(world)
    else:
        assert document["next"] == {"note": "nothing is left for the tool to do", "commands": []}
    assert "More" not in json.dumps(document), document


def test_the_move_away_block_leaves_out_a_drop_in_directory_that_is_not_there(world: World) -> None:
    """config.d is in the mv only when it is there, so that a retry's mv cannot fail before dfr
    configure (G02-taken-down)."""
    world.teardown(NOW - timedelta(hours=1))
    world.kinesis = KinesisRead("missing", "dfr-cdc does not exist")
    text = world.run()[1]
    assert '    sudo mv $E/config.yaml "$D"/ &&' in text.splitlines(), text
    world.drop_in("90-local.yaml", {"observability": {"activity_log_verbose": True}}, NOW - timedelta(days=2))
    text = world.run()[1]
    assert '    sudo mv $E/config.yaml $E/config.d "$D"/ &&' in text.splitlines(), text
    assert host_state.move_away_block(world.path, NOW - timedelta(hours=1)) == _move_away(world)
    # Without the host part's time (a caller that has none): named after the paste's minute.
    assert host_state.move_away_block(world.path)[1] == "D=$E/taken-down-$(date -u +%Y%m%d-%H%M) &&"


@pytest.mark.parametrize("at", [NOW - timedelta(hours=1), None])
def test_the_move_away_block_is_safe_to_paste_twice(tmp_path: Path, at: Optional[datetime]) -> None:
    """Problem 11 of the 2026-12-19 guide run: pasted again from the scrollback after dfr
    configure wrote the new config.yaml, the block stops at its mkdir (the directory is there):
    the kept config.yaml is never overwritten, the new one never moved, configure not run again.
    Each line pasted with the 2 leading spaces a copy adds; sudo left out, configure a stand-in.
    Without the host part's time, both pastes in the same minute (a stand-in date)."""
    etc = tmp_path / "etc"
    (etc / "config.d").mkdir(parents=True)
    (etc / "config.yaml").write_text("old\n")
    (etc / "config.d" / "50-clone.yaml").write_text("old clone\n")
    (tmp_path / "bin").mkdir()
    (tmp_path / "bin" / "date").write_text("#!/bin/sh\necho 20261219-0838\n")
    (tmp_path / "bin" / "date").chmod(0o755)
    configure = f"{{ printf 'new\\n' > {etc}/config.yaml; echo configured; }}"
    paste = "".join(f"  {line.replace('sudo ', '').replace('dfr configure', configure)}\n"
                    for line in host_state.move_away_block(etc / "config.yaml", at))
    environ = {**os.environ, "PATH": f"{tmp_path / 'bin'}:{os.environ.get('PATH', '/usr/bin:/bin')}"}
    first, second = (subprocess.run(["bash"], input=paste, capture_output=True, text=True, check=False, env=environ)
                     for _ in range(2))
    assert (first.returncode, first.stdout) == (0, "configured\n"), first.stderr
    assert second.returncode != 0 and second.stdout == "" and "File exists" in second.stderr, second
    kept = [path for path in etc.iterdir() if path.name.startswith("taken-down-")]
    assert len(kept) == 1 and (kept[0] / "config.yaml").read_text() == "old\n"
    assert (kept[0] / "config.d" / "50-clone.yaml").read_text() == "old clone\n"
    assert (etc / "config.yaml").read_text() == "new\n" and not (etc / "config.d").exists()
    assert kept[0].name == ("taken-down-20261203-0500" if at is not None else "taken-down-20261219-0838")


@pytest.mark.parametrize("canary, why", [("unchecked", "DSQL did not answer"), ("failed", "a statement failed")])
def test_a_canary_the_host_part_did_not_drop_comes_before_the_aws_part(world: World, canary: str, why: str) -> None:
    """The host part finished without dropping the DSQL canary (F2): dfr alone gives the host part
    again, which drops it while the host still has its policies, never the AWS part, which deletes
    them (the review of 2026-12-08, R2-1); once the AWS part ran, the canary is the DSQL admin
    role's: a ! row, and the runbook's (m) under next:, no move-away block (G11-12)."""
    world.teardown(NOW - timedelta(hours=1), canary=canary)
    text = _expect(world, state="teardown_aws_next", first=f"not yet: the DSQL canary is not dropped ({why})",
                   command="dfr teardown")
    assert "next: [host] drop the DSQL canary while this host still has access:" in text, text
    assert "./dfr-run teardown" not in text
    world.kinesis = KinesisRead("missing", "dfr-cdc does not exist")
    text = _expect(world, state="taken_down", first=next_cmd.TAKEN_DOWN, command="dfr help m")
    assert text == (f"{next_cmd.TAKEN_DOWN}\n"
                    "  ! the host part did not drop the DSQL canary\n\n"
                    "next: [host] read what to do with the DSQL canary:\n"
                    "    dfr help m\n"), text
    assert rendered_problems(text, strict_width=True, tolerate=()) == [], text
    note = json.loads(world.run(as_json=True)[1])["next"]["note"]
    assert note == next_cmd.CANARY_NOTE


# ----------------------------------------------------------------------------- 7. the AWS resources missing


def _block_end() -> str:
    """The admin shell's blocks end in this line at the commands' indent (runnable's own); their
    run is inside the last if, two columns deeper (the block stops at its first failure, the
    2026-12-07 hands-on test). W: the wrong shell's or the old CLI's one line 1, said in place of
    it (canonical 2, G04)."""
    return runnable.admin_shell_setup(INSTANCE, "ap-northeast-2")[-1].strip()


BLOCK_END = _block_end()


def test_aws_missing_prints_the_bootstrap_block(world: World) -> None:
    """G02-aws-missing-bootstrap: no setup line on this host: the resources are not created, and
    the bootstrap block (runnable.admin_shell_setup) under the label configure's end gives too."""
    world.kinesis = KinesisRead("denied", "dfr-cdc: this host may not read it (AccessDeniedException)")
    text = _expect(world, state="aws_missing", first="not yet: the AWS resources are not created",
                   command=BLOCK_END)
    lines = text.splitlines()
    assert lines[:3] == ["not yet: the AWS resources are not created", "",
                         "next: [admin shell] create the AWS resources:"], text
    block = runnable.admin_shell_setup(INSTANCE, "ap-northeast-2")
    assert lines[3] == copy_marker(len(block), indent=2) and lines[4:4 + len(block)] == [f"    {b}" for b in block]
    assert "      DFR_TOOLS_ONLY=yes bash dfr-prepare.sh && ./dfr-run prepare --local" in lines
    assert "AccessDenied" not in text and "grants it" not in text
    # How dfr knows it is not yet is --verbose's (V2-01), in the Kinesis stream's row.
    verbose = " ".join(world.run(verbose=True)[1].split())
    assert "Kinesis stream dfr-cdc: this host may not read it (AccessDeniedException); the preparation grants it" \
        in verbose, verbose
    document = json.loads(world.run(as_json=True)[1])
    assert document["data"]["reads"]["Kinesis stream"].endswith("; the preparation grants it")
    assert document["verdict"] == "not yet: the AWS resources are not created"
    assert document["next"]["note"] == host_state.AWS_BLOCK_NOTE and document["next"]["lines"] == block
    # The block sets the instance, the region and W, the wrong shell's line 1 (G04), empty.
    assert f"    I={INSTANCE} R=ap-northeast-2 W=" in lines, text
    assert "cdc" not in world.calls


def test_after_a_setup_an_access_denied_is_named(world: World) -> None:
    """G02-aws-missing-rerun: with a preparation line, the denial is a fact, the ✗ row."""
    world.setup_line(NOW - timedelta(days=1))
    world.kinesis = KinesisRead("denied", "dfr-cdc: this host may not read it (AccessDeniedException)")
    text = _expect(world, state="aws_missing", first="not yet: the AWS preparation is not complete",
                   command="cd ~/dfr-setup && ./dfr-run prepare")
    assert text.splitlines()[1] == "  ✗ this host may not read the Kinesis stream dfr-cdc", text


@pytest.mark.parametrize("form", [None, "prepare", "aws"])
def test_aws_missing_after_a_setup_runs_it_again(world: World, form: Optional[str]) -> None:
    """dfr setup alone (what the admin shell sends), dfr setup prepare, and dfr setup aws (the old
    name, before the 2026-12-07 hands-on test): each is the preparation's line."""
    world.setup_line(NOW - timedelta(days=1), form=form)
    world.kinesis = KinesisRead("missing", "dfr-cdc does not exist")
    text = _expect(world, state="aws_missing", first="not yet: the AWS preparation is not complete",
                   command="cd ~/dfr-setup && ./dfr-run prepare")
    assert text == ("not yet: the AWS preparation is not complete\n"
                    "  ✗ the Kinesis stream dfr-cdc does not exist\n\n"
                    "next: [admin shell] run the preparation again:\n"
                    "    cd ~/dfr-setup && ./dfr-run prepare\n"), text


def test_aws_missing_after_a_terminal_s_dfr_setup_still_prints_the_bootstrap_block(world: World) -> None:
    """dfr setup typed in a terminal on the host shows the bootstrap block, not the script: its
    line is no preparation, so the next step is still the block, not ./dfr-run prepare (the
    2026-12-07 output review, CRIT-04)."""
    world.setup_line(NOW - timedelta(days=1), tools=None, shown=True)
    world.kinesis = KinesisRead("missing", "dfr-cdc does not exist")
    text = _expect(world, state="aws_missing", first="not yet: the AWS resources are not created",
                   command=BLOCK_END)
    assert "      DFR_TOOLS_ONLY=yes bash dfr-prepare.sh && ./dfr-run prepare --local" in text.splitlines()


def test_aws_missing_when_no_cdc_stream_delivers(world: World) -> None:
    world.setup_line(NOW - timedelta(days=1))
    world.cdc = CdcRead((), "none delivers to the Kinesis stream")
    text = _expect(world, state="aws_missing", first="not yet: the AWS preparation is not complete",
                   command="cd ~/dfr-setup && ./dfr-run prepare")
    assert text.splitlines()[1] == "  ✗ no CDC stream delivers to the Kinesis stream dfr-cdc", text
    document = json.loads(world.run(as_json=True)[1])
    assert document["data"]["reads"]["CDC stream"] == "none delivers to the Kinesis stream"


def test_aws_missing_rehearsal(world: World) -> None:
    world.service = False
    world.kinesis = KinesisRead("denied", "access denied")
    text = _expect(world, state="aws_missing", first="not yet: the AWS resources are not created", command=BLOCK_END)
    lines = text.splitlines()
    run = lines.index("      DFR_TOOLS_ONLY=yes bash dfr-prepare-rehearsal.sh && \\")
    assert lines[run + 1] == "        ./dfr-run prepare-rehearsal --local"
    world.setup_line(NOW - timedelta(days=1))
    _expect(world, state="aws_missing", first="not yet: the AWS preparation is not complete",
            command="cd ~/dfr-setup && ./dfr-run prepare-rehearsal")


def test_aws_missing_after_a_setup_with_old_tools_is_one_block(world: World) -> None:
    """With the admin shell's tools older than this host's, the preparation again is the bootstrap
    block under the same label (G02-aws-missing-rerun's code changes), both facts ✗ rows."""
    world.setup_line(NOW - timedelta(days=1), tools=TOOLS_VERSION - 1)
    world.kinesis = KinesisRead("missing", "dfr-cdc does not exist")
    text = _expect(world, state="aws_missing", first="not yet: the AWS preparation is not complete",
                   command=BLOCK_END)
    lines = text.splitlines()
    assert lines[1:3] == ["  ✗ the Kinesis stream dfr-cdc does not exist", f"  ✗ {next_cmd.TOOLS_FACT}"], text
    assert "next: [admin shell] run the preparation again:" in lines, text
    assert "      DFR_TOOLS_ONLY=yes bash dfr-prepare.sh && ./dfr-run prepare --local" in lines


# ----------------------------------------------------------------------------- 8. the CDC stream not ACTIVE


def test_a_failed_cdc_stream_prints_dfr_run_stream(world: World) -> None:
    world.cdc = _cdc("FAILED")
    text = _expect(world, state="cdc_not_active", first="error: the CDC stream is FAILED (the role was deleted)",
                   command="cd ~/dfr-setup && ./dfr-run stream")
    # Line 1 never wraps (conventions §1): what follows from it is --json's verdict.
    assert text.splitlines()[0] == "error: the CDC stream is FAILED (the role was deleted)", text
    assert json.loads(world.run(as_json=True)[1])["verdict"] == ("error: the CDC stream is FAILED (the role was "
                                                                 "deleted): no change reaches Kinesis")
    assert "next: [admin shell] create a new CDC stream:" in text, text
    # The stream's 26-character id is --verbose's (V2-01), in its CDC stream row.
    assert "a1b2c3d4e5f6a7b8c9d0e1f2a3" not in text
    assert "a1b2c3d4e5f6a7b8c9d0e1f2a3 FAILED" in world.run(verbose=True)[1]


def test_a_failed_cdc_stream_after_the_start_cites_nothing(world: World) -> None:
    """No citation under next: (conventions §3), after the start as before it."""
    world.cdc = _cdc("DELETED")
    world.target = prepared(world_cfg(world), started=True)
    text = _expect(world, state="cdc_not_active", first="error: the CDC stream is DELETED",
                   command="cd ~/dfr-setup && ./dfr-run stream")
    assert "(runbook," not in text, text


def test_a_failed_cdc_stream_rehearsal(world: World) -> None:
    world.service, world.cdc = False, _cdc("FAILED")
    _expect(world, state="cdc_not_active", first="is FAILED", command="cd ~/dfr-setup && ./dfr-run stream-rehearsal")


def world_cfg(world: World) -> ReplicatorConfig:
    world.write()
    return world.cfg()


# ----------------------------------------------------------------------------- 9. no clone yet


def test_no_clone_yet(world: World) -> None:
    """G02-no-clone: line 1 is status's words for the state (V2-01); the preparation done is
    --verbose's activity row; no citation, no More: line (G12-13)."""
    world.clone_of()
    text = _expect(world, state="no_clone", first=host_state.NO_CLONE_STATE, command="cd ~/dfr-setup && ./dfr-run clone")
    assert text == (f"{host_state.NO_CLONE_STATE}\n\nnext: [admin shell] once the migration's replication has "
                    "stopped:\n    cd ~/dfr-setup && ./dfr-run clone\n"), text
    assert "target" not in world.calls             # no connection to a clone that does not exist


def test_no_clone_yet_rehearsal(world: World) -> None:
    world.service = False
    world.clone_of()
    _expect(world, state="no_clone", first="not yet: no", command="cd ~/dfr-setup && ./dfr-run clone-rehearsal")


def _clone_fetched(world: World, ago: timedelta, *, code: int = 0, config: Optional[str] = None) -> datetime:
    """The host's line of a clone's script fetched ``ago`` before the harness's NOW (dfr-fetch's
    ``setup clone --packed`` through Session Manager, as root); ``config``: the FOR_FILE note
    another configuration's has."""
    at = NOW - ago
    result = f"exit {code} · 0.4s" + (f" · {activity.FOR_FILE}{config}" if config else "") + (
        " · error: boom" if code else "")
    with world.log.open("a") as handle:
        handle.write(activity.line(["setup", "clone", "--packed"], result=result, now=at, user="root") + "\n")
    return at


# G02-no-clone-clone-running, G05-dfr-clone-running.
CLONE_RUNNING = ("waiting: the clone's script may still run (fetched 12m ago)\n\n"
                 "next: [admin shell] if the clone script stopped, run it again in that shell:\n"
                 "    cd ~/dfr-setup && ./dfr-run clone\n")


def test_no_clone_yet_while_its_script_runs_says_when_it_was_fetched(world: World) -> None:
    """other20 of the 2026-12-09 CLI benchmark (D42): a clone's script fetched less than 60 minutes
    ago may still run (a clone takes tens of minutes, the drop-in comes at its end): line 1 waits
    and says how long ago, from the activity log's line, and the same command runs it again. No
    "by" (the log's user is the host's, root); --verbose's activity row has the time."""
    world.clone_of()
    at = _clone_fetched(world, timedelta(minutes=12))
    assert at.strftime("%H:%M") == "05:48"
    text = _expect(world, state="no_clone", first="waiting: the clone's script may still run",
                   command="cd ~/dfr-setup && ./dfr-run clone")
    assert text == CLONE_RUNNING and "root" not in text, text
    verbose = world.run(verbose=True)[1]
    assert "; the clone's script fetched at 05:48 UTC" in " ".join(verbose.split()), verbose
    document = json.loads(world.run(as_json=True)[1])
    assert document["next"]["note"] == next_cmd.CLONE_AGAIN
    assert document["verdict"] == "waiting: the clone's script may still run (fetched 12m ago)"


@pytest.mark.parametrize("case", ["61m", "exit 1", "the drop-in", "a rehearsal's", "earlier failed"])
def test_no_note_of_a_clone_script_unless_this_one_s_ran_within_the_hour(world: World, case: str) -> None:
    """D42: none at 61 minutes, none when the newest clone line failed, none once 50-clone.yaml is
    there (the clone is made: another state), and none for a rehearsal's clone on the service's
    screen; an older failure under a newer fetch does not hide it."""
    if case == "the drop-in":
        world.clone()
    else:
        world.clone_of()
    if case == "61m":
        _clone_fetched(world, timedelta(minutes=61))
    elif case == "exit 1":
        _clone_fetched(world, timedelta(minutes=20))
        _clone_fetched(world, timedelta(minutes=12), code=1)
    elif case == "a rehearsal's":
        _clone_fetched(world, timedelta(minutes=12), config=str(world.tmp / "rehearsal.yaml"))
    elif case == "earlier failed":
        _clone_fetched(world, timedelta(minutes=30), code=1)
        _clone_fetched(world, timedelta(minutes=12))
    else:
        _clone_fetched(world, timedelta(minutes=12))
    _, text = world.run()
    assert ("waiting:" in text) == (case == "earlier failed"), text
    if case not in ("the drop-in", "earlier failed"):
        assert "once the migration's replication has stopped" in text


def test_a_rehearsal_s_clone_script_is_noted_on_its_own_screen_only(world: World) -> None:
    """D42: the clone's line names another configuration's file (activity.FOR_FILE), so the
    rehearsal's screen notes its own clone script, and not the service's."""
    world.service = False
    world.clone_of()
    _clone_fetched(world, timedelta(minutes=12))                      # the service's
    _, text = world.run()
    assert "waiting:" not in text
    _clone_fetched(world, timedelta(minutes=5), config=os.path.abspath(world.path))
    text = _expect(world, state="no_clone", first="waiting: the clone's script may still run (fetched 5m ago)",
                   command="cd ~/dfr-setup && ./dfr-run clone-rehearsal")


@dataclass
class _SetupArgs:
    packed: bool = True


def test_a_clone_script_for_another_file_notes_it_on_its_line(capsys: pytest.CaptureFixture[str]) -> None:
    """D42's record: ``dfr setup clone`` notes the file it printed the script for when it is not the
    service's (``for /etc/dsql-fallback-replicator/rehearsal.yaml``); the service's line has no such
    note, as every clone line before batch D, and reads as the service's."""
    from dsql_fallback_replicator.cli import commands

    for path, noted in (("/etc/dsql-fallback-replicator/config.yaml", []),
                        ("/etc/dsql-fallback-replicator/rehearsal.yaml",
                         ["for /etc/dsql-fallback-replicator/rehearsal.yaml"])):
        activity._notes.clear()
        assert commands._emit(_SetupArgs(), None, "clone", path, "main() { :; }\n# dfr-end\n") == 0  # type: ignore[arg-type]
        assert activity._notes == noted
    capsys.readouterr()
    line = activity.SetupLine(NOW, "root", "clone", ("for /etc/x/r.yaml",), 0)
    assert line.config == "/etc/x/r.yaml" and replace(line, notes=()).config is None


def _admin_shell_step(world: World, step: str) -> None:
    """The world whose next step is the admin shell's ``step``, with no block: the clone, a new
    CDC stream, the teardown's AWS part."""
    if step == "clone":
        world.clone_of()
    elif step == "stream":
        world.cdc = _cdc("FAILED")
    else:
        world.teardown(NOW - timedelta(hours=1))


@pytest.mark.parametrize("service", [True, False], ids=["service", "rehearsal"])
@pytest.mark.parametrize("step", ["clone", "stream", "teardown"])
def test_an_admin_shell_step_ends_with_its_command(world: World, step: str, service: bool) -> None:
    """G12-13: an admin-shell step ends with its command; no dim More: line of a new admin shell
    (conventions §3), in color neither, and --json unchanged."""
    world.service = service
    _admin_shell_step(world, step)
    code, text = world.run()
    assert code == 0, text
    _check_screen(text)
    commands = _command_lines(text)
    assert commands and commands[-1].endswith(f"./dfr-run {step}" + ("" if service else "-rehearsal")), text
    assert text.splitlines()[-1].startswith("    "), text
    assert "More:" not in text and "setup tools" not in text, text
    out = io.StringIO()
    next_cmd.run_next(config_path=str(world.path), service=world.service, out=out, now=NOW, probes=world.probes(),
                      color=True)
    assert plain(out.getvalue()) == text
    document = world.run(as_json=True)[1]
    assert "More:" not in document and "setup tools" not in document


def _another_world(world: World, name: str) -> World:
    (world.tmp / name).mkdir()
    return World(world.tmp / name)


def test_no_more_line_with_the_tools_block_or_on_the_host(world: World) -> None:
    """No More: line anywhere (G12-13): with the tools block, the bootstrap block, a step on the
    host, or once both parts are done."""
    world.clone_of()
    world.setup_line(datetime(2026, 12, 2, 9, 0, tzinfo=utc), tools=None)
    text = world.run()[1]
    assert "DFR_TOOLS_ONLY=yes bash dfr-prepare.sh" in text and "More:" not in text, text
    blocked = _another_world(world, "bootstrap")
    blocked.kinesis = KinesisRead("denied", "access denied")
    text = blocked.run()[1]
    assert "./dfr-run prepare --local" in text and "More:" not in text, text
    host = _another_world(world, "host")
    text = host.run()[1]
    assert _command_lines(text) == ["dfr start"] and "More:" not in text, text
    done = _another_world(world, "done")
    done.teardown(NOW - timedelta(hours=1))
    done.kinesis = KinesisRead("missing", "dfr-cdc does not exist")
    text = done.run()[1]
    assert "setup tools" not in text and "More:" not in text and text.splitlines()[-2] == "    dfr configure", text


# ----------------------------------------------------------------------------- 10. cannot tell


def test_a_target_that_does_not_answer_cannot_tell(world: World) -> None:
    """Line 1 never wraps (conventions §1): the endpoint is --json's verdict and the reads'."""
    world.target, world.timeout = "hang", 0.2
    text = _expect(world, state="cannot_tell", first="cannot tell: the target does not answer", command="dfr check",
                   code=3)
    assert text.splitlines()[0] == "cannot tell: the target does not answer (timed out after 0.2s)", text
    assert "next: [host] see what the checks say:" in text
    verdict = json.loads(world.run(as_json=True)[1])["verdict"]
    assert verdict == f"cannot tell: the target does not answer ({CONFIG['target']['host']}:5432: timed out after 0.2s)"


def test_a_target_that_refuses_cannot_tell(world: World) -> None:
    world.target = ReplicatorError("password authentication failed for user dfr_run")
    _expect(world, state="cannot_tell", first="cannot tell: the target cannot be read", command="dfr check", code=3)


SECRET = "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:dsql-migrator/app-original-AbCdEf"
DENIED = ("An error occurred (AccessDeniedException) when calling the GetSecretValue operation: User: "
          "arn:aws:sts::111122223333:assumed-role/dfr-example-host/i-0123456789abcdef0 is not authorized to "
          f"perform: secretsmanager:GetSecretValue on resource: {SECRET} because no identity-based policy allows "
          "the secretsmanager:GetSecretValue action")


def test_a_long_aws_reason_keeps_its_code_and_verbose_has_it_whole(world: World) -> None:
    """NEXT-1 (the 2026-12-07 output review): a why of 120 characters or more was dropped, and an
    AccessDenied's always is, so neither the screen nor --verbose said why the secret was not read.
    Line 1 keeps the code; --verbose and --json the whole."""
    world.target = ReplicatorError(f"cannot read secret {SECRET}", why=DENIED)
    text = _expect(world, state="cannot_tell", first="cannot tell: the target cannot be read", command="dfr check",
                   code=3)
    assert text.splitlines()[0] == "cannot tell: the target cannot be read (AccessDeniedException)", text
    verbose = world.run(verbose=True)[1]
    flat = " ".join(verbose.split())
    assert f"target cannot read secret {SECRET}: {DENIED}" in flat
    row = verbose[verbose.index("  target "):].split("\nnext:")[0].splitlines()
    assert len(row) > 3 and all(len(line) <= 76 or len(line.split()) == 1 for line in row), row
    _, document = world.run(as_json=True)
    assert json.loads(document)["data"]["reads"]["target"] == f"cannot read secret {SECRET}: {DENIED}"


@pytest.mark.parametrize("read, cdc_failed", [
    ("target", False),      # the target's read (row 9 on)
    ("kinesis", False),     # a teardown's record: the Kinesis stream alone (_timed)
    ("_aws", False),        # the AWS read: the Kinesis stream, then the CDC streams
    ("target", True),       # row 8 (a CDC stream FAILED): whether the target is frozen waits on its read
])
def test_ctrl_c_while_a_read_waits_is_the_command_s(world: World, monkeypatch: pytest.MonkeyPatch, read: str,
                                                    cdc_failed: bool) -> None:
    """Ctrl-C while dfr waits on a read goes through to main() (``interrupted``, exit 130), never a
    read that "cannot tell": two of the waits caught BaseException and swallowed it (STYLE rule 8;
    the 2026-12-07 output review, FOUND's note on next_cmd)."""
    if read == "kinesis":
        world.teardown(NOW - timedelta(hours=1))
    else:
        world.clone()
    if cdc_failed:
        world.cdc = _cdc("FAILED")
    real_init, real_result = next_cmd._Read.__init__, next_cmd._Read.result
    waits: list[str] = []

    def init(self: Any, function: Any, *args: Any) -> None:
        self.name = getattr(function, "__name__", "")
        real_init(self, function, *args)

    def result(self: Any, timeout: float) -> Any:
        waits.append(self.name)
        if self.name == read:
            raise KeyboardInterrupt
        return real_result(self, timeout)

    monkeypatch.setattr(next_cmd._Read, "__init__", init)
    monkeypatch.setattr(next_cmd._Read, "result", result)
    with pytest.raises(KeyboardInterrupt):
        world.run()
    assert waits.count(read) == 1, waits


def test_cannot_tell_rehearsal(world: World) -> None:
    world.service, world.target = False, ReplicatorError("connection refused")
    _expect(world, state="cannot_tell", first="cannot tell", command=_rehearsal_command(world, "check"), code=3)


def test_aws_that_does_not_answer_cannot_tell_before_a_start(world: World) -> None:
    world.kinesis, world.timeout = "hang", 0.2
    text = _expect(world, state="cannot_tell", first="cannot tell: AWS does not answer", command="dfr check", code=3)
    assert text.splitlines()[0] == "cannot tell: AWS does not answer (timed out after 0.2s)", text


def test_aws_that_does_not_answer_still_tells_a_frozen_target(world: World) -> None:
    world.kinesis, world.timeout = "hang", 0.2
    world.unit = _unit(enabled="disabled")
    world.target = prepared(world_cfg(world), started=True, lease=_lease(frozen=True))
    _expect(world, state="frozen", first=FROZEN, command="dfr teardown")


def test_an_aws_outage_cannot_tell_a_start_but_tells_a_running_run(world: World) -> None:
    world.kinesis = KinesisRead("unreachable", "cannot read the Kinesis stream (ConnectTimeoutError)")
    _expect(world, state="cannot_tell", first="cannot tell: the Kinesis stream dfr-cdc cannot be read",
            command="dfr check", code=3)
    world.unit = _unit("active", pid=41234)
    world.target = prepared(world_cfg(world), started=True, lease=_lease(held=True))
    os.utime(world.path, ((NOW - timedelta(days=1)).timestamp(),) * 2)
    world.write = lambda: None                       # type: ignore[method-assign]
    _expect(world, state="running", first="running: replication is on", command="dfr status")


def test_a_read_that_raises_is_cannot_tell_never_a_crash(world: World) -> None:
    probes = world.probes()

    def broken(region: str, arn: str) -> KinesisRead:
        raise RuntimeError("botocore went away")

    probes.kinesis = broken
    world.write()
    out = io.StringIO()
    assert next_cmd.run_next(config_path=str(world.path), service=True, out=out, now=NOW, probes=probes) == 3
    assert out.getvalue().startswith("cannot tell: the Kinesis stream dfr-cdc cannot be read: botocore went away")


@pytest.mark.skipif(os.geteuid() == 0, reason="root reads a directory of mode 0")
def test_a_state_directory_that_cannot_be_read_cannot_tell(world: World) -> None:
    world.write()
    folder = world.state_dir
    folder.chmod(0)
    try:
        code, text = world.run()
    finally:
        folder.chmod(0o755)
    assert code == 3 and text.startswith("cannot tell: the state directory"), text
    assert _command_lines(text) == ["dfr check"]
    _check_screen(text)


def test_a_cdc_read_that_raises_is_not_the_kinesis_streams_failure(world: World) -> None:
    probes = world.probes()

    def broken(cfg: ReplicatorConfig) -> CdcRead:
        raise RuntimeError("botocore went away")

    probes.cdc = broken
    world.write()
    out = io.StringIO()
    assert next_cmd.run_next(config_path=str(world.path), service=True, out=out, now=NOW, probes=probes) == 0
    assert out.getvalue().startswith(host_state.NOT_STARTED), out.getvalue()


@pytest.mark.parametrize("aws", ["cdc failed", "kinesis missing", "no cdc stream"])
def test_a_frozen_target_comes_before_the_aws_resources(world: World, aws: str) -> None:
    """After a rollback replication reads no stream: what is left of the rollback, not a new stream."""
    world.setup_line(NOW - timedelta(days=1))
    if aws == "cdc failed":
        world.cdc = _cdc("FAILED")
    elif aws == "kinesis missing":
        world.kinesis = KinesisRead("missing", "dfr-cdc does not exist")
    else:
        world.cdc = CdcRead((), "none delivers to the Kinesis stream")
    cfg = world_cfg(world)
    world.target = prepared(cfg, started=True, lease=_lease(frozen=True),
                            unfinished_apply=UnfinishedApply(datetime(2026, 12, 4, 10, 3, tzinfo=utc), ("sequences",)))
    _expect(world, state="rollback_unfinished", first="stopped at the rollback's last steps", command="dfr rollback")
    world.target = prepared(cfg, started=True, lease=_lease(frozen=True))
    _expect(world, state="frozen_enabled", first=FROZEN, command="dfr stop --disable")
    world.target = prepared(cfg, started=True)                       # not frozen: the AWS rows stand
    text = _expect(world, state="cdc_not_active" if aws == "cdc failed" else "aws_missing",
                   first="error: the CDC stream" if aws == "cdc failed" else "not yet: the AWS preparation",
                   command="cd ~/dfr-setup && ./dfr-run " + ("stream" if aws == "cdc failed" else "prepare"))
    assert "dfr rollback" not in text


def test_a_target_that_does_not_answer_leaves_the_aws_rows_standing(world: World) -> None:
    world.cdc, world.target, world.timeout = _cdc("FAILED"), "hang", 0.2
    _expect(world, state="cdc_not_active", first="error: the CDC stream", command="cd ~/dfr-setup && ./dfr-run stream")


@pytest.mark.parametrize("error, kind", [
    # By the code source.aws gives, not the wording (the 2026-12-07 output review, E4).
    (ReplicatorError("this host may not read Kinesis stream dfr-cdc", code="aws_denied"), "denied"),
    (ReplicatorError("Kinesis stream dfr-cdc does not exist", code="aws_not_found"), "missing"),
    (ReplicatorError("cannot read Kinesis stream", why="InternalFailure"), "error"),
])
def test_the_kinesis_answers_are_read_as_the_start_judgement_reads_them(error: ReplicatorError, kind: str) -> None:
    assert next_cmd._kinesis_kind(error) == kind
    error.counts_as_crash = False
    assert next_cmd._kinesis_kind(error) == "unreachable"


def test_the_kinesis_row_names_the_stream_by_its_short_name() -> None:
    """G02-aws-missing, G02-taken-down: the --verbose row of a read that failed names the stream by
    its short name, and a denial's AWS code."""
    denied = ReplicatorError("this host may not read Kinesis stream dfr-cdc", why="AccessDeniedException: nope",
                             code="aws_denied", detail="An error occurred (AccessDeniedException) when calling it")
    assert next_cmd._kinesis_text("denied", denied, "dfr-cdc") == \
        "dfr-cdc: this host may not read it (AccessDeniedException)"
    missing = ReplicatorError("Kinesis stream dfr-cdc does not exist", code="aws_not_found")
    assert next_cmd._kinesis_text("missing", missing, "dfr-cdc") == "dfr-cdc does not exist"


# ----------------------------------------------------------------------------- 11. dropped


def _drop(world: World, *, frozen: bool = True) -> None:
    cfg = world_cfg(world)
    host_state.write_drop_marker(world.state_dir, host_state.DropMarker(
        datetime(2026, 12, 5, 8, 0, tzinfo=utc), "jdoe", frozen, cfg.target.host, cfg.target.effective_port,
        cfg.target.database))


DROPPED = "stopped: the target's replication state was dropped (dfr admin state drop)"


def test_dropped(world: World) -> None:
    _drop(world)
    world.target = TargetFacts(0, LATEST)
    text = _expect(world, state="dropped", first=DROPPED,
                   command="dfr config set baseline.mode=snapshot baseline.start=at-timestamp "
                           "baseline.cutover_at=2026-12-05T08:00:00Z")
    assert "next: [host] to rebuild it from DSQL, set the baseline first:" in text, text
    assert "(runbook," not in text
    assert "state-dropped.json (2026-12-05 08:00 UTC, by jdoe)" in world.run(verbose=True)[1]


def test_dropped_rehearsal(world: World) -> None:
    world.service = False
    _drop(world)
    world.target = TargetFacts(0, LATEST)
    _expect(world, state="dropped", first=DROPPED,
            command=_rehearsal_command(world, "config", "set", "baseline.mode=snapshot", "baseline.start=at-timestamp",
                                       "baseline.cutover_at=2026-12-05T08:00:00Z"))


def test_a_drop_superseded_by_a_new_clone_does_nothing(world: World) -> None:
    _drop(world)
    world.clone(at=datetime(2026, 12, 6, 0, 0, tzinfo=utc))
    world.target = TargetFacts(0, LATEST)
    _expect(world, state="not_prepared", first=host_state.NOT_STARTED, command="dfr start")


# ----------------------------------------------------------------------------- 12.–14. frozen


FROZEN = "done: the target is the application's database since the rollback"


def test_a_rollback_not_finished(world: World) -> None:
    """A stop (conventions §6): what it did and what is left, and the way on from there."""
    cfg = world_cfg(world)
    world.target = prepared(cfg, started=True, lease=_lease(frozen=True),
                            unfinished_apply=UnfinishedApply(datetime(2026, 12, 4, 10, 3, tzinfo=utc),
                                                             ("sequences", "triggers")))
    text = _expect(world, state="rollback_unfinished", first="stopped at the rollback's last steps",
                   command="dfr rollback")
    assert text.splitlines()[:3] == ["stopped at the rollback's last steps",
                                     "  done   the freeze (2026-12-04 10:03 UTC)",
                                     "  to do  sequences, triggers"], text
    assert "next: [host] to go on from there, run it again:" in text


def test_a_rollback_not_finished_rehearsal(world: World) -> None:
    world.service = False
    world.target = prepared(world_cfg(world), started=True, lease=_lease(frozen=True),
                            unfinished_apply=UnfinishedApply(datetime(2026, 12, 4, 10, 3, tzinfo=utc), ()))
    text = _expect(world, state="rollback_unfinished", first="stopped at the rollback's last steps",
                   command=_rehearsal_command(world, "rollback"))
    assert "  to do  the steps after the freeze" in text.splitlines(), text


def test_frozen_and_enabled(world: World) -> None:
    world.target = prepared(world_cfg(world), started=True, lease=_lease(frozen=True))
    text = _expect(world, state="frozen_enabled", first=FROZEN, command="dfr stop --disable")
    assert "next: [host] keep replication off at boot:" in text
    assert "frozen at 2026-12-04 10:03 UTC by jdoe (DSQL incident INC-1234)" in " ".join(
        world.run(verbose=True)[1].split())


def test_frozen(world: World) -> None:
    world.unit = _unit(enabled="disabled")
    world.target = prepared(world_cfg(world), started=True, lease=_lease(frozen=True))
    text = _expect(world, state="frozen", first=FROZEN, command="dfr teardown")
    assert "next: [host] once the fallback is no longer needed, take it down:" in text


def test_frozen_rehearsal(world: World) -> None:
    world.service = False
    world.target = prepared(world_cfg(world), started=True, lease=_lease(frozen=True))
    text = _expect(world, state="frozen", first=FROZEN, command=None)
    # Nothing to run: line 1 says it, no next: (V2-10 a); --json keeps the note.
    assert text.endswith(f"{FROZEN}\n") and "next:" not in text
    assert json.loads(world.run(as_json=True)[1])["next"]["note"] == "nothing to run: the target is frozen"


# ----------------------------------------------------------------------------- 15. unfrozen, not rebuilt


def _marker() -> ReturnToDsql:
    return ReturnToDsql(datetime(2026, 12, 5, 10, 0, tzinfo=utc), "jdoe", "back to DSQL")


UNFROZEN = "not yet: the tables are not loaded from DSQL again since the unfreeze"


def test_unfrozen_not_rebuilt_first_step(world: World) -> None:
    world.target = prepared(world_cfg(world), started=True, marker=_marker())
    text = _expect(world, state="return_to_dsql", first=UNFROZEN,
                   command="dfr config set baseline.mode=snapshot baseline.start=at-timestamp "
                           "baseline.cutover_at=2026-12-05T10:00:00Z")
    assert "next: [host] return to DSQL (step 1 of 5):" in text, text
    assert "unfrozen at 2026-12-05 10:00 UTC" in world.run(verbose=True)[1]


def test_unfrozen_with_the_baseline_set_next_is_init(world: World) -> None:
    assert world.config is not None
    world.config["baseline"] = {"mode": "snapshot", "start": "at-timestamp", "cutover_at": "2026-12-05T10:00:00Z"}
    world.target = prepared(world_cfg(world), started=True, marker=_marker())
    text = _expect(world, state="return_to_dsql", first=UNFROZEN, command="dfr init")
    assert "(step 2 of 5)" in text


def test_unfrozen_rehearsal(world: World) -> None:
    world.service = False
    world.target = prepared(world_cfg(world), started=True, marker=_marker())
    _expect(world, state="return_to_dsql", first=UNFROZEN,
            command=_rehearsal_command(world, "config", "set", "baseline.mode=snapshot", "baseline.start=at-timestamp",
                                       "baseline.cutover_at=2026-12-05T10:00:00Z"))


# ----------------------------------------------------------------------------- 16. not prepared


@pytest.mark.parametrize("facts, why", [
    (lambda cfg: TargetFacts(0, LATEST), "_dfr_meta does not exist on it"),
    (lambda cfg: prepared(cfg, init=None), "init has not passed on it"),
    (lambda cfg: prepared(cfg, identity=None), "init has not recorded the stream identity"),
    (lambda cfg: prepared(cfg, init=replace(prepared(cfg).init, digests={"target": "0"})),  # type: ignore[arg-type]
     "the configuration changed since init passed (target)"),
])
def test_not_prepared(world: World, facts: Any, why: str) -> None:
    world.target = facts(world_cfg(world))
    text = _expect(world, state="not_prepared", first="not yet: the target is not prepared", command="dfr start")
    document = json.loads(world.run(as_json=True)[1])
    assert document["verdict"] == f"not yet: the target is not prepared ({why})"
    assert "next: [host] once the migration's replication has stopped:" in text, text


def test_not_prepared_after_the_start(world: World) -> None:
    world.target = prepared(world_cfg(world), started=True, identity=None)
    text = _expect(world, state="not_prepared", first="not yet: the target is not prepared", command="dfr start")
    assert "next: [host] prepare it again and start replication:" in text, text


def test_not_prepared_with_the_clone(world: World) -> None:
    """G02-clone-made-not-prepared: the main path's: replication has not started, and the first
    start's deadline closes next:'s label (no "(in …)", conventions §3)."""
    world.clone()
    world.target = TargetFacts(0, LATEST)
    text = _expect(world, state="not_prepared", first=host_state.NOT_STARTED, command="dfr start")
    # From cutover_at (after the stream's creation), less the clock margin (host_state.start_deadline).
    assert text == (f"{host_state.NOT_STARTED}\n\nnext: [host] start replication before 2026-12-10 04:53 UTC:\n"
                    "    dfr start\n"), text
    verbose = world.run(verbose=True)[1]
    assert "  configuration    config.yaml + config.d/50-clone.yaml" in verbose.splitlines(), verbose
    assert "  target           _dfr_meta does not exist" in verbose.splitlines(), verbose


def test_not_prepared_rehearsal(world: World) -> None:
    world.service, world.target = False, TargetFacts(0, LATEST)
    _expect(world, state="not_prepared", first="not prepared", command=_rehearsal_command(world, "init"))


@pytest.mark.parametrize("clone, started", [(True, False), (False, True), (True, True)])
def test_an_older_schema_says_its_migration(world: World, clone: bool, started: bool) -> None:
    """rank 14 (1) of the 2026-12-09 CLI benchmark (batch C): after an upgrade the step migrates
    _dfr_meta with the start (start's preview says it is one way before its question)."""
    if clone:
        world.clone()
    world.target = replace(TargetFacts(LATEST - 1, LATEST), started=started)
    text = _expect(world, state="not_prepared", first=host_state.OLDER_VERSION, command="dfr start")
    assert "next: [host] migrate _dfr_meta and start replication:" in text, text
    assert f"_dfr_meta at schema version {LATEST - 1} (this version needs {LATEST})" in world.run(verbose=True)[1]


def test_an_older_schema_before_the_cut_over_keeps_its_timing(world: World) -> None:
    """Batch C's review (C-REV-1, C-UX-1): a _dfr_meta an older build's init (or a DBA's setup
    ddl) made, replication never started and no clone configured (a target of your own): the
    step is still the cut over day's; start and init still ask whether the migration has
    finished."""
    world.target = TargetFacts(LATEST - 1, LATEST)
    text = _expect(world, state="not_prepared", first=host_state.OLDER_VERSION, command="dfr start")
    assert "next: [host] once the migration's replication has stopped:" in text, text


def test_a_rehearsal_s_older_schema_is_its_init(world: World) -> None:
    world.service, world.target = False, TargetFacts(LATEST - 1, LATEST)
    text = _expect(world, state="not_prepared", first=host_state.OLDER_VERSION,
                   command=_rehearsal_command(world, "init"))
    assert f"next: [host] {host_state.REHEARSAL_ACTION}:" in text, text


@pytest.mark.parametrize("service", [True, False])
def test_a_newer_schema_needs_the_build_that_wrote_it(world: World, service: bool) -> None:
    """D17 of batch C: a _dfr_meta written by a newer build is no step of this one (its init and
    start refuse it, dfr check says the same): install that build again, as the runbook says; the
    state (cannot_tell) and exit 3 as before."""
    world.service, world.target = service, TargetFacts(LATEST + 1, LATEST)
    text = _expect(world, state="cannot_tell", first="cannot tell: _dfr_meta is", command='dfr help "Upgrading the '
                   'replicator"', code=3)
    # 77 cells whole: line 1 says it shorter, --json's verdict whole.
    assert f"cannot tell: _dfr_meta is newer than this replicator\n\n" in text, text
    assert json.loads(world.run(as_json=True)[1])["verdict"] == (
        f"cannot tell: _dfr_meta is at schema version {LATEST + 1}, newer than this replicator ({LATEST})")
    assert "next: [host] install the build that wrote it; read how:" in text, text
    assert "prepare it" not in text and "dfr check" not in text


# ----------------------------------------------------------------------------- 17., 18. running


def test_running_with_a_changed_configuration(world: World) -> None:
    """G02-running-config-changed: which files changed is --verbose's unit row."""
    world.unit = _unit("active", pid=41234, since=NOW - timedelta(minutes=48))
    world.target = prepared(world_cfg(world), started=True, lease=_lease(held=True))
    os.utime(world.path, ((NOW - timedelta(days=1)).timestamp(),) * 2)
    world.drop_in("90-local.yaml", {"observability": {"log_level": "DEBUG"}}, NOW - timedelta(minutes=5))
    world.write = lambda: None                       # type: ignore[method-assign]  # keep the times set above
    text = _expect(world, state="config_changed",
                   first="running: replication is on, but not with the changed configuration", command="dfr start")
    assert text == ("running: replication is on, but not with the changed configuration\n\n"
                    "next: [host] restart replication to apply it:\n    dfr start\n"), text
    verbose = " ".join(world.run(verbose=True)[1].split())
    assert "since 05:12 UTC (48m ago); changed since: config.d/90-local.yaml" in verbose, verbose
    assert "rehearsal.d/90-local.yaml" not in verbose


def test_the_access_script_s_record_written_while_running_asks_no_restart(world: World) -> None:
    """F-7 (batch F's review): the access script writes config.d/50-access.yaml on every run, its
    read-only check again while run is going; run applies none of it (the digests leave it out), so
    it is no changed configuration and dfr does not offer a restart of live replication for it."""
    world.unit = _unit("active", pid=41234, since=NOW - timedelta(minutes=48))
    world.target = prepared(world_cfg(world), started=True, lease=_lease(held=True))
    os.utime(world.path, ((NOW - timedelta(days=1)).timestamp(),) * 2)
    world.drop_in("50-access.yaml", {"target": {"access": {"database": "reporting-db", "reached": True}}},
                  NOW - timedelta(minutes=5))
    world.write = lambda: None                       # type: ignore[method-assign]  # keep the times set above
    _expect(world, state="running", first="running: replication is on (since 05:12 UTC)", command="dfr status")
    # Another drop-in written then is still a change.
    world.drop_in("90-local.yaml", {"observability": {"log_level": "DEBUG"}}, NOW - timedelta(minutes=5))
    _expect(world, state="config_changed", first="running: replication is on, but not", command="dfr start")


def test_running(world: World) -> None:
    """G02-running: since when at the minute; the pid and the age are --verbose's unit row."""
    world.unit = _unit("active", pid=41234, since=NOW - timedelta(minutes=48, seconds=12))
    world.target = prepared(world_cfg(world), started=True, lease=_lease(held=True))
    os.utime(world.path, ((NOW - timedelta(days=1)).timestamp(),) * 2)
    world.write = lambda: None                       # type: ignore[method-assign]
    text = _expect(world, state="running", first="running: replication is on (since 05:11 UTC)", command="dfr status")
    assert text == ("running: replication is on (since 05:11 UTC)\n\nnext: [host] see how it is doing:\n"
                    "    dfr status\n"), text
    assert "  unit             active (running), pid 41234, since 05:11 UTC (48m ago)" in \
        world.run(verbose=True)[1].splitlines()


def test_a_command_in_progress_and_one_left_over_are_rows_under_line_1(world: World) -> None:
    """Rank 2 (2) of the 2026-12-09 CLI benchmark, G02-running-in-progress: dfr shows what runs now
    (its lock proves it), one ! row each, and a row whose process ended without taking it away,
    for a day after its start (the JSON always, D8). A step the command in progress does not
    refuse stays as it is (dfr status here)."""
    from dsql_fallback_replicator.meta import operation

    rollback = operation.InProgress("rollback", command="rollback", by="alice", pid=4242, host="ip-10-0-1-5",
                                    session=7, phase="at its questions", since=NOW - timedelta(minutes=3))
    left = operation.InProgress("teardown", command="teardown", by="carol", session=8, phase="stopping replication",
                                since=NOW - timedelta(hours=2), stale=True)
    old = replace(left, kind="resync", since=NOW - operation.LEFT_OVER)          # a day old: the JSON only
    world.unit = _unit("active", pid=41234, since=NOW - timedelta(minutes=48))
    world.target = prepared(world_cfg(world), started=True, lease=_lease(held=True), in_progress=(rollback, left, old))
    os.utime(world.path, ((NOW - timedelta(days=1)).timestamp(),) * 2)
    world.write = lambda: None                       # type: ignore[method-assign]
    code, text = world.run()
    assert code == 0
    lines = text.splitlines()
    assert lines[:5] == ["running: replication is on (since 05:12 UTC)",
                         "  ! dfr rollback by alice waits at its questions (since 05:57 UTC)",
                         "  ! dfr teardown by carol ended without finishing (04:00 UTC)",
                         "",
                         "next: [host] see how it is doing:"], text
    assert "resync by" not in text and _command_lines(text) == ["dfr status"]
    _check_screen(text)
    # --verbose: the same rows directly under line 1, the reads after them.
    assert world.run(verbose=True)[1].splitlines()[:3] == lines[:3]
    _, document = world.run(as_json=True)
    data = json.loads(document)["data"]
    assert [entry["kind"] for entry in data["in_progress"]] == ["rollback", "teardown", "resync"]
    assert [entry["stale"] for entry in data["in_progress"]] == [False, True, True]
    # None: no key, and the screen as before.
    world.target = prepared(world_cfg(world), started=True, lease=_lease(held=True))
    _, document = world.run(as_json=True)
    assert "in_progress" not in json.loads(document)["data"]
    assert "  ! " not in world.run()[1]


def test_a_step_a_command_in_progress_would_refuse_waits_for_it(world: World) -> None:
    """Batch B's review, B-UX-1: on a frozen host with a rollback finishing, dfr teardown would
    be refused (a rollback refuses a teardown). Its row is the ✗ (it blocks), next: is dfr status
    under the way out, and no then: (conventions §3: one next:): dfr says the step again once it
    ended. Line 1 and the exit code stay; --json's next.note is the refusal's whole way out."""
    from dsql_fallback_replicator.meta import operation

    world.unit = _unit(enabled="disabled")
    finishing = operation.InProgress("rollback", command="rollback --apply", by="carol", pid=77, host="ip-10-0-1-5",
                                     session=8, phase="finishing", since=NOW - timedelta(minutes=2))
    world.target = prepared(world_cfg(world), started=True, lease=_lease(frozen=True), in_progress=(finishing,))
    code, text = world.run()
    assert code == 0, text
    _check_screen(text)
    assert text == (f"{FROZEN}\n  ✗ dfr rollback by carol is running (since 05:58 UTC)\n\n"
                    "next: [host] let it finish; see when it ends:\n    dfr status\n"), text
    document = json.loads(world.run(as_json=True)[1])
    assert document["data"]["state"] == "frozen" and document["exit_code"] == 0
    assert document["next"] == {"note": operation.FINISH_NOTE, "commands": [{"text": "dfr status", "where": "host"}]}
    assert "then" not in document
    # A rollback at its questions refuses the unfinished rollback's step too: who can answer it.
    rollback = operation.InProgress("rollback", command="rollback", by="alice", pid=4242, host="ip-10-0-1-5",
                                    session=7, phase="at its questions", since=NOW - timedelta(minutes=3))
    world.target = prepared(world_cfg(world), started=True, lease=_lease(frozen=True), in_progress=(rollback,),
                            unfinished_apply=UnfinishedApply(datetime(2026, 12, 4, 10, 3, tzinfo=utc), ()))
    code, text = world.run()
    assert code == 0 and _command_lines(text) == ["dfr status"], text
    _check_screen(text)
    assert "  ✗ dfr rollback by alice waits at its questions (since 05:57 UTC)" in text.splitlines(), text
    assert "next: [host] once alice answers or ends it, see where it stands:" in text, text
    note = json.loads(world.run(as_json=True)[1])["next"]["note"]
    assert note.startswith("it waits for an answer and has changed nothing: ask alice to answer it"), note
    # A left-over row holds no lock: the step stays.
    world.target = prepared(world_cfg(world), started=True, lease=_lease(frozen=True),
                            in_progress=(replace(finishing, stale=True),))
    assert _command_lines(world.run()[1]) == ["dfr teardown"]


RUNNING_TEARDOWN = ("waiting: dfr teardown by ssm-user is running (since 05:59 UTC)\n\n"
                    "next: [host] let it finish; see when it ends:\n    dfr status\n")


def _teardown_in(world: World, phase: str, *, unit: systemd.UnitState, facts: bool) -> Any:
    """A second session's dfr while dfr teardown runs in another (its lock and row on the target),
    with the host part's kept facts as the host has them once it is past its question."""
    from dsql_fallback_replicator.meta import operation

    entry = operation.InProgress("teardown", command="teardown", by="ssm-user", pid=77, host="ip-172-16-10-20",
                                 session=8, phase=phase, since=NOW - timedelta(minutes=1))
    world.clone(at=NOW - timedelta(days=1))
    world.unit = unit
    world.target = prepared(world_cfg(world), started=True, lease=_lease(held=unit.active == "active"),
                            in_progress=(entry,))
    os.utime(world.path, ((NOW - timedelta(days=1)).timestamp(),) * 2)
    world.write = lambda: None                       # type: ignore[method-assign]
    if facts:
        (world.state_dir / TEARDOWN_FACTS).write_text("{}")
    return entry


@pytest.mark.parametrize("phase, active, facts", [
    ("saving the final reports", "active", False), ("saving the final reports", "active", True),
    ("stopping replication", "inactive", True), ("dropping _dfr_meta", "inactive", False),
    ("dropping _dfr_meta", "inactive", True)])
def test_a_teardown_that_runs_is_the_state_whatever_the_host_says(world: World, phase: str, active: str,
                                                                    facts: bool) -> None:
    """Problem 63 of the 2026-12-19 guide run: in a second session, past the teardown's question,
    dfr said ``stopped: replication is off`` and ``start replication again: dfr start`` (run
    disabled), or ``stopped at the teardown's host part`` (its kept facts, written once past the
    question). Line 1 says it runs, the one next: lets it finish; no row repeats it."""
    since = NOW - timedelta(minutes=13)
    _teardown_in(world, phase, unit=_unit(active, pid=16941, since=since, enabled="enabled" if active == "active"
                                          else "disabled"), facts=facts)
    code, text = world.run()
    assert (code, text) == (0, RUNNING_TEARDOWN), text
    _check_screen(text)
    assert "dfr start" not in text and "dfr teardown\n" not in text
    document = json.loads(world.run(as_json=True)[1])
    assert document["data"]["state"] == "teardown_unfinished" and document["exit_code"] == 0
    assert document["verdict"] == RUNNING_TEARDOWN.splitlines()[0]
    assert document["next"] == {"note": "let it finish; see when it ends (it changes nothing)",
                                "commands": [{"text": "dfr status", "where": "host"}]}
    assert [entry["phase"] for entry in document["data"]["in_progress"]] == [phase]
    # --verbose: the same line 1, the target's read among the reads.
    verbose = world.run(verbose=True)[1]
    assert verbose.splitlines()[0] == RUNNING_TEARDOWN.splitlines()[0] and "  target " in verbose, verbose


def test_a_teardown_past_the_drop_still_holds_its_lock(world: World) -> None:
    """Past the drop of _dfr_meta its row went with the table, its lock stays (operation.read reads
    it alone): still running, by the kind alone. Without the lock: the host part stopped there."""
    from dsql_fallback_replicator.meta import operation

    _teardown_in(world, "dropping _dfr_meta", unit=_unit(enabled="disabled"), facts=True)
    world.target = TargetFacts(0, LATEST, in_progress=(operation.InProgress("teardown", session=8, written=False),))
    code, text = world.run()
    assert (code, text) == (0, "waiting: dfr teardown is running\n\n"
                               "next: [host] let it finish; see when it ends:\n    dfr status\n"), text
    world.target = TargetFacts(0, LATEST)
    text = world.run()[1]
    assert text.startswith("stopped at the teardown's host part\n") and _command_lines(text) == ["dfr teardown"], text
    # Stopped before the drop: its own row left over adds no row to the stop.
    left = operation.InProgress("teardown", command="teardown", by="ssm-user", session=8, phase="stopping replication",
                                since=NOW - timedelta(minutes=1), stale=True)
    world.target = prepared(world_cfg(world), started=True, in_progress=(left,))
    assert world.run()[1] == ("stopped at the teardown's host part\n\n"
                              f"next: [host] {next_cmd.GO_ON_AGAIN}:\n    dfr teardown\n")


def test_a_teardown_at_its_question_holds_back_every_step_but_a_look(world: World) -> None:
    """At its question nothing is changed yet: replication running keeps its screen (G02-running-
    in-progress: a ! row, dfr status); stopped, start replication again waits for the answer
    (problem 63: never told to start replication while a teardown runs), its row the ✗."""
    _teardown_in(world, "at its question", unit=_unit("active", pid=16941, since=NOW - timedelta(minutes=13)),
                 facts=False)
    assert world.run()[1] == ("running: replication is on (since 05:47 UTC)\n"
                              "  ! dfr teardown by ssm-user waits at its question (since 05:59 UTC)\n\n"
                              "next: [host] see how it is doing:\n    dfr status\n")
    world.unit = _unit()
    world.target = replace(world.target, lease=_lease())
    code, text = world.run()
    assert (code, text) == (0, "stopped: replication is off (since 05:00 UTC)\n"
                               "  ✗ dfr teardown by ssm-user waits at its question (since 05:59 UTC)\n\n"
                               "next: [host] once ssm-user answers or ends it, see where it stands:\n"
                               "    dfr status\n"), text
    _check_screen(text)


def test_running_rehearsal(world: World) -> None:
    world.service = False
    world.target = prepared(world_cfg(world), started=True, lease=_lease(held=True))
    _expect(world, state="running", first="running: replication is on",
            command=_rehearsal_command(world, "status", "--watch"))


def test_a_rehearsal_skips_the_unit(world: World) -> None:
    world.service = False
    world.unit = _unit("active", pid=41234)          # the service's unit: not the rehearsal's
    world.target = prepared(world_cfg(world), started=True)
    _expect(world, state="stopped", first="stopped: replication is off", command=_rehearsal_command(world, "run"))


# ----------------------------------------------------------------------------- 19., 20. prepared, stopped


def test_prepared_not_started(world: World) -> None:
    """G02-prepared-not-started: the deadline closes the label, without "(in …)"; the target row
    says init passed, line 1 that replication has not started."""
    text = _expect(world, state="prepared", first=host_state.NOT_STARTED, command="dfr start")
    # The stream was created two days ago and keeps 168 h: five days left, less the clock margin.
    assert "next: [host] start replication before 2026-12-08 05:59 UTC:" in text, text
    verbose = world.run(verbose=True)[1]
    assert "_dfr_meta schema version 2; init passed at 2026-12-02 03:10 UTC" in " ".join(verbose.split()), verbose
    assert "replication not started" not in verbose


def test_prepared_rehearsal(world: World) -> None:
    world.service = False
    text = _expect(world, state="prepared", first=host_state.NOT_STARTED, command=_rehearsal_command(world, "run"))
    assert "next: [host] run it in a terminal:" in text


def test_started_and_stopped(world: World) -> None:
    world.target = prepared(world_cfg(world), started=True)
    text = _expect(world, state="stopped", first="stopped: replication is off", command="dfr start")
    assert "next: [host] start replication again:" in text
    # NEXT-6: systemd's "inactive (dead)" is the --verbose unit row's, at the minute.
    assert text.splitlines()[0] == "stopped: replication is off (since 05:00 UTC)"
    assert "inactive (dead) since 05:00 UTC" in world.run(verbose=True)[1]


def test_a_unit_systemd_keeps_no_time_of_is_not_said_never_started(world: World) -> None:
    """Problem 13 of the 2026-12-19 guide run: after a reboot systemd keeps no time of the unit
    (nor once it unloads a disabled one), and systemd.describe's "never started" read as never
    ran of a unit that ran the day before. The unit row says what systemd says, line 1 the state."""
    world.target = prepared(world_cfg(world), started=True)
    world.unit = replace(_unit(enabled="disabled"), since=None)
    text = _expect(world, state="stopped", first="stopped: replication is off", command="dfr start")
    assert text.splitlines()[0] == "stopped: replication is off", text
    verbose = world.run(verbose=True)[1]
    assert "  unit             inactive (dead)" in verbose.splitlines() and "never" not in verbose, verbose
    # Not installed keeps systemd.describe's own words.
    world.unit = replace(_unit(load="not-found"), since=None)
    assert host_state.NOT_YET in world.run()[1].splitlines()[0]


def test_stopped_by_a_failed_unit_keeps_how_it_ended(world: World) -> None:
    """NEXT-6: a failed unit's ending stays on line 1, at the minute."""
    world.target = prepared(world_cfg(world), started=True)
    world.unit = replace(_unit("failed"), sub="failed", result="signal")
    text = _expect(world, state="stopped", first="stopped: replication failed", command="dfr start")
    assert text.splitlines()[0] == "stopped: replication failed (killed by a signal)", text
    world.unit = replace(_unit("failed"), sub="failed", result="exit-code", exit_code=1,
                         exited_at=NOW - timedelta(hours=1, seconds=-12))
    # Not exit 1's meaning, "a crash: systemd restarts it": systemd left this unit failed, and line
    # 1 says it is stopped. --verbose's unit row keeps systemd's words.
    text = world.run()[1]
    assert text.splitlines()[0] == "stopped: replication failed (exit 1 at 05:00 UTC)", text
    assert "failed: exit 1 at 05:00 UTC (a crash: systemd restarts it)" in " ".join(world.run(verbose=True)[1].split())
    # Restarted too often: systemd's words keep their parentheses, so the ending follows a ":".
    world.unit = replace(world.unit, result="start-limit-hit")
    # 87 cells whole: line 1 never wraps, --json's verdict has it all.
    assert world.run()[1].splitlines()[0] == "stopped: replication failed"
    assert json.loads(world.run(as_json=True)[1])["verdict"] == (
        "stopped: replication failed: restarted too often (start limit), last exit 1 at 05:00 UTC")


def test_started_and_stopped_with_the_sentinel(world: World) -> None:
    world.sentinel = True
    world.target = prepared(world_cfg(world), started=True)
    text = _expect(world, state="stopped", first="stopped: restarts are stopped after repeated crashes",
                   command="dfr start")
    assert "next: [host] start replication again:" in text


# ----------------------------------------------------------------------------- the cases the reviews asked for


def test_teardown_then_setup_again_never_prints_dfr_run_teardown(world: World) -> None:
    """Operator 1 (S12): an earlier fallback's teardown record must not decide for a new one."""
    world.clone_of()
    world.teardown(datetime(2026, 12, 1, 9, 0, tzinfo=utc))
    world.target = TargetFacts(0, LATEST)
    _, before = world.run()
    assert "./dfr-run teardown" in before

    world.setup_line(datetime(2026, 12, 2, 9, 0, tzinfo=utc))         # the new fallback's preparation
    code, text = world.run()
    assert code == 0 and "./dfr-run teardown" not in text
    assert _command_lines(text) == ["cd ~/dfr-setup && ./dfr-run clone"]

    world.clone(at=datetime(2026, 12, 3, 5, 0, tzinfo=utc))           # the new fallback's clone
    code, text = world.run()
    assert code == 0 and "./dfr-run teardown" not in text
    assert _command_lines(text) == ["dfr start"]


def test_a_setup_teardown_line_does_not_supersede_the_record(world: World) -> None:
    world.teardown(datetime(2026, 12, 1, 9, 0, tzinfo=utc))
    world.setup_line(datetime(2026, 12, 2, 9, 0, tzinfo=utc), form="teardown")
    _, text = world.run()
    assert _command_lines(text)[-1] == "cd ~/dfr-setup && ./dfr-run teardown"


def _tools_block(form: str, config: Optional[str] = None) -> list[str]:
    return runnable.admin_shell_setup(INSTANCE, "ap-northeast-2", form, config)


def test_a_teardown_s_script_fetched_after_the_preparation_ends_the_activity_row(world: World) -> None:
    """The activity row says what the version row says (version.tools_line): after a teardown's
    script was fetched, no preparation's tools are reported for the admin shell."""
    world.clone_of()
    world.setup_line(datetime(2026, 12, 2, 9, 0, tzinfo=utc), tools=TOOLS_VERSION - 1)
    world.setup_line(datetime(2026, 12, 2, 11, 0, tzinfo=utc), form="teardown")
    verbose = world.run(verbose=True)[1]
    assert "  activity         no setup line since the teardown" in verbose.splitlines(), verbose
    assert "this host's:" not in verbose


def test_an_old_setup_line_is_one_block_that_writes_the_tools_and_runs_the_clone(world: World) -> None:
    """G02-no-clone-old-tools (S35): the tools older than this host's are a ✗ fact, and next: is
    one block under the step's own label: it writes the tools, then its last if runs ./dfr-run
    clone (runnable.admin_shell_setup's form). No then:, nothing created; --json's next.lines
    is the block, next.note the step's, no then key."""
    world.clone_of()
    world.setup_line(datetime(2026, 12, 2, 9, 0, tzinfo=utc), tools=TOOLS_VERSION - 1)
    code, text = world.run()
    assert code == 0
    _check_screen(text)
    lines = text.splitlines()
    block = _tools_block("clone")
    assert lines[:4] == [host_state.NO_CLONE_STATE, f"  ✗ {next_cmd.TOOLS_FACT}", "",
                         "next: [admin shell] once the migration's replication has stopped:"], text
    assert lines[4] == copy_marker(len(block), indent=2) and lines[5:5 + len(block)] == [f"    {b}" for b in block]
    assert lines[-1].startswith("  -- to here ") and "then:" not in text
    assert "      DFR_TOOLS_ONLY=yes bash dfr-prepare.sh && ./dfr-run clone" in lines, text
    assert "./dfr-run prepare --local" not in text                     # the tools only: nothing is created
    verbose = world.run(verbose=True)[1]
    assert f"  activity         setup at 2026-12-02 09:00 UTC, tools {TOOLS_VERSION - 1} (this host's: " \
           f"{TOOLS_VERSION})" in verbose.splitlines(), verbose
    document = json.loads(world.run(as_json=True)[1])
    assert document["next"]["note"] == host_state.NO_CLONE_ACTION and document["next"]["lines"] == block
    assert document["next"]["where"] == "admin shell" and "then" not in document

    world.setup_line(datetime(2026, 12, 2, 10, 0, tzinfo=utc))       # a newer one with this version's tools
    _, text = world.run()
    assert "DFR_TOOLS_ONLY" not in text and _command_lines(text) == ["cd ~/dfr-setup && ./dfr-run clone"]
    assert next_cmd.TOOLS_FACT not in text


@pytest.mark.parametrize("form", [None, "clone"])
def test_a_terminal_s_dfr_setup_is_not_a_newer_preparation(world: World, form: Optional[str]) -> None:
    """A terminal's dfr setup (or setup clone) after a tools-3 preparation: nothing reached the
    admin shell, so dfr alone gives no tools block before ./dfr-run clone (CRIT-04)."""
    world.clone_of()
    world.setup_line(datetime(2026, 12, 2, 9, 0, tzinfo=utc))
    world.setup_line(datetime(2026, 12, 2, 10, 0, tzinfo=utc), form=form, tools=None, shown=True)
    _, text = world.run()
    _check_screen(text)
    assert "DFR_TOOLS_ONLY" not in text and _command_lines(text) == ["cd ~/dfr-setup && ./dfr-run clone"]


@pytest.mark.parametrize("form", [None, "aws"])
def test_a_tools_2_preparation_writes_the_tools_before_dfr_run_clone(world: World, form: Optional[str]) -> None:
    """S35, tools 3 since the 2026-12-07 hands-on test: an admin shell whose tools came from a
    preparation printed before it (tools 2) knows no ./dfr-run prepare and gives no terminal on fd
    4, so dfr alone's block writes them again first. A newer dfr setup prepare line, with this
    host's tools, is the newest preparation (the upgrade to every later version:
    test_tools_upgrade)."""
    assert TOOLS_VERSION >= 3
    world.clone_of()
    world.setup_line(datetime(2026, 12, 2, 9, 0, tzinfo=utc), form=form, tools=2)
    _, text = world.run()
    _check_screen(text)
    lines = text.splitlines()
    assert lines[1] == f"  ✗ {next_cmd.TOOLS_FACT}", text
    assert "      DFR_TOOLS_ONLY=yes bash dfr-prepare.sh && ./dfr-run clone" in lines
    world.setup_line(datetime(2026, 12, 2, 10, 0, tzinfo=utc), form="prepare", tools=TOOLS_VERSION)
    _, text = world.run()
    assert "DFR_TOOLS_ONLY" not in text and _command_lines(text) == ["cd ~/dfr-setup && ./dfr-run clone"]


@pytest.mark.parametrize("step, form", [("stream", "stream"), ("teardown", "teardown")])
def test_old_tools_give_each_admin_shell_step_its_own_block(world: World, step: str, form: str) -> None:
    """The block's form is the step's (the probe of the AWS CLI with it for the stream and the
    teardown: runnable.PROBE_FORMS), under the step's own label. The teardown's only below
    TEARDOWN_TOOLS: those tools run this teardown script (test_tools_5_need_no_block_between_
    a_teardown_s_two_parts)."""
    older = next_cmd.TEARDOWN_TOOLS - 1 if step == "teardown" else TOOLS_VERSION - 1
    world.setup_line(datetime(2026, 12, 2, 9, 0, tzinfo=utc), tools=older)
    _admin_shell_step(world, step)
    _, text = world.run()
    _check_screen(text)
    lines = text.splitlines()
    assert f"  ✗ {next_cmd.TOOLS_FACT}" in lines and "then:" not in text, text
    block = _tools_block(form)
    assert lines[-len(block) - 1:-1] == [f"    {b}" for b in block], text


def test_tools_5_need_no_block_between_a_teardown_s_two_parts(world: World) -> None:
    """G11-04: tools 5's dfr-run runs this version's teardown script (old tools still work), so
    bare dfr between the two parts gives the step alone: line 1 and the 2-line next:, no ✗ row."""
    assert next_cmd.TEARDOWN_TOOLS == 5 < TOOLS_VERSION
    world.setup_line(datetime(2026, 12, 2, 9, 0, tzinfo=utc), tools=next_cmd.TEARDOWN_TOOLS)
    _admin_shell_step(world, "teardown")
    _, text = world.run()
    _check_screen(text)
    assert text.splitlines() == [next_cmd.AWS_PART_STATE, "", "next: [admin shell] delete the AWS resources:",
                                 "    cd ~/dfr-setup && ./dfr-run teardown"], text


def test_the_tools_block_applies_to_the_admin_shell_commands_only(world: World) -> None:
    world.setup_line(datetime(2026, 12, 2, 9, 0, tzinfo=utc), tools=None)
    _, text = world.run()
    assert "DFR_TOOLS_ONLY" not in text and _command_lines(text) == ["dfr start"]


# ----------------------------------------------------------------------------- --verbose, --json, the activity line


def test_verbose_lists_what_each_read_found(world: World) -> None:
    """G02-no-clone-verbose: no title for the service's configuration; the reads between line 1
    and next:, the configuration's files relative to its directory."""
    code, text = world.run(verbose=True)
    assert code == 0
    assert rendered_problems(text, tolerate=()) == []
    assert all(len(line) <= 76 for line in text.splitlines() if str(world.tmp) not in line), text
    lines = text.splitlines()
    assert lines[0] == host_state.NOT_STARTED and lines[1] == "", text
    assert lines[2] == "  configuration    config.yaml", text
    for label in ("configuration", "unit", "state directory", "activity", "Kinesis stream", "CDC stream", "target"):
        assert f"  {label}  " in text or f"  {label} " in text, label
    assert "_dfr_meta schema version" in text
    assert f"dfr {__version__}" not in text


def test_a_rehearsal_keeps_its_title(world: World) -> None:
    world.service = False
    for verbose in (False, True):
        text = world.run(verbose=verbose)[1]
        assert text.startswith(f"dfr {__version__}:"), text


def test_the_record_keeps_the_full_rendering(world: World) -> None:
    """Canonical 3: bare dfr is no view, so its record keeps the full rendering, the reads included
    (what --verbose prints), plain, while the terminal gets the default screen."""
    activity.reset()
    _, text = world.run()
    kept = activity.kept_text()
    assert kept == world.run(verbose=True)[1], kept
    activity.reset()
    assert "  target " in kept and "  target " not in text
    # With color the record is still plain, and --verbose's screen is the record.
    out = io.StringIO()
    next_cmd.run_next(config_path=str(world.path), service=True, out=out, now=NOW, probes=world.probes(), color=True)
    assert activity.kept_text() == kept
    activity.reset()


def test_cannot_tell_ends_with_the_details_line_on_the_terminal_only(world: World,
                                                                    monkeypatch: pytest.MonkeyPatch) -> None:
    """Conventions §7: after cannot tell, a dim ``details:`` line points to this command's record,
    when the record holds it (``activity.holds_detail``); it is the terminal's only."""
    world.target = ReplicatorError("connection refused")
    monkeypatch.setattr(activity, "holds_detail", lambda settings=None: True)
    activity.reset()
    code, text = world.run()
    assert code == 3
    assert text.endswith("\n\ndetails: dfr logs --activity -n 1 --output\n"), text
    assert "details:" not in activity.kept_text()
    activity.reset()
    world.target = None
    assert "details:" not in world.run()[1]                         # nothing failed: none


def test_json_document(world: World) -> None:
    code, text = world.run(as_json=True)
    document = json.loads(text)
    assert code == 0 and document["command"] == "next" and document["exit_code"] == 0 and document["ok"] is True
    assert document["data"]["state"] == "prepared" and document["data"]["row"] == 19
    assert set(document["data"]["reads"]) >= {"configuration", "unit", "Kinesis stream", "CDC stream", "target"}
    assert [c["text"] for c in document["next"]["commands"]] == ["dfr start"]
    assert document["next"]["note"].startswith("start replication before")
    assert document["verdict"] == host_state.NOT_STARTED


def test_json_carries_the_block(world: World) -> None:
    world.kinesis = KinesisRead("denied", "access denied")
    document = json.loads(world.run(as_json=True)[1])
    assert document["next"]["where"] == "admin shell" and document["next"]["commands"] == []
    # The block's lines as printed (its schema is as before): the run inside the last if, its end last.
    assert document["next"]["lines"][-2:] == ["  DFR_TOOLS_ONLY=yes bash dfr-prepare.sh && ./dfr-run prepare --local",
                                              BLOCK_END]


def test_json_cannot_tell_exits_3(world: World) -> None:
    world.target = ReplicatorError("connection refused")
    code, text = world.run(as_json=True)
    document = json.loads(text)
    assert code == 3 and document["exit_code"] == 3 and document["ok"] is False
    assert document["data"]["state"] == "cannot_tell"


def test_the_activity_line_names_the_command(world: World) -> None:
    world.run()
    assert activity._notes == ["next: dfr start"]
    activity._notes.clear()
    world.target = prepared(world_cfg(world), started=True, lease=_lease(frozen=True))
    world.unit = _unit(enabled="disabled")
    world.run()
    assert activity._notes == ["next: dfr teardown"]


def test_every_state_is_in_the_design_order() -> None:
    assert len(next_cmd.STATES) == 21 and len(set(next_cmd.STATES)) == 21
    assert next_cmd.STATES[0] == "not_configured" and next_cmd.STATES[-1] == "stopped"


def test_the_rows_of_the_json_keep_their_numbers_when_a_state_is_added() -> None:
    """data.row is the number a script reads (F-5): the twenty states before batch F keep theirs,
    and no_access, tried before not_prepared, takes the next number."""
    before = ("not_configured", "config_invalid", "not_installed", "teardown_unfinished", "teardown_aws_next",
              "taken_down", "aws_missing", "cdc_not_active", "no_clone", "cannot_tell", "dropped",
              "rollback_unfinished", "frozen_enabled", "frozen", "return_to_dsql", "not_prepared",
              "config_changed", "running", "prepared", "stopped")
    assert [next_cmd.ROWS[state] for state in before] == list(range(1, 21))
    assert next_cmd.ROWS["no_access"] == 21 and sorted(next_cmd.ROWS.values()) == list(range(1, 22))
    assert next_cmd.STATES.index("no_access") < next_cmd.STATES.index("not_prepared")


def test_the_commands_printed_run_as_printed(world: World) -> None:
    """Every Command a state prints passes the D108 checks (with-yes, old names, run-check)."""
    cfg = world_cfg(world)
    found = [next_cmd.INSTALL, next_cmd.program_command(str(world.path), "status", "--watch")]
    for facts in (prepared(cfg), prepared(cfg, started=True), prepared(cfg, started=True, lease=_lease(frozen=True))):
        world.target = facts
        _, text = world.run(as_json=True)
        document = json.loads(text)
        from dsql_fallback_replicator.runnable import Command
        found += [Command(c["text"], c["where"], bool(c.get("confirmed"))) for c in document["next"]["commands"]]
    assert problems(found, tolerate=()) == []
    assert not any(command.confirmed for command in found)


def test_it_writes_nothing(world: World) -> None:
    """dfr alone under the read-only mode (S2): the hook refuses every write, and none is tried."""
    from dsql_fallback_replicator import readonly

    world.write()
    assert world.state_dir.is_dir() and world.log.parent.is_dir()
    before = sorted(p.relative_to(world.tmp) for p in world.tmp.rglob("*"))
    readonly.enter("alone")
    try:
        out = io.StringIO()
        code = next_cmd.run_next(config_path=str(world.path), service=True, out=out, now=NOW, probes=world.probes())
    finally:
        readonly.leave()
    assert code == 0 and readonly.refusals == []
    assert sorted(p.relative_to(world.tmp) for p in world.tmp.rglob("*")) == before


# ----------------------------------------------------------------------------- what other commands use


def _context(world: World) -> Any:
    world.write()
    return next_cmd._Context(config_path=str(world.path), service=world.service, now=NOW, probes=world.probes())


def test_decide_is_bare_dfr_s_answer(world: World) -> None:
    """configure's end after a write (G03) prints bare dfr's next: (``next_cmd.next_of``)."""
    answer = next_cmd.decide(_context(world))
    assert answer.state == "prepared" and answer.commands == (runnable.dfr("start"),)
    assert next_cmd.next_of(answer) == ["next: [host] start replication before 2026-12-08 05:59 UTC:", "    dfr start"]


def test_teardown_answer_is_rows_4_to_6_alone(world: World) -> None:
    """configure's refusal on a taken-down host (G03): what is left of a teardown, or None."""
    assert next_cmd.teardown_answer(_context(world)) is None
    world.teardown(NOW - timedelta(hours=1))
    answer = next_cmd.teardown_answer(_context(world))
    assert answer is not None and answer.state == "teardown_aws_next" and answer.headline == next_cmd.AWS_PART_STATE
    world.kinesis = KinesisRead("missing", "dfr-cdc does not exist")
    ctx = _context(world)
    answer = next_cmd.teardown_answer(ctx)
    assert answer is not None and answer.state == "taken_down" and answer.headline == next_cmd.TAKEN_DOWN
    assert answer.main == "dfr configure"
    assert ctx.reads["state directory"] == "teardown.json (host part 05:00 UTC)"
    (world.state_dir / TEARDOWN_FACTS).write_text("{}")
    answer = next_cmd.teardown_answer(_context(world))
    assert answer is not None and answer.state == "teardown_unfinished"


def test_the_first_start_s_deadline_is_one_helper() -> None:
    """host_state.start_deadline and start_label: bare dfr, check, status, verify and the clone's
    end say the first start's deadline the same way (G06, G07, G08)."""
    created = datetime(2026, 12, 1, 6, 0, tzinfo=utc)
    deadline = host_state.start_deadline(None, created, 168)
    assert deadline is not None and host_state.start_label(deadline) == "start replication before 2026-12-08 05:59 UTC"
    later = host_state.start_deadline(CUTOVER, created, 168)
    assert later is not None and later > deadline
    assert host_state.start_deadline(None, None, 168) is None and host_state.start_deadline(None, created, None) is None
    assert host_state.start_label(None) == host_state.START_ACTION == "start replication"


def test_line_1_never_wraps_and_never_passes_76_cells() -> None:
    """Conventions §1: the first shorter form that fits, else the last one cut with an ellipsis."""
    answer = next_cmd.Next("cannot_tell", "cannot tell: " + "x" * 90, exit_code=3)
    first = next_cmd.render(answer, config_path="/etc/dsql-fallback-replicator/config.yaml", service=True,
                            verbose=False, reads={}).splitlines()[0]
    assert len(first) == 76 and first.endswith("…") and first.startswith("cannot tell: xxx")
    answer = replace(answer, short=("cannot tell: shorter",))
    assert next_cmd.render(answer, config_path="/etc/dsql-fallback-replicator/config.yaml", service=True,
                           verbose=False, reads={}).splitlines()[0] == "cannot tell: shorter"
