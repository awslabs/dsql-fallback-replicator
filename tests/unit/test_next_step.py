# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``dfr`` alone (design §4): one test per state of §4.2, for the service's configuration and a
rehearsal's; the reads' time limit; the teardown superseded by a new setup; the tools prefix (S35)."""

from __future__ import annotations

import copy
import io
import json
import os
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
from dsql_fallback_replicator.cli.output import copy_marker, is_copy_marker, plain
from dsql_fallback_replicator.cli.surface import TOOLS_VERSION
from dsql_fallback_replicator.cli.teardown_cmd import TEARDOWN_FACTS, TEARDOWN_RECORD, TeardownRecord, record_json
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
    """The commands of the screen's next: and then: blocks, joined back from their wrapped lines."""
    found: list[str] = []
    lines = text.splitlines()
    for number, line in enumerate(lines):
        if not line.startswith("    ") or line.startswith("      "):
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
    world.config = None
    text = _expect(world, state="not_configured", first="no configuration yet:", command="dfr configure")
    # NEXT-3: the citation is never cut (output.glued); it goes on its own line whole.
    assert "next: write it from a few questions\n(getting started, Write the configuration):\n" in text
    assert world.calls == []


def test_not_configured_rehearsal(world: World) -> None:
    world.service, world.config = False, None
    text = _expect(world, state="not_configured", first="no configuration yet:", command=None)
    assert "(runbook, Rehearsal before the cut over)" in " ".join(text.split())


# ----------------------------------------------------------------------------- 2. invalid


def test_config_invalid(world: World) -> None:
    world.text = "source: 3\n"
    _expect(world, state="config_invalid", first="the configuration does not load:", command="dfr config")
    assert world.calls == []


def test_config_invalid_names_the_count_the_first_key_and_its_file(world: World) -> None:
    """NEXT-4 (the 2026-12-07 output review): "the configuration does not load: the configuration
    in <path> is invalid" said "the configuration" twice and neither what nor where."""
    world.write()
    world.drop_in("90-local.yaml", {"mapping": {"exclude_tabels": ["app.audit"]}}, NOW - timedelta(minutes=5))
    text = _expect(world, state="config_invalid", first="the configuration does not load:",
                   command="dfr config")
    assert text.splitlines()[:2] == ["the configuration does not load:",          # a clause (V2-03)
                                     "1 problem, mapping.exclude_tabels (config.d/90-local.yaml:2)"]
    (world.path.with_name("config.d") / "90-local.yaml").unlink()
    world.text = "source: 3\ntarget: 4\n"
    assert world.run()[1].startswith("the configuration does not load:\n"
                                     "2 problems, the first source (config.yaml:1)\n")
    world.text = "source: [\n"                      # not YAML: the error's own words
    assert world.run()[1].startswith("the configuration does not load: ")


def test_config_invalid_rehearsal(world: World) -> None:
    world.service, world.text = False, "source: 3\n"
    _expect(world, state="config_invalid", first="the configuration does not load:",
            command=_rehearsal_command(world, "config"))


# ----------------------------------------------------------------------------- 3. not installed


def test_not_installed(world: World) -> None:
    world.unit = _unit(load="not-found")
    _expect(world, state="not_installed", first="configured; the service is not installed",
            command="sudo sh ~/dfr/deploy/install.sh")


def test_not_installed_is_skipped_for_a_rehearsal(world: World) -> None:
    world.service, world.unit = False, _unit(load="not-found")
    _expect(world, state="prepared", first="prepared (init passed at 2026-12-02 03:10 UTC); replication not started",
            command=_rehearsal_command(world, "run"))


# ----------------------------------------------------------------------------- 4. a teardown stopped halfway


def test_teardown_unfinished(world: World) -> None:
    (world.state_dir / TEARDOWN_FACTS).write_text("{}")
    text = _expect(world, state="teardown_unfinished", first="a teardown stopped halfway:", command="dfr teardown")
    assert "(it shows what is left, then asks)" in text


def test_teardown_unfinished_rehearsal_cannot_tell(world: World) -> None:
    world.service = False
    (world.state_dir / TEARDOWN_FACTS).write_text("{}")
    _expect(world, state="teardown_unfinished", first="cannot tell: a teardown stopped halfway", command=None,
            code=3)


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
    text = _expect(world, state="teardown_unfinished", first="a teardown stopped halfway:",
                   command=_own_teardown(world))
    assert "dfr teardown" not in text and "sudo -u dfr" not in text, text


# ----------------------------------------------------------------------------- 5., 6. taken down


def test_teardown_aws_part_next(world: World) -> None:
    world.teardown(NOW - timedelta(hours=1))
    # A moment of today is its time, as output.when writes it (STYLE rule 4).
    text = _expect(world, state="teardown_aws_next", first="the host part was taken down at 05:00 UTC (dfr teardown)",
                   command="cd ~/dfr-setup && ./dfr-run teardown")
    assert "next: [admin shell] take the AWS part down\n(getting started, Taking the fallback down):\n" in text
    assert "a new fallback" not in text, text           # the AWS part reads the configuration (re-test P-3)
    assert "target" not in world.calls


def test_teardown_aws_part_next_rehearsal(world: World) -> None:
    world.service = False
    world.teardown(NOW - timedelta(hours=1))
    text = _expect(world, state="teardown_aws_next", first="the host part was taken down at 05:00 UTC (this file's "
                   "own teardown)", command="cd ~/dfr-setup && ./dfr-run teardown-rehearsal")
    # Never dfr teardown, the service's, for a host part dfr teardown cannot take down (the review
    # of the safety batch, W2); the service's own keeps it (V2-01).
    assert "(dfr teardown)" not in text and "(dfr teardown)" not in world.run(as_json=True)[1], text


def test_teardown_aws_part_next_when_aws_is_out_of_reach(world: World) -> None:
    world.teardown(NOW - timedelta(hours=1))
    world.kinesis = KinesisRead("unreachable", "cannot read the Kinesis stream (timeout)")
    _expect(world, state="teardown_aws_next", first="the host part was taken down",
            command="cd ~/dfr-setup && ./dfr-run teardown")


@pytest.mark.parametrize("canary", [None, "unchecked"])
def test_a_rehearsal_s_teardown_on_the_service_s_stream(world: World, canary: Optional[str]) -> None:
    """A rehearsal's host part on the service's Kinesis stream (kept_shared): the stream is the
    service's and stays there, and the host cannot read the clone or its security group, so the
    next step is the AWS part (which deletes only those two), then the rehearsal's files (the
    runbook's rehearsal step 7); never "taken down" from the stream, nor the canary first: the
    service's host keeps its policies, and the canary is the service's too."""
    world.service = False
    world.teardown(NOW - timedelta(hours=1), canary=canary, kept_shared=True)
    text = _expect(world, state="teardown_aws_next", first="the host part was taken down at 05:00 UTC (this file's "
                   "own teardown)", command="cd ~/dfr-setup && ./dfr-run teardown-rehearsal")
    assert "(dfr teardown)" not in text, text
    assert ("next: [admin shell] take the AWS part down (only the clone and its security\n"
            "group: the service uses the rest), then delete rehearsal.yaml and\n"
            "rehearsal.d/ (runbook, Rehearsal before the cut over):\n") in text, text
    assert "canary" not in text and "taken down:" not in text, text
    assert rendered_problems(text, strict_width=True) == [], text
    # The stream gone too (the service taken down as well) says nothing more of the rehearsal's part.
    world.kinesis = KinesisRead("missing", f"Kinesis stream {KINESIS_ARN} does not exist")
    _expect(world, state="teardown_aws_next", first="the host part was taken down",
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
    text = _expect(world, state="teardown_aws_next", first="the host part was taken down at 05:00 UTC (this file's "
                   "own teardown); it did not drop the DSQL canary", command=_own_teardown(world))
    assert "sudo -u dfr" not in text and "(dfr teardown)" not in text, text


@pytest.mark.parametrize("service", [True, False])
def test_taken_down(world: World, service: bool) -> None:
    world.service = service
    world.teardown(NOW - timedelta(hours=1))
    world.kinesis = KinesisRead("missing", f"Kinesis stream {KINESIS_ARN} does not exist")
    text = _expect(world, state="taken_down", first="taken down: both parts are done; nothing is left to do",
                   command=None)
    # The closing sentence, then for the service the More line of a new fallback (re-test P-3), no
    # next: without a command (V2-10 a); --verbose has the host part's time and how the stream
    # reads, --json the note as it was.
    lines = text.splitlines()
    assert "next:" not in text, text
    if service:
        assert lines == ["taken down: both parts are done; nothing is left to do", "",
                         next_cmd.NEW_FALLBACK_MORE], text
    else:
        # A rehearsal is made again under a new name: its title above the headline, no More line.
        assert lines[-1] == "taken down: both parts are done; nothing is left to do" and "More:" not in text, text
    verbose = world.run(verbose=True)[1]
    assert "teardown.json (host part 05:00 UTC)" in verbose and "does not exist" in verbose, verbose
    if service:
        assert verbose.splitlines()[-1] == next_cmd.NEW_FALLBACK_MORE, verbose      # after the reads
    else:
        assert "More:" not in verbose, verbose
    document = json.loads(world.run(as_json=True)[1])
    assert document["next"] == {"note": "nothing is left for the tool to do (getting started, Taking the fallback "
                                        "down)", "commands": []}
    assert document["verdict"] == "taken down: both parts are done; nothing is left to do"
    assert "More" not in json.dumps(document), document


@pytest.mark.parametrize("canary, why", [("unchecked", "DSQL did not answer"), ("failed", "a statement failed")])
def test_a_canary_the_host_part_did_not_drop_comes_before_the_aws_part(world: World, canary: str, why: str) -> None:
    """The host part finished without dropping the DSQL canary (F2): dfr alone gives the host part
    again, which drops it while the host still has its policies, never the AWS part, which deletes
    them (the review of 2026-12-08, R2-1); once the AWS part ran, the canary is the DSQL admin
    role's."""
    world.teardown(NOW - timedelta(hours=1), canary=canary)
    text = _expect(world, state="teardown_aws_next", first="the host part was taken down at 05:00 UTC",
                   command="dfr teardown")
    assert f"it did not drop the DSQL canary ({why})" in " ".join(text.split()), text
    assert "./dfr-run teardown" not in text
    world.kinesis = KinesisRead("missing", f"Kinesis stream {KINESIS_ARN} does not exist")
    text = _expect(world, state="taken_down", first="taken down: both parts are done", command=None)
    # The leftover that needs a person is a ! item, and no next: without a command (V2-10 a).
    assert text == ("taken down: both parts are done\n"
                    "  ! canary  the host part did not drop the DSQL canary: the DSQL admin role\n"
                    "            drops it, unless another replicator on the cluster still writes\n"
                    "            it (getting started, Taking the fallback down)\n"), text
    assert rendered_problems(text, strict_width=True, tolerate=()) == [], text
    note = json.loads(world.run(as_json=True)[1])["next"]["note"]
    assert note.startswith("the DSQL canary may be left in DSQL (the host part did not drop it), for the DSQL admin")
    assert "nothing is left for the tool to do" not in note


# ----------------------------------------------------------------------------- 7. the AWS resources missing


# The admin shell's blocks end in this line at the commands' indent; their run is inside the last
# if, two columns deeper (the block stops at its first failure, the 2026-12-07 hands-on test).
BLOCK_END = 'else echo "nothing ran: no whole script came from the host"; false; fi'


def test_aws_missing_prints_the_bootstrap_block(world: World) -> None:
    world.kinesis = KinesisRead("denied", f"access to Kinesis stream {KINESIS_ARN} was denied")
    text = _expect(world, state="aws_missing", first="not yet: the AWS preparation is not done (the host",
                   command=BLOCK_END)
    # It writes this host's tools from the packed script, then hands it to them (the tools-2
    # branch of M1 is gone with the packed transport: a block newer than its host is refused).
    assert "      DFR_TOOLS_ONLY=yes bash dfr-prepare.sh && ./dfr-run prepare --local" in text.splitlines()
    assert "dfr-tools 2" not in text and "setup --packed" in text
    # Before any preparation the denial is "no access", which the preparation grants (NEXT-2):
    # "(AccessDenied)" sent the operator to IAM. The words are status's, init's and check's for the
    # state (V2-01: one wording per state); how dfr knows is --verbose's, in the Kinesis stream's row.
    assert text.splitlines()[:2] == [
        "not yet: the AWS preparation is not done (the host has no access to the",
        "Kinesis stream dfr-cdc)"]
    assert "AccessDenied" not in text and "grants it" not in text
    # The words of configure's NEXT_SETUP, and of status, init and check before the preparation (NS1),
    # in 2 lines (V2-10 c): no "paste this block", which the markers say.
    assert ("next: [admin shell] create the AWS resources, with admin AWS credentials, on\n"
            "your PC or in CloudShell (getting started, Create the AWS resources):\n") in text  # CONF-1, CRIT-10
    verbose = " ".join(world.run(verbose=True)[1].split())
    assert f"Kinesis stream access to Kinesis stream {KINESIS_ARN} was denied; the preparation grants it" in verbose
    reads = json.loads(world.run(as_json=True)[1])["data"]["reads"]
    assert reads["Kinesis stream"].endswith("was denied; the preparation grants it")
    assert f"    I={INSTANCE} R=ap-northeast-2" in text.splitlines()
    assert "cdc" not in world.calls


def test_after_a_setup_an_access_denied_is_named(world: World) -> None:
    """With a preparation line, the denial is a real permission problem (NEXT-2): it says so."""
    world.setup_line(NOW - timedelta(days=1))
    world.kinesis = KinesisRead("denied", f"access to Kinesis stream {KINESIS_ARN} was denied")
    text = _expect(world, state="aws_missing", first="not yet: the AWS preparation is not done (the host",
                   command="cd ~/dfr-setup && ./dfr-run prepare")
    assert "Kinesis stream dfr-cdc: AccessDenied)" in " ".join(text.split())


@pytest.mark.parametrize("form", [None, "prepare", "aws"])
def test_aws_missing_after_a_setup_runs_it_again(world: World, form: Optional[str]) -> None:
    """dfr setup alone (what the admin shell sends), dfr setup prepare, and dfr setup aws (the old
    name, before the 2026-12-07 hands-on test): each is the preparation's line."""
    world.setup_line(NOW - timedelta(days=1), form=form)
    world.kinesis = KinesisRead("missing", f"Kinesis stream {KINESIS_ARN} does not exist")
    _expect(world, state="aws_missing", first="not yet: the AWS preparation is not done (the host",
            command="cd ~/dfr-setup && ./dfr-run prepare")


def test_aws_missing_after_a_terminal_s_dfr_setup_still_prints_the_bootstrap_block(world: World) -> None:
    """dfr setup typed in a terminal on the host shows the bootstrap block, not the script: its
    line is no preparation, so the next step is still the block, not ./dfr-run prepare (the
    2026-12-07 output review, CRIT-04)."""
    world.setup_line(NOW - timedelta(days=1), tools=None, shown=True)
    world.kinesis = KinesisRead("missing", f"Kinesis stream {KINESIS_ARN} does not exist")
    text = _expect(world, state="aws_missing", first="not yet: the AWS preparation is not done (the host",
                   command=BLOCK_END)
    assert "      DFR_TOOLS_ONLY=yes bash dfr-prepare.sh && ./dfr-run prepare --local" in text.splitlines()


def test_aws_missing_when_no_cdc_stream_delivers(world: World) -> None:
    world.setup_line(NOW - timedelta(days=1))
    world.cdc = CdcRead((), "none delivers to the Kinesis stream")
    text = _expect(world, state="aws_missing", first="not yet: the AWS preparation is not done (no CDC stream",
                   command="cd ~/dfr-setup && ./dfr-run prepare")
    assert "no CDC stream of cluster exampleclusterid0123456789 delivers" in " ".join(text.split())


def test_aws_missing_rehearsal(world: World) -> None:
    world.service = False
    world.kinesis = KinesisRead("denied", "access denied")
    text = _expect(world, state="aws_missing", first="not yet: the AWS preparation is not done", command=BLOCK_END)
    lines = text.splitlines()
    run = lines.index("      DFR_TOOLS_ONLY=yes bash dfr-prepare-rehearsal.sh && \\")
    assert lines[run + 1] == "        ./dfr-run prepare-rehearsal --local"
    world.setup_line(NOW - timedelta(days=1))
    _expect(world, state="aws_missing", first="not yet: the AWS preparation is not done",
            command="cd ~/dfr-setup && ./dfr-run prepare-rehearsal")


# ----------------------------------------------------------------------------- 8. the CDC stream not ACTIVE


def test_a_failed_cdc_stream_prints_dfr_run_stream(world: World) -> None:
    world.cdc = _cdc("FAILED")
    text = _expect(world, state="cdc_not_active", first="the CDC stream is FAILED (the role was deleted)",
                   command="cd ~/dfr-setup && ./dfr-run stream")
    assert "no change reaches" in text
    # The stream's 26-character id is --verbose's (V2-01), in its CDC stream row.
    assert "a1b2c3d4e5f6a7b8c9d0e1f2a3" not in text
    assert "a1b2c3d4e5f6a7b8c9d0e1f2a3 FAILED" in world.run(verbose=True)[1]


def test_a_failed_cdc_stream_after_the_start_cites_the_runbook(world: World) -> None:
    world.cdc = _cdc("DELETED")
    world.target = prepared(world_cfg(world), started=True)
    text = _expect(world, state="cdc_not_active", first="the CDC stream is DELETED",
                   command="cd ~/dfr-setup && ./dfr-run stream")
    assert "(runbook, CDC stream FAILED)" in text


def test_a_failed_cdc_stream_rehearsal(world: World) -> None:
    world.service, world.cdc = False, _cdc("FAILED")
    _expect(world, state="cdc_not_active", first="is FAILED", command="cd ~/dfr-setup && ./dfr-run stream-rehearsal")


def world_cfg(world: World) -> ReplicatorConfig:
    world.write()
    return world.cfg()


# ----------------------------------------------------------------------------- 9. no clone yet


def test_no_clone_yet(world: World) -> None:
    world.clone_of()
    # status's words for the state (V2-01), and what dfr read besides (mockup 0 of the visual style v2).
    text = _expect(world, state="no_clone", first="not yet: no clone (it is made on the cut over day); the "
                   "preparation is done", command="cd ~/dfr-setup && ./dfr-run clone")
    assert ("next: [admin shell] create the clone once the migration's replication has\n"
            "stopped (getting started, Create the clone):\n") in text
    assert "target" not in world.calls             # no connection to a clone that does not exist


def test_dfr_alone_cites_the_title_whatever_guide_is_installed(world: World, tmp_path: Path,
                                                               monkeypatch: pytest.MonkeyPatch) -> None:
    """Re-test batch 3, Q-24 (decision A): every screen cites the guide by title only (D31), dfr
    alone too, whatever guide this host has installed; this reverses other23 (D24), which numbered
    dfr alone's citations from the installed guide."""
    from dsql_fallback_replicator.cli import topics

    docs = tmp_path / "docs"
    docs.mkdir()
    (docs / topics.GUIDE).write_text("# Getting started\n\n## Part C. Cut over day\n\n"
                                     "### Step 5. Create the clone [admin shell]\n\ntext\n", encoding="utf-8")
    monkeypatch.setattr(topics, "DOCS", str(docs))
    world.clone_of()
    text = _expect(world, state="no_clone", first="not yet: no clone", command="cd ~/dfr-setup && ./dfr-run clone")
    assert "stopped (getting started, Create the clone):\n" in text
    assert "Step 5" not in text


def test_no_clone_yet_rehearsal(world: World) -> None:
    world.service = False
    world.clone_of()
    _expect(world, state="no_clone", first="not yet: no clone", command="cd ~/dfr-setup && ./dfr-run clone-rehearsal")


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


# With the action's citation (the review of batch D, D-UX-11).
CLONE_RUNNING = ("next: [admin shell] the clone's script was fetched at 05:48 UTC (12m ago)\n"
                 "and may still run; let it end, or if it stopped, run it again in the same\n"
                 "admin shell (getting started, Create the clone):\n    cd ~/dfr-setup && ./dfr-run clone\n")


def test_no_clone_yet_while_its_script_runs_says_when_it_was_fetched(world: World) -> None:
    """other20 of the 2026-12-09 CLI benchmark (D42): a clone's script fetched less than 60 minutes
    ago may still run (a clone takes tens of minutes, the drop-in comes at its end): the note says
    when, from the activity log's line, and the same command runs it again. No "by" (the log's user
    is the host's, root)."""
    world.clone_of()
    at = _clone_fetched(world, timedelta(minutes=12))
    assert at.strftime("%H:%M") == "05:48"
    text = _expect(world, state="no_clone", first="not yet: no clone", command="cd ~/dfr-setup && ./dfr-run clone")
    assert CLONE_RUNNING in text and "root" not in text and "create the clone once" not in text
    assert all(len(line) <= 76 for line in text.splitlines())
    _, document = world.run(as_json=True)
    assert json.loads(document)["next"]["note"] == ("the clone's script was fetched at 05:48 UTC (12m ago) and "
                                                    "may still run; let it end, or if it stopped, run it again in "
                                                    "the same admin shell (getting started, Create the clone)")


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
    assert ("fetched at" in text) == (case == "earlier failed"), text
    if case not in ("the drop-in", "earlier failed"):
        assert "create the clone once the migration's replication has" in text


def test_a_rehearsal_s_clone_script_is_noted_on_its_own_screen_only(world: World) -> None:
    """D42: the clone's line names another configuration's file (activity.FOR_FILE), so the
    rehearsal's screen notes its own clone script, and not the service's."""
    world.service = False
    world.clone_of()
    _clone_fetched(world, timedelta(minutes=12))                      # the service's
    _, text = world.run()
    assert "fetched at" not in text
    _clone_fetched(world, timedelta(minutes=5), config=os.path.abspath(world.path))
    text = _expect(world, state="no_clone", first="not yet: no clone",
                   command="cd ~/dfr-setup && ./dfr-run clone-rehearsal")
    assert "the clone's script was fetched at 05:55 UTC (5m ago)" in " ".join(text.split())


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


# dfr alone's More: line for a new admin shell (batch C, benchmark rank 7 (c), STYLE rule 36): the
# service's words; a rehearsal's name its file (runnable.new_shell_more).
# Where it runs first (batch C's review, C-UX-6): the step above it is the admin shell's.
NEW_SHELL_MORE = ["More: on this host, dfr setup tools (the block that writes ~/dfr-setup on a",
                  "      new admin shell: another PC or person, or CloudShell in",
                  "      another Region)"]
DIM = "\x1b[2m"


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
def test_an_admin_shell_step_ends_with_the_block_for_a_new_admin_shell(world: World, step: str,
                                                                       service: bool) -> None:
    """An admin-shell step without a block ends with one dim More: line, a section of its own
    (D10): ``dfr setup tools`` writes ~/dfr-setup on a new admin shell; a rehearsal's names its
    file. It is no command (indent 0, hang 6: none at indent 4), and --json is unchanged."""
    world.service = service
    _admin_shell_step(world, step)
    code, text = world.run()
    assert code == 0, text
    _check_screen(text)
    lines = text.splitlines()
    commands = _command_lines(text)
    assert commands and commands[-1].endswith(f"./dfr-run {step}" + ("" if service else "-rehearsal")), text
    if service:
        assert lines[-4:] == ["", *NEW_SHELL_MORE], text
    else:
        start = next(n for n, line in enumerate(lines) if line.startswith("More: "))
        assert lines[start - 1] == "" and all(line.startswith("      ") for line in lines[start + 1:]), text
        assert " ".join(" ".join(lines[start:]).split()) == (
            f"More: on this host, setup tools of {os.path.abspath(world.path)} ({runnable.NEW_SHELL})")
    assert sum(line.startswith("More:") for line in lines) == 1, text
    # In color the whole line is dim after its indent, one span a line (V2-11), the same words.
    out = io.StringIO()
    next_cmd.run_next(config_path=str(world.path), service=world.service, out=out, now=NOW, probes=world.probes(),
                      color=True)
    painted = out.getvalue().rstrip("\n").splitlines()
    more = next(n for n, line in enumerate(painted) if "More: " in line)
    assert [plain(line) for line in painted[more:]] == lines[more - len(painted):], painted
    assert all(line.lstrip().startswith(DIM) and line.count(DIM) == 1 for line in painted[more:]), painted[more:]
    document = world.run(as_json=True)[1]
    assert "More:" not in document and "setup tools" not in document


def _another_world(world: World, name: str) -> World:
    (world.tmp / name).mkdir()
    return World(world.tmp / name)


def test_no_more_line_with_the_tools_only_block_or_on_the_host(world: World) -> None:
    """The tools-only block already writes the tools: no More: line with it (D10), nor with the
    bootstrap block, nor for a step on the host; once both parts are done, only the More line of a
    new fallback (re-test P-3)."""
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
    done.kinesis = KinesisRead("missing", f"Kinesis stream {KINESIS_ARN} does not exist")
    text = done.run()[1]
    assert "setup tools" not in text and text.splitlines()[-1] == next_cmd.NEW_FALLBACK_MORE, text


# ----------------------------------------------------------------------------- 10. cannot tell


def test_a_target_that_does_not_answer_cannot_tell(world: World) -> None:
    world.target, world.timeout = "hang", 0.2
    text = _expect(world, state="cannot_tell", first="cannot tell: the target does not answer", command="dfr check",
                   code=3)
    assert "timed out after 0.2s" in " ".join(text.split())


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
    AccessDenied's always is, so neither the screen nor --verbose said why the secret was not read."""
    world.target = ReplicatorError(f"cannot read secret {SECRET}", why=DENIED)
    text = _expect(world, state="cannot_tell", first="cannot tell: the target cannot be read", command="dfr check",
                   code=3)
    assert text.splitlines()[:3] == ["cannot tell: the target cannot be read: cannot read secret", SECRET,
                                     "(AccessDeniedException)"]
    verbose = world.run(verbose=True)[1]
    flat = " ".join(verbose.split())
    assert f"target cannot read secret {SECRET}: {DENIED}" in flat
    row = verbose[verbose.index("  target "):].split("\nnext:")[0].splitlines()
    assert len(row) > 3 and all(len(line) <= 76 or len(line.split()) == 1 for line in row), row
    _, document = world.run(as_json=True)
    assert json.loads(document)["data"]["reads"]["target"] == f"cannot read secret {SECRET}: {DENIED}"


@pytest.mark.parametrize("read, skipped", [
    ("target", 0),          # the target's read (row 9 on)
    ("kinesis", 0),         # a teardown's record: the Kinesis stream alone (_timed)
    ("_aws", 0),            # the AWS read: the Kinesis stream, then the CDC streams
    ("target", 1),          # row 8 (a CDC stream FAILED): its note waits on the target read again
])
def test_ctrl_c_while_a_read_waits_is_the_command_s(world: World, monkeypatch: pytest.MonkeyPatch, read: str,
                                                    skipped: int) -> None:
    """Ctrl-C while dfr waits on a read goes through to main() (``interrupted``, exit 130), never a
    read that "cannot tell": two of the waits caught BaseException and swallowed it (STYLE rule 8;
    the 2026-12-07 output review, FOUND's note on next_cmd)."""
    if read == "kinesis":
        world.teardown(NOW - timedelta(hours=1))
    else:
        world.clone()
    if skipped:
        world.cdc = _cdc("FAILED")
    real_init, real_result = next_cmd._Read.__init__, next_cmd._Read.result
    waits: list[str] = []

    def init(self: Any, function: Any, *args: Any) -> None:
        self.name = getattr(function, "__name__", "")
        real_init(self, function, *args)

    def result(self: Any, timeout: float) -> Any:
        waits.append(self.name)
        if self.name == read and waits.count(read) > skipped:
            raise KeyboardInterrupt
        return real_result(self, timeout)

    monkeypatch.setattr(next_cmd._Read, "__init__", init)
    monkeypatch.setattr(next_cmd._Read, "result", result)
    with pytest.raises(KeyboardInterrupt):
        world.run()
    assert waits.count(read) == skipped + 1, waits


def test_cannot_tell_rehearsal(world: World) -> None:
    world.service, world.target = False, ReplicatorError("connection refused")
    _expect(world, state="cannot_tell", first="cannot tell", command=_rehearsal_command(world, "check"), code=3)


def test_aws_that_does_not_answer_cannot_tell_before_a_start(world: World) -> None:
    world.kinesis, world.timeout = "hang", 0.2
    text = _expect(world, state="cannot_tell", first="cannot tell: AWS does not answer", command="dfr check", code=3)
    assert "timed out after 0.2s" in " ".join(text.split())


def test_aws_that_does_not_answer_still_tells_a_frozen_target(world: World) -> None:
    world.kinesis, world.timeout = "hang", 0.2
    world.unit = _unit(enabled="disabled")
    world.target = prepared(world_cfg(world), started=True, lease=_lease(frozen=True))
    _expect(world, state="frozen", first="frozen by rollback", command="dfr teardown")


def test_an_aws_outage_cannot_tell_a_start_but_tells_a_running_run(world: World) -> None:
    world.kinesis = KinesisRead("unreachable", "cannot read the Kinesis stream (ConnectTimeoutError)")
    _expect(world, state="cannot_tell", first="cannot tell: the Kinesis stream dfr-cdc cannot be read",
            command="dfr check", code=3)
    world.unit = _unit("active", pid=41234)
    world.target = prepared(world_cfg(world), started=True, lease=_lease(held=True))
    os.utime(world.path, ((NOW - timedelta(days=1)).timestamp(),) * 2)
    world.write = lambda: None                       # type: ignore[method-assign]
    _expect(world, state="running", first="replication is running", command="dfr status")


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
    assert out.getvalue().startswith("prepared (init passed"), out.getvalue()


@pytest.mark.parametrize("aws", ["cdc failed", "kinesis missing", "no cdc stream"])
def test_a_frozen_target_comes_before_the_aws_resources(world: World, aws: str) -> None:
    """After a rollback replication reads no stream: what is left of the rollback, not a new stream."""
    world.setup_line(NOW - timedelta(days=1))
    if aws == "cdc failed":
        world.cdc = _cdc("FAILED")
    elif aws == "kinesis missing":
        world.kinesis = KinesisRead("missing", f"Kinesis stream {KINESIS_ARN} does not exist")
    else:
        world.cdc = CdcRead((), "none delivers to the Kinesis stream")
    cfg = world_cfg(world)
    world.target = prepared(cfg, started=True, lease=_lease(frozen=True),
                            unfinished_apply=UnfinishedApply(datetime(2026, 12, 4, 10, 3, tzinfo=utc), ("sequences",)))
    _expect(world, state="rollback_unfinished", first="the rollback of 2026-12-04 10:03 UTC did not finish",
            command="dfr rollback")
    world.target = prepared(cfg, started=True, lease=_lease(frozen=True))
    _expect(world, state="frozen_enabled", first="frozen by rollback", command="dfr stop --disable")
    world.target = prepared(cfg, started=True)                       # not frozen: the AWS rows stand
    text = _expect(world, state="cdc_not_active" if aws == "cdc failed" else "aws_missing",
                   first="the CDC stream" if aws == "cdc failed" else "not yet: the AWS preparation",
                   command="cd ~/dfr-setup && ./dfr-run " + ("stream" if aws == "cdc failed" else "prepare"))
    assert "dfr rollback" not in text


def test_a_target_that_does_not_answer_leaves_the_aws_rows_standing(world: World) -> None:
    world.cdc, world.target, world.timeout = _cdc("FAILED"), "hang", 0.2
    _expect(world, state="cdc_not_active", first="the CDC stream", command="cd ~/dfr-setup && ./dfr-run stream")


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


# ----------------------------------------------------------------------------- 11. dropped


def _drop(world: World, *, frozen: bool = True) -> None:
    cfg = world_cfg(world)
    host_state.write_drop_marker(world.state_dir, host_state.DropMarker(
        datetime(2026, 12, 5, 8, 0, tzinfo=utc), "jdoe", frozen, cfg.target.host, cfg.target.effective_port,
        cfg.target.database))


def test_dropped(world: World) -> None:
    _drop(world)
    world.target = TargetFacts(0, LATEST)
    text = _expect(world, state="dropped", first="the replication state of this target was dropped at 2026-12-05",
                   command="dfr config set baseline.mode=snapshot baseline.start=at-timestamp "
                           "baseline.cutover_at=2026-12-05T08:00:00Z")
    assert "rebuild it from DSQL; this is the first step\n(runbook, Returning to DSQL after a rollback):" in text


def test_dropped_rehearsal(world: World) -> None:
    world.service = False
    _drop(world)
    world.target = TargetFacts(0, LATEST)
    _expect(world, state="dropped", first="was dropped at",
            command=_rehearsal_command(world, "config", "set", "baseline.mode=snapshot", "baseline.start=at-timestamp",
                                       "baseline.cutover_at=2026-12-05T08:00:00Z"))


def test_a_drop_superseded_by_a_new_clone_does_nothing(world: World) -> None:
    _drop(world)
    world.clone(at=datetime(2026, 12, 6, 0, 0, tzinfo=utc))
    world.target = TargetFacts(0, LATEST)
    _expect(world, state="not_prepared", first="the clone is in the configuration", command="dfr start")


# ----------------------------------------------------------------------------- 12.–14. frozen


def test_a_rollback_not_finished(world: World) -> None:
    cfg = world_cfg(world)
    world.target = prepared(cfg, started=True, lease=_lease(frozen=True),
                            unfinished_apply=UnfinishedApply(datetime(2026, 12, 4, 10, 3, tzinfo=utc),
                                                             ("sequences", "triggers")))
    text = _expect(world, state="rollback_unfinished", first="the rollback of 2026-12-04 10:03 UTC did not finish",
                   command="dfr rollback")
    assert "2 steps are left (sequences, triggers)" in " ".join(text.split())
    assert "next: finish it (it shows what is left, then asks):" in text


def test_a_rollback_not_finished_rehearsal(world: World) -> None:
    world.service = False
    world.target = prepared(world_cfg(world), started=True, lease=_lease(frozen=True),
                            unfinished_apply=UnfinishedApply(datetime(2026, 12, 4, 10, 3, tzinfo=utc), ()))
    _expect(world, state="rollback_unfinished", first="did not finish", command=_rehearsal_command(world, "rollback"))


def test_frozen_and_enabled(world: World) -> None:
    world.target = prepared(world_cfg(world), started=True, lease=_lease(frozen=True))
    text = _expect(world, state="frozen_enabled", first="frozen by rollback at 2026-12-04 10:03 UTC (jdoe: DSQL",
                   command="dfr stop --disable")
    assert "next: keep run off at boot:" in text


def test_frozen(world: World) -> None:
    world.unit = _unit(enabled="disabled")
    world.target = prepared(world_cfg(world), started=True, lease=_lease(frozen=True))
    text = _expect(world, state="frozen", first="frozen by rollback", command="dfr teardown")
    assert "when the application runs on the target and the fallback is no longer" in text


def test_frozen_rehearsal(world: World) -> None:
    world.service = False
    world.target = prepared(world_cfg(world), started=True, lease=_lease(frozen=True))
    text = _expect(world, state="frozen", first="frozen by rollback", command=None)
    # Nothing to run: a closing sentence on the headline, no next: (V2-10 a); --json keeps the note.
    assert text.endswith("the target is the application's database; nothing to run\n") and "next:" not in text
    assert json.loads(world.run(as_json=True)[1])["next"]["note"] == "nothing to run: the target is frozen"


# ----------------------------------------------------------------------------- 15. unfrozen, not rebuilt


def _marker() -> ReturnToDsql:
    return ReturnToDsql(datetime(2026, 12, 5, 10, 0, tzinfo=utc), "jdoe", "back to DSQL")


def test_unfrozen_not_rebuilt_first_step(world: World) -> None:
    world.target = prepared(world_cfg(world), started=True, marker=_marker())
    text = _expect(world, state="return_to_dsql", first="replication was unfrozen at 2026-12-05 10:00 UTC",
                   command="dfr config set baseline.mode=snapshot baseline.start=at-timestamp "
                           "baseline.cutover_at=2026-12-05T10:00:00Z")
    assert "step 1 of 5, which asks first" in " ".join(text.split())


def test_unfrozen_with_the_baseline_set_next_is_init(world: World) -> None:
    assert world.config is not None
    world.config["baseline"] = {"mode": "snapshot", "start": "at-timestamp", "cutover_at": "2026-12-05T10:00:00Z"}
    world.target = prepared(world_cfg(world), started=True, marker=_marker())
    text = _expect(world, state="return_to_dsql", first="replication was unfrozen", command="dfr init")
    assert "step 2 of 5" in " ".join(text.split())


def test_unfrozen_rehearsal(world: World) -> None:
    world.service = False
    world.target = prepared(world_cfg(world), started=True, marker=_marker())
    _expect(world, state="return_to_dsql", first="replication was unfrozen",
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
    text = _expect(world, state="not_prepared", first="the target is not prepared yet", command="dfr start")
    assert why in " ".join(text.split())
    assert "on the cut over day, once the migration's replication has stopped" in " ".join(text.split())


def test_not_prepared_after_the_start(world: World) -> None:
    world.target = prepared(world_cfg(world), started=True, identity=None)
    text = _expect(world, state="not_prepared", first="the target is not prepared yet", command="dfr start")
    assert "(it shows what init changes, then asks)" in " ".join(text.split())


def test_not_prepared_with_the_clone(world: World) -> None:
    world.clone()
    world.target = TargetFacts(0, LATEST)
    text = _expect(world, state="not_prepared",
                   first="the clone is in the configuration (cutover_at 2026-12-03 04:59:00 UTC);",
                   command="dfr start")
    assert "next: prepare it and start replication (it shows what it changes,\nthen asks):" in text


def test_not_prepared_rehearsal(world: World) -> None:
    world.service, world.target = False, TargetFacts(0, LATEST)
    _expect(world, state="not_prepared", first="not prepared", command=_rehearsal_command(world, "init"))


@pytest.mark.parametrize("clone, started", [(True, False), (False, True), (True, True)])
def test_an_older_schema_says_its_migration_is_one_way(world: World, clone: bool, started: bool) -> None:
    """rank 14 (1) of the 2026-12-09 CLI benchmark (batch C): after an upgrade the step migrates
    _dfr_meta, which the older version cannot read after; said before the question does, with
    the clone in the configuration or once replication started (no "on the cut over day": the
    cut over is behind it)."""
    if clone:
        world.clone()
    world.target = replace(TargetFacts(LATEST - 1, LATEST), started=started)
    text = _expect(world, state="not_prepared",
                   first="the clone is in the configuration" if clone else "the target is not prepared yet",
                   command="dfr start")
    flat = " ".join(text.split())
    assert clone or f"_dfr_meta is at schema version {LATEST - 1}; this version needs {LATEST}" in flat
    assert ("next: migrate _dfr_meta and start replication, one way: an older version cannot read it after "
            "(it shows what init changes, then asks): dfr start") in flat
    assert "cut over day" not in flat and "prepare it" not in flat


def test_an_older_schema_before_the_cut_over_keeps_its_timing(world: World) -> None:
    """Batch C's review (C-REV-1, C-UX-1): a _dfr_meta an older build's init (or a DBA's setup
    ddl) made, replication never started and no clone configured (a target of your own): the
    step is still the cut over day's, now with its one-way migration; start and init still ask
    whether the migration has finished."""
    world.target = TargetFacts(LATEST - 1, LATEST)
    text = _expect(world, state="not_prepared", first="the target is not prepared yet", command="dfr start")
    assert ("next: on the cut over day, once the migration's replication has stopped, migrate _dfr_meta and start "
            "replication, one way: an older version cannot read it after (it shows what init changes and asks): "
            "dfr start") in " ".join(text.split())


def test_a_rehearsal_s_older_schema_says_its_init_is_one_way(world: World) -> None:
    world.service, world.target = False, TargetFacts(LATEST - 1, LATEST)
    text = _expect(world, state="not_prepared", first="not prepared", command=_rehearsal_command(world, "init"))
    assert ("next: migrate _dfr_meta with its init, one way: an older version cannot read it after (it shows what "
            "init changes, then asks):") in " ".join(text.split())


@pytest.mark.parametrize("service", [True, False])
def test_a_newer_schema_needs_the_build_that_wrote_it(world: World, service: bool) -> None:
    """D17 of batch C: a _dfr_meta written by a newer build is no step of this one (its init and
    start refuse it, dfr check says the same): install that build again; no command, the state
    (cannot_tell) and exit 3 as before."""
    world.service, world.target = service, TargetFacts(LATEST + 1, LATEST)
    text = _expect(world, state="cannot_tell", first="cannot tell: _dfr_meta is at schema version", command=None,
                   code=3)
    flat = " ".join(text.split())
    assert f"_dfr_meta is at schema version {LATEST + 1}, newer than this replicator ({LATEST})" in flat
    assert flat.endswith("next: install the build that wrote it: this one is older and cannot read it (runbook, "
                         "Upgrading the replicator)")
    assert "prepare it" not in flat and "dfr check" not in flat and "check" not in _command_lines(text)


# ----------------------------------------------------------------------------- 17., 18. running


def test_running_with_a_changed_configuration(world: World) -> None:
    world.unit = _unit("active", pid=41234, since=NOW - timedelta(minutes=48))
    world.target = prepared(world_cfg(world), started=True, lease=_lease(held=True))
    os.utime(world.path, ((NOW - timedelta(days=1)).timestamp(),) * 2)
    world.drop_in("90-local.yaml", {"observability": {"log_level": "DEBUG"}}, NOW - timedelta(minutes=5))
    world.write = lambda: None                       # type: ignore[method-assign]  # keep the times set above
    text = _expect(world, state="config_changed", first="replication is running (pid 41234, since 05:12 UTC);",
                   command="dfr start")
    assert "(rehearsal.d/90-local.yaml)" not in text and "(config.d/90-local.yaml)" in text
    assert "next: apply it (it checks, shows what it changes, then restarts run):" in text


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
    _expect(world, state="running", first="replication is running (pid 41234, since 05:12 UTC)", command="dfr status")
    # Another drop-in written then is still a change.
    world.drop_in("90-local.yaml", {"observability": {"log_level": "DEBUG"}}, NOW - timedelta(minutes=5))
    _expect(world, state="config_changed", first="replication is running (pid 41234, since 05:12 UTC);",
            command="dfr start")


def test_running(world: World) -> None:
    world.unit = _unit("active", pid=41234, since=NOW - timedelta(minutes=48))
    world.target = prepared(world_cfg(world), started=True, lease=_lease(held=True))
    os.utime(world.path, ((NOW - timedelta(days=1)).timestamp(),) * 2)
    world.write = lambda: None                       # type: ignore[method-assign]
    _expect(world, state="running", first="replication is running (pid 41234, since 05:12 UTC)", command="dfr status")



def test_a_command_in_progress_and_one_left_over_are_items_under_the_headline(world: World) -> None:
    """Rank 2 (2) of the 2026-12-09 CLI benchmark: dfr shows what runs now (its lock proves it),
    with what it refuses until it ends, and a row whose process ended without taking it away, for a
    day after its start (the JSON always, D8). The labels line up (B-UX-14). A step the command in
    progress does not refuse stays as it is (dfr status here)."""
    from dsql_fallback_replicator.meta import operation

    rollback = operation.InProgress("rollback", command="rollback", by="alice", pid=4242, host="ip-10-0-1-5",
                                    session=7, phase="at its questions", since=NOW - timedelta(minutes=3))
    left = operation.InProgress("teardown", command="teardown", by="carol", session=8, phase="stopping run",
                                since=NOW - timedelta(hours=2), stale=True)
    old = replace(left, kind="resync", since=NOW - operation.LEFT_OVER)          # a day old: the JSON only
    world.unit = _unit("active", pid=41234, since=NOW - timedelta(minutes=48))
    world.target = prepared(world_cfg(world), started=True, lease=_lease(held=True), in_progress=(rollback, left, old))
    os.utime(world.path, ((NOW - timedelta(days=1)).timestamp(),) * 2)
    world.write = lambda: None                       # type: ignore[method-assign]
    code, text = world.run()
    assert code == 0
    lines = text.splitlines()
    assert lines[:6] == ["replication is running (pid 41234, since 05:12 UTC)",
                         "  · in progress  dfr rollback by alice since 05:57 UTC, at its questions; a",
                         "                 rollback, resync or teardown is refused until it ends",
                         "  ! left over    dfr teardown by carol (04:00 UTC) ended without finishing;",
                         "                 it was stopping run and may have changed something (this",
                         "                 screen shows what is left)"]
    assert "resync by" not in text and _command_lines(text) == ["dfr status"]
    _check_screen(text)
    _, document = world.run(as_json=True)
    data = json.loads(document)["data"]
    assert [entry["kind"] for entry in data["in_progress"]] == ["rollback", "teardown", "resync"]
    assert [entry["stale"] for entry in data["in_progress"]] == [False, True, True]
    # None: no key, and the screen as before.
    world.target = prepared(world_cfg(world), started=True, lease=_lease(held=True))
    _, document = world.run(as_json=True)
    assert "in_progress" not in json.loads(document)["data"]
    assert "in progress" not in world.run()[1]


def test_a_step_a_command_in_progress_would_refuse_waits_for_it(world: World) -> None:
    """Batch B's review, B-UX-1: on a frozen host with a teardown in progress, dfr teardown would
    be refused (one teardown at a time). The step is the refusal's way out with dfr status, the
    teardown under then: once it has finished; the headline and the exit code stay. A rollback at
    its questions: who can answer it, and the process to stop."""
    from dsql_fallback_replicator.meta import operation

    world.unit = _unit(enabled="disabled")
    teardown = operation.InProgress("teardown", command="teardown --yes", by="carol", pid=77, host="ip-10-0-1-5",
                                    session=8, phase="stopping run", since=NOW - timedelta(minutes=2))
    world.target = prepared(world_cfg(world), started=True, lease=_lease(frozen=True), in_progress=(teardown,))
    code, text = world.run()
    assert code == 0, text
    _check_screen(text)
    assert text.startswith("frozen by rollback")
    assert ("  · in progress  dfr teardown by carol since 05:58 UTC, stopping run; a\n"
            "                 rollback, resync or teardown is refused until it ends\n") in text
    assert "\n\nnext: let it finish; see when it ends (it changes nothing):\n    dfr status\n" in text
    assert text.endswith("then: [host] once it has finished, when the application runs on the target\n"
                         "and the fallback is no longer needed, take it down (it shows what it\n"
                         "removes, then asks):\n    dfr teardown\n"), text
    assert _command_lines(text) == ["dfr status", "dfr teardown"]
    document = json.loads(world.run(as_json=True)[1])
    assert document["data"]["state"] == "frozen" and document["exit_code"] == 0
    assert document["next"] == {"note": operation.FINISH_NOTE, "commands": [{"text": "dfr status", "where": "host"}]}
    assert [c["text"] for c in document["then"]["commands"]] == ["dfr teardown"]
    # A rollback at its questions refuses the unfinished rollback's step too: answer it, or end it.
    rollback = operation.InProgress("rollback", command="rollback", by="alice", pid=4242, host="ip-10-0-1-5",
                                    session=7, phase="at its questions", since=NOW - timedelta(minutes=3))
    world.target = prepared(world_cfg(world), started=True, lease=_lease(frozen=True), in_progress=(rollback,),
                            unfinished_apply=UnfinishedApply(datetime(2026, 12, 4, 10, 3, tzinfo=utc), ()))
    code, text = world.run()
    assert code == 0 and _command_lines(text) == ["dfr status", "dfr rollback"], text
    _check_screen(text)
    flat = " ".join(text.split())
    assert ("next: it waits for an answer and has changed nothing: ask alice to answer it or press Ctrl-C in its "
            "terminal, or stop pid 4242 on ip-10-0-1-5 once you know it was left there (its lock ends with it); "
            "then see where it stands: dfr status then: [host] once it has finished, finish it (it shows what is left, "
            "then asks): dfr rollback") in flat
    # A left-over row holds no lock: the step stays.
    world.target = prepared(world_cfg(world), started=True, lease=_lease(frozen=True),
                            in_progress=(replace(teardown, stale=True),))
    assert _command_lines(world.run()[1]) == ["dfr teardown"]


def test_running_rehearsal(world: World) -> None:
    world.service = False
    world.target = prepared(world_cfg(world), started=True, lease=_lease(held=True))
    _expect(world, state="running", first="replication is running (dfr on i-0abc1234def567890 (pid 41234))",
            command=_rehearsal_command(world, "status", "--watch"))


def test_a_rehearsal_skips_the_unit(world: World) -> None:
    world.service = False
    world.unit = _unit("active", pid=41234)          # the service's unit: not the rehearsal's
    world.target = prepared(world_cfg(world), started=True)
    _expect(world, state="stopped", first="replication started earlier", command=_rehearsal_command(world, "run"))


# ----------------------------------------------------------------------------- 19., 20. prepared, stopped


def test_prepared_not_started(world: World) -> None:
    text = _expect(world, state="prepared", first="prepared (init passed at 2026-12-02 03:10 UTC); replication not",
                   command="dfr start")
    # The stream was created two days ago and keeps 168 h: five days left, less the clock margin.
    assert "next: start replication before 2026-12-08 05:59 UTC (in 4d 23h):" in text


def test_prepared_rehearsal(world: World) -> None:
    world.service = False
    text = _expect(world, state="prepared", first="prepared (init passed", command=_rehearsal_command(world, "run"))
    assert "next: run it in a terminal (it asks first; the systemd unit runs only the" in text


def test_started_and_stopped(world: World) -> None:
    world.target = prepared(world_cfg(world), started=True)
    text = _expect(world, state="stopped", first="replication started earlier and is stopped now",
                   command="dfr start")
    assert "next: start it (it checks first):" in text
    # NEXT-6: systemd's "inactive (dead)" and the seconds are the --verbose unit row's.
    assert text.splitlines()[0] == "replication started earlier and is stopped now (since 05:00 UTC)"
    assert "inactive (dead) since 05:00:00 UTC" in world.run(verbose=True)[1]


def test_stopped_by_a_failed_unit_keeps_how_it_ended(world: World) -> None:
    """NEXT-6: a failed unit's ending stays in the headline, at the minute."""
    world.target = prepared(world_cfg(world), started=True)
    world.unit = replace(_unit("failed"), sub="failed", result="signal")
    text = _expect(world, state="stopped", first="replication started earlier and is stopped now", command="dfr start")
    assert " ".join(text.splitlines()[:2]) == ("replication started earlier and is stopped now (it failed: killed by "
                                               "a signal)")
    world.unit = replace(_unit("failed"), sub="failed", result="exit-code", exit_code=1,
                         exited_at=NOW - timedelta(hours=1, seconds=-12))
    # Not exit 1's meaning, "a crash: systemd restarts it": systemd left this unit failed, and the
    # headline says it is stopped. --verbose's unit row keeps systemd's words.
    text = world.run()[1]
    assert text.splitlines()[:2] == ["replication started earlier and is stopped now (it failed: exit 1 at",
                                     "05:00 UTC)"]
    assert "failed: exit 1 at 05:00:12 UTC (a crash: systemd restarts it)" in " ".join(world.run(verbose=True)[1].split())
    # Restarted too often: systemd's words keep their parentheses, so the ending follows a ";".
    world.unit = replace(world.unit, result="start-limit-hit")
    assert " ".join(world.run()[1].splitlines()[:2]) == (
        "replication started earlier and is stopped now; it failed: restarted too often (start limit), last exit 1 "
        "at 05:00 UTC")


def test_started_and_stopped_with_the_sentinel(world: World) -> None:
    world.sentinel = True
    world.target = prepared(world_cfg(world), started=True)
    text = _expect(world, state="stopped", first="replication started earlier", command="dfr start")
    assert "it clears the restart stop after showing why" in " ".join(text.split())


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


def test_an_old_setup_line_puts_the_tools_block_before_dfr_run_clone(world: World) -> None:
    world.clone_of()
    world.setup_line(datetime(2026, 12, 2, 9, 0, tzinfo=utc), tools=None)
    code, text = world.run()
    assert code == 0
    _check_screen(text)
    lines = text.splitlines()
    # One blank line before next: (R-D of the 2026-12-08 output batch).
    # V4 of the 2026-12-08 changes: the note says where the tools are, "admin shell" once; no
    # line of it ends at its own colon (output.next_lines).
    assert lines[1] == "" and lines[2:4] == ["next: [admin shell] the tools in ~/dfr-setup are older than this",
                                             "host's: write them again:"]
    tools = lines.index("      DFR_TOOLS_ONLY=yes bash dfr-prepare.sh")
    then = next(n for n, line in enumerate(lines) if line.startswith("then: [admin shell] create the clone once"))
    assert tools < then and lines[-1] == "    cd ~/dfr-setup && ./dfr-run clone"
    assert lines[tools + 1] == f"    {BLOCK_END}"
    # The tools-only block is one to copy (R-A): between its markers, then: right after it.
    assert is_copy_marker(lines[tools + 2]) and lines[tools + 2].startswith("  -- to here ") and then == tools + 3
    assert lines[4] == copy_marker(tools + 2 - 5, indent=2)
    assert "./dfr-run prepare --local" not in text                     # the tools only: nothing is created

    world.setup_line(datetime(2026, 12, 2, 10, 0, tzinfo=utc))       # a newer one with this version's tools
    _, text = world.run()
    assert "DFR_TOOLS_ONLY" not in text and _command_lines(text) == ["cd ~/dfr-setup && ./dfr-run clone"]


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
def test_a_tools_2_preparation_puts_the_tools_block_before_dfr_run_clone(world: World, form: Optional[str]) -> None:
    """S35, tools 3 since the 2026-12-07 hands-on test: an admin shell whose tools came from a
    preparation printed before it (tools 2) knows no ./dfr-run prepare and gives no terminal on fd
    4, so dfr alone asks it to write them again first. A newer dfr setup prepare line, with this
    host's tools, is the newest preparation (the upgrade to every later version:
    test_tools_upgrade)."""
    assert TOOLS_VERSION >= 3
    world.clone_of()
    world.setup_line(datetime(2026, 12, 2, 9, 0, tzinfo=utc), form=form, tools=2)
    _, text = world.run()
    _check_screen(text)
    lines = text.splitlines()
    assert lines[1] == "" and lines[2] == "next: [admin shell] the tools in ~/dfr-setup are older than this"
    assert "      DFR_TOOLS_ONLY=yes bash dfr-prepare.sh" in lines
    assert lines[-1] == "    cd ~/dfr-setup && ./dfr-run clone"
    world.setup_line(datetime(2026, 12, 2, 10, 0, tzinfo=utc), form="prepare", tools=TOOLS_VERSION)
    _, text = world.run()
    assert "DFR_TOOLS_ONLY" not in text and _command_lines(text) == ["cd ~/dfr-setup && ./dfr-run clone"]


def test_the_tools_block_applies_to_the_admin_shell_commands_only(world: World) -> None:
    world.setup_line(datetime(2026, 12, 2, 9, 0, tzinfo=utc), tools=None)
    _, text = world.run()
    assert "DFR_TOOLS_ONLY" not in text and _command_lines(text) == ["dfr start"]


# ----------------------------------------------------------------------------- --verbose, --json, the activity line


def test_verbose_lists_what_each_read_found(world: World) -> None:
    code, text = world.run(verbose=True)
    assert code == 0
    assert rendered_problems(text, tolerate=()) == []
    assert all(len(line) <= 76 for line in text.splitlines() if str(world.tmp) not in line), text
    assert text.splitlines()[0] == f"dfr {__version__}:"                       # the title (V2-09)
    for label in ("configuration", "unit", "state directory", "activity", "Kinesis stream", "CDC stream", "target"):
        assert f"  {label}  " in text or f"  {label} " in text, label
    assert "_dfr_meta schema version" in text


def test_json_document(world: World) -> None:
    code, text = world.run(as_json=True)
    document = json.loads(text)
    assert code == 0 and document["command"] == "next" and document["exit_code"] == 0 and document["ok"] is True
    assert document["data"]["state"] == "prepared" and document["data"]["row"] == 19
    assert set(document["data"]["reads"]) >= {"configuration", "unit", "Kinesis stream", "CDC stream", "target"}
    assert [c["text"] for c in document["next"]["commands"]] == ["dfr start"]
    assert document["next"]["note"].startswith("start replication before")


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
