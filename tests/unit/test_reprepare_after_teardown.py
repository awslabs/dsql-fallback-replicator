# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Re-preparing after a teardown (V5 of the 2026-12-08 changes).

After ``dfr teardown`` and its AWS part (``./dfr-run teardown``), the host keeps ``teardown.json``.
A person who configures the host again (``config.yaml`` written after the host part) wants to
prepare again: ``dfr`` alone, and status, check and init before the clone, give the preparation
as on a host never prepared (``not yet: the AWS resources are not created`` with the bootstrap
block), not "taken down" and not "a teardown is recorded on this host". The ``setup`` lines from
before the teardown are the earlier fallback's.

What stays:

- a teardown stopped halfway (``teardown-facts.json``) and an AWS part not done (the Kinesis
  stream still there, or AWS not answering) come first: a configure between the two parts still
  sends the person to the AWS part;
- the record itself: ``current_teardown`` still returns it (the AWS part, ``dfr setup teardown``,
  reads it with ``by_activity=False``), and nothing is written;
- "taken down" for a host not configured since, and a configuration's time the service user could
  have set is not trusted (``host_state.configured_again``).
"""

from __future__ import annotations

import io
import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Optional

import pytest

from dsql_fallback_replicator import activity, host_state
from dsql_fallback_replicator.cli import check_cmd, init_cmd, next_cmd, status_cmd
from dsql_fallback_replicator.cli.next_cmd import CdcRead, KinesisRead
from dsql_fallback_replicator.cli.report import render_text
from dsql_fallback_replicator.cli.surface import TOOLS_VERSION
from dsql_fallback_replicator.cli.teardown_cmd import TEARDOWN_FACTS, TEARDOWN_RECORD, TeardownRecord, record_json
from dsql_fallback_replicator.config.model import ReplicatorConfig
from dsql_fallback_replicator.errors import ReplicatorError
from dsql_fallback_replicator.source.aws import CdcStreamInfo

from .conftest import KINESIS_ARN
from .runnable_checks import rendered_problems
from .setup_harness import KINESIS
from .test_next_step import BLOCK_END, INSTANCE, NOW, World, _cdc, _check_screen, _command_lines, _kinesis_ok
from .test_no_clone import DENIED, Aws, Unopened
from .test_not_yet import service  # noqa: F401 - the fixture

utc = timezone.utc
DONE = NOW - timedelta(hours=2)                 # the host part
AGAIN = NOW - timedelta(hours=1)                # dfr configure, after it
BEFORE = DONE - timedelta(days=1)               # the configuration of the fallback taken down
TAKEN = next_cmd.TAKEN_DOWN                     # "done: the fallback is taken down"
AWS_PART = next_cmd.AWS_PART_STATE              # "not yet: the AWS part of the teardown is not done"
GONE = {"missing": KinesisRead("missing", f"Kinesis stream {KINESIS_ARN} does not exist"),
        "denied": KinesisRead("denied", f"access to Kinesis stream {KINESIS_ARN} was denied")}
NOT_DONE = {"ok": _kinesis_ok(), "unreachable": KinesisRead("unreachable", "Kinesis is out of reach (timeout)"),
            "error": KinesisRead("error", "Kinesis answered something else")}
# The first lines of dfr alone's screen, as on a host never prepared (G02-aws-missing-bootstrap,
# G02-aws-missing-stream-gone): one line for both; the Kinesis read is the verbose screen's.
FIRST = {gone: [f"not yet: {host_state.AWS_NOT_DONE}", ""] for gone in ("denied", "missing")}


def _taken_down(text: str) -> None:
    """G02-taken-down: line 1, then the block that moves the files away and configures again."""
    lines = text.splitlines()
    assert lines[:3] == [TAKEN, "", f"next: [host] {host_state.NEW_FALLBACK_NOTE}:"], text
    assert _command_lines(text)[-1] == "dfr configure" and "./dfr-run" not in text, text


@pytest.fixture
def world(tmp_path: Path) -> World:
    """configure's configuration (target.clone_of, no clone yet) on a host whose fallback was
    taken down at DONE, and a preparation printed for that fallback the day before."""
    found = World(tmp_path)
    found.clone_of()
    found.setup_line(DONE - timedelta(days=1))
    found.teardown(DONE)
    return found


def _again(world: World, at: datetime = AGAIN) -> World:
    world.written = at
    return world


def _record(world: World) -> TeardownRecord:
    found = host_state.current_teardown(world.state_dir, config_path=world.path,
                                        settings=activity.Settings(path=str(world.log)))
    assert found is not None
    return found


# ----------------------------------------------------------------------------- dfr alone


@pytest.mark.parametrize("gone", ["missing", "denied"])
def test_configured_again_after_both_parts_dfr_gives_the_preparation(world: World, gone: str) -> None:
    """The AWS part deleted the stream (missing) and the host's policies (denied): with config.yaml
    written after the host part, row 7 with the bootstrap block, as on a host never prepared."""
    _again(world).kinesis = GONE[gone]
    code, text = world.run()
    assert code == 0, text
    _check_screen(text)
    lines = text.splitlines()
    assert lines[:2] == FIRST[gone], text
    assert lines[2] == f"next: [admin shell] {host_state.AWS_RUN_NOTE}:"
    assert _command_lines(text)[-1] == BLOCK_END and "      DFR_TOOLS_ONLY=yes bash dfr-prepare.sh && ./dfr-run prepare --local" in lines
    assert f"    I={INSTANCE} R=ap-northeast-2 W=" in lines
    assert "taken down" not in text and "./dfr-run teardown" not in text and "dfr-run clone" not in text
    # One read of the stream: the configuration's is the teardown's.
    assert world.calls == [f"kinesis {KINESIS_ARN}"]
    document = json.loads(world.run(as_json=True)[1])
    assert document["data"]["state"] == "aws_missing" and document["next"]["where"] == "admin shell"
    assert document["next"]["lines"][-1] == BLOCK_END


def test_the_preparations_before_the_teardown_are_the_earlier_fallback_s(world: World) -> None:
    """A preparation line from before the host part (here one with old tools too) would make row
    7 ./dfr-run prepare, after the tools-only block: they are the earlier fallback's, and the
    bootstrap block writes the tools anyway."""
    world.setup_line(DONE - timedelta(hours=3), tools=TOOLS_VERSION - 1)
    _again(world).kinesis = GONE["missing"]
    _, text = world.run()
    assert _command_lines(text)[-1] == BLOCK_END, text
    assert "cd ~/dfr-setup && ./dfr-run prepare" not in _command_lines(text)
    assert "older than this" not in text and text.count("copy from here") == 1


def test_verbose_says_the_configuration_was_written_after_the_teardown(world: World) -> None:
    _again(world).kinesis = GONE["missing"]
    _, text = world.run(verbose=True)
    flat = " ".join(text.split())
    assert "written 05:00 UTC, after the teardown" in flat, text
    assert "activity no setup line since the teardown" in flat, text
    assert "teardown.json (host part 04:00 UTC)" in flat, text


def test_not_configured_since_it_stays_taken_down(world: World) -> None:
    """config.yaml from before the host part, or written at that very moment: taken down, as before."""
    world.kinesis = GONE["missing"]
    for written in (BEFORE, DONE):
        world.written = written
        code, text = world.run()
        assert code == 0, text
        _taken_down(text)
        assert json.loads(world.run(as_json=True)[1])["data"]["state"] == "taken_down"


@pytest.mark.parametrize("gone", ["missing", "denied"])
def test_a_config_d_edit_after_the_teardown_is_not_a_new_configuration(world: World, gone: str) -> None:
    """dfr config set, or dfr configure on a host that has a configuration, writes only
    config.d/90-local.yaml: after both parts, with config.yaml from before the host part, taken
    down stays (host_state.configured_again reads config.yaml alone; the review of V1-V7, F4), and
    its More line says to move both away first (re-test P-3: the re-test's dead end)."""
    world.kinesis = GONE[gone]
    world.written = BEFORE
    world.drop_in("90-local.yaml", {"target": {"database": "shop"}}, AGAIN)
    code, text = world.run()
    assert code == 0, text
    _taken_down(text)
    assert "config.d" in _command_lines(text)[3], text        # both moved away
    assert json.loads(world.run(as_json=True)[1])["data"]["state"] == "taken_down"


@pytest.mark.parametrize("read", sorted(NOT_DONE) + ["hang"])
def test_an_aws_part_not_done_comes_first(world: World, read: str) -> None:
    """A configure between the two parts: the Kinesis stream is still there (or AWS does not
    answer), so the AWS part is next, never a preparation that would find the old stream."""
    _again(world)
    world.kinesis = "hang" if read == "hang" else NOT_DONE[read]
    world.timeout = 0.2 if read == "hang" else world.timeout
    code, text = world.run()
    assert code == 0 and text.startswith(f"{AWS_PART}\n\nnext: [admin shell] {next_cmd.AWS_PART_NOTE}:"), text
    assert _command_lines(text) == ["cd ~/dfr-setup && ./dfr-run teardown"]
    assert json.loads(world.run(as_json=True)[1])["data"]["state"] == "teardown_aws_next"


def _record_of(world: World, **changes: Any) -> None:
    """The host part's record as this version writes it (its DSQL cluster named), with ``changes``."""
    world.teardown(DONE)
    values = {**record_json(_record(world)), "dsql_cluster": "exampleclusterid0123456789", **changes}
    (world.state_dir / TEARDOWN_RECORD).write_text(json.dumps(values))


@pytest.mark.parametrize("canary", [None, "unchecked"])
@pytest.mark.parametrize("changed", ["dsql cluster", "kinesis stream"])
def test_another_configuration_before_the_aws_part_is_set_back_first(world: World, changed: str,
                                                                     canary: Optional[str]) -> None:
    """The review of V1-V7, F2: a configuration installed again before the AWS part, of another DSQL
    cluster or Kinesis stream. The AWS part reads the configuration (its DSQL_CLUSTER, its names)
    and refuses one that does not match the record, and so does dfr teardown: dfr says so first,
    before the canary's dfr teardown too, with the AWS part as the step after it."""
    if changed == "dsql cluster":
        _record_of(world, dsql_cluster="earlierclusterid0123456789", canary=canary)
        row = "  ✗ the DSQL cluster is not the host part's (earlierclusterid0123456789)"
        named = ("the record names the DSQL cluster earlierclusterid0123456789; the configuration the DSQL "
                 "cluster exampleclusterid0123456789")
    else:
        _record_of(world, kinesis_stream_arn=KINESIS_ARN + "-earlier", canary=canary)
        row = "  ✗ the Kinesis stream is not the host part's (dfr-cdc-earlier)"
        named = (f"the record names the Kinesis stream {KINESIS_ARN}-earlier; the configuration the Kinesis "
                 f"stream {KINESIS_ARN}")
    _again(world)
    code, text = world.run()
    flat = " ".join(text.split())
    # The ✗ row of one line (conventions §2); both values whole in --verbose (and the record).
    assert code == 0 and text.splitlines()[:3] == [AWS_PART, row, ""], text
    assert named in " ".join(world.run(verbose=True)[1].split())
    assert "next: [admin shell] once it is set back, delete the AWS resources:" in flat
    assert _command_lines(text) == ["cd ~/dfr-setup && ./dfr-run teardown"], text
    assert rendered_problems(text, strict_width=True) == [], text
    assert json.loads(world.run(as_json=True)[1])["data"]["state"] == "teardown_aws_next"


def test_the_same_configuration_installed_again_goes_on_to_the_aws_part(world: World) -> None:
    """Installed again as it was (the same cluster and stream) before the AWS part: the AWS part,
    which the record matches."""
    _record_of(world)
    _again(world)
    _, text = world.run()
    assert text.startswith(f"{AWS_PART}\n\n"), text
    assert "another configuration" not in text and _command_lines(text) == ["cd ~/dfr-setup && ./dfr-run teardown"]


@pytest.mark.parametrize("canary", ["unchecked", "failed"])
def test_a_canary_left_keeps_its_order(world: World, canary: str) -> None:
    """The host part did not drop the DSQL canary: with the AWS part not done, dfr teardown first
    (it drops it while the host's policies are there); once both are done, the preparation."""
    world.teardown(DONE, canary=canary)
    _again(world)
    _, text = world.run()
    assert _command_lines(text) == ["dfr teardown"] and text.startswith("not yet: the DSQL canary is not dropped"), text
    assert "drop the DSQL canary while this host still has access" in text
    world.kinesis = GONE["denied"]
    _, text = world.run()
    assert text.splitlines()[:2] == FIRST["denied"] and _command_lines(text)[-1] == BLOCK_END, text


def test_a_teardown_stopped_halfway_comes_first(world: World) -> None:
    (world.state_dir / TEARDOWN_FACTS).write_text("{}")
    _again(world).kinesis = GONE["missing"]
    code, text = world.run()
    assert code == 0 and text.startswith("stopped at the teardown's host part\n"), text
    assert f"next: [host] {next_cmd.GO_ON_AGAIN}:" in text and _command_lines(text) == ["dfr teardown"]


def test_the_record_stands_and_nothing_is_written(world: World) -> None:
    """The AWS part still reads the record (dfr setup teardown: by_activity=False), and dfr alone,
    read-only, changes nothing: neither the record nor the log."""
    _again(world).kinesis = GONE["missing"]
    record, log = (world.state_dir / TEARDOWN_RECORD).read_bytes(), world.log.read_bytes()
    world.run()
    assert (world.state_dir / TEARDOWN_RECORD).read_bytes() == record and world.log.read_bytes() == log
    assert _record(world).host_done_at == DONE
    assert host_state.current_teardown(world.state_dir, config_path=world.path, by_activity=False) is not None


def test_the_new_preparation_ends_the_record_as_before(world: World) -> None:
    """Once the bootstrap block fetched the new preparation (its setup line, after the host part),
    the record is superseded (S12): the preparation again while AWS is not there yet, then the
    clone's script, without a tools-only block."""
    _again(world).kinesis = GONE["denied"]
    world.setup_line(AGAIN + timedelta(minutes=10))
    assert host_state.current_teardown(world.state_dir, config_path=world.path,
                                       settings=activity.Settings(path=str(world.log))) is None
    _, text = world.run()
    assert _command_lines(text) == ["cd ~/dfr-setup && ./dfr-run prepare"], text
    world.kinesis, world.cdc = _kinesis_ok(), _cdc()
    _, text = world.run()
    assert text.startswith(host_state.NO_CLONE_STATE), text
    assert _command_lines(text) == ["cd ~/dfr-setup && ./dfr-run clone"]


def test_a_rehearsal_configured_again_prepares_its_own(tmp_path: Path) -> None:
    world = World(tmp_path, service=False)
    world.clone_of()
    world.teardown(DONE)
    _again(world).kinesis = GONE["missing"]
    _, text = world.run()
    lines = text.splitlines()
    assert "      DFR_TOOLS_ONLY=yes bash dfr-prepare-rehearsal.sh && \\" in lines, text
    assert "        ./dfr-run prepare-rehearsal --local" in lines and "teardown" not in text
    assert json.loads(world.run(as_json=True)[1])["data"]["state"] == "aws_missing"


def test_a_configuration_of_another_stream_reads_it_too(world: World) -> None:
    """The new configuration names another Kinesis stream: once the teardown's is gone, rows 7 and
    8 read the new one (here there, with a CDC stream delivering to it: the clone's script)."""
    other = KINESIS_ARN.rsplit("/", 1)[0] + "/dfr-cdc-2"
    assert world.config is not None
    world.config["source"]["kinesis_stream_arn"] = other
    _again(world)
    reads: list[str] = []

    def kinesis(region: str, arn: str) -> KinesisRead:
        reads.append(arn)
        return GONE["missing"] if arn == KINESIS_ARN else _kinesis_ok()

    delivering = CdcStreamInfo("exampleclusterid0123456789", "a1b2c3d4e5f6a7b8c9d0e1f2a3", "ACTIVE",
                               kinesis_arn=other)
    probes = world.probes()
    probes.kinesis = kinesis
    probes.cdc = lambda cfg: CdcRead((delivering,), "a1b2c3d4e5f6a7b8c9d0e1f2a3 ACTIVE")
    world.write()
    out = io.StringIO()
    assert next_cmd.run_next(config_path=str(world.path), service=True, out=out, now=NOW, probes=probes) == 0
    assert reads == [KINESIS_ARN, other]
    assert _command_lines(out.getvalue()) == ["cd ~/dfr-setup && ./dfr-run clone"], out.getvalue()


# ----------------------------------------------------------------------------- the configuration's time (trust)


def test_a_configuration_the_service_user_owns_is_not_trusted(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    """On the host (a service user dfr), a config.yaml dfr owns could carry any time it set:
    taken down stays. Root's (here: another uid than dfr's) is trusted."""
    _again(world).kinesis = GONE["missing"]
    world.write()
    owner = world.path.stat().st_uid
    monkeypatch.setattr(host_state, "_service_uid", lambda: owner)
    _, text = world.run()
    _taken_down(text)
    monkeypatch.setattr(host_state, "_service_uid", lambda: owner + 4242)
    _, text = world.run()
    assert _command_lines(text)[-1] == BLOCK_END, text


def test_configured_again_reads_only_a_regular_file_no_one_else_can_write(tmp_path: Path) -> None:
    path = tmp_path / "config.yaml"
    path.write_text("source: {}\n")
    os.utime(path, (AGAIN.timestamp(),) * 2)
    assert host_state.configured_again(path, DONE) == AGAIN
    assert host_state.configured_again(path, AGAIN) is None and host_state.configured_again(path, NOW) is None
    path.chmod(0o660)
    assert host_state.configured_again(path, DONE) is None                       # its group can write it
    path.chmod(0o640)
    link = tmp_path / "linked.yaml"
    link.symlink_to(path)
    os.utime(link, (AGAIN.timestamp(),) * 2, follow_symlinks=False)
    assert host_state.configured_again(link, DONE) is None
    assert host_state.configured_again(tmp_path / "none.yaml", DONE) is None


# ----------------------------------------------------------------------------- status, check and init before the clone


def _teardown_record(state: Path, *, facts: bool = False) -> None:
    record = TeardownRecord(host_done_at=DONE, by="jdoe", rolled_back=False, delete_clone=False, clone=None,
                            original=None, region="ap-northeast-2", kinesis_stream_arn=KINESIS, cdc_stream_id=None,
                            instance_id=INSTANCE, role=None)
    (state / TEARDOWN_RECORD).write_text(json.dumps(record_json(record)))
    if facts:
        (state / TEARDOWN_FACTS).write_text("{}")


def _screens(cfg: ReplicatorConfig, path: Path, state: Path, aws: Any) -> dict[str, str]:
    """status's, check's and init's screens, each with its own AWS client (``aws()``)."""
    out = io.StringIO()
    status_cmd.run_status(cfg, Unopened(state, aws=aws()), config_label=str(path), out=out)
    screens = {"status": out.getvalue()}
    screens["check"] = render_text(check_cmd.full_check_report(cfg, Unopened(state, aws=aws()),
                                                               config_label=str(path)), title=False)
    out = io.StringIO()
    init_cmd.run_init(cfg, Unopened(state, aws=aws()), config_label=str(path), out=out)
    screens["init"] = out.getvalue()
    return screens


def _configured(path: Path, at: datetime) -> None:
    os.utime(path, (at.timestamp(),) * 2)


def test_status_check_and_init_give_the_preparation_once_configured_again(
        tmp_path: Path, service: tuple[ReplicatorConfig, Path]) -> None:  # noqa: F811
    cfg, path = service
    state = tmp_path / "state"
    _teardown_record(state)
    _configured(path, AGAIN)
    clients: list[Aws] = []

    def denied() -> Aws:
        clients.append(Aws(DENIED))
        return clients[-1]

    screens = _screens(cfg, path, state, denied)
    # Their own layouts (status's, check's and init's owners'): the state's words, and the
    # preparation's block under dfr's label (G02-aws-missing-bootstrap). The 2026-12-18 redesign:
    # line 1 is the planned state (G02's words); the [code] is --verbose's.
    assert screens["status"].startswith(
        f"UNAVAILABLE  not yet: {host_state.AWS_NOT_DONE}\n\n"
        f"next: [admin shell] {host_state.AWS_BLOCK_NOTE}:\n"), screens["status"]
    assert screens["check"].startswith(
        "not yet: the AWS resources are not created\n"
        "  ✗ prepared  not yet: the host has no access to the Kinesis stream dfr-cdc\n"), screens["check"]
    assert "\nnot yet: the AWS resources are not created\n" in screens["init"], screens["init"]
    for name, screen in screens.items():
        assert host_state.AWS_NOT_DONE in " ".join(screen.split()), (name, screen)
        assert f"\nnext: [admin shell] {host_state.AWS_RUN_NOTE}:\n" in screen, (name, screen)
        assert "    DFR_TOOLS_ONLY=yes bash dfr-prepare.sh && ./dfr-run prepare --local" in screen, name
        assert "teardown" not in screen, name
        assert rendered_problems(screen, strict_width=True) == [], screen
    # One read each: the configuration's stream is the teardown's.
    assert [client.calls for client in clients] == [1, 1, 1]
    # The document of status: the step after the block (a document has no block).
    out = io.StringIO()
    status_cmd.run_status(cfg, Unopened(state, aws=Aws(DENIED)), config_label=str(path), out=out, as_json=True)
    error = json.loads(out.getvalue())["error"]
    assert error["what"].startswith(f"not yet: {host_state.AWS_NOT_DONE}") and error["note"] == (
        host_state.AWS_RUN_NOTE)


def test_status_check_and_init_keep_the_teardown_until_configured_again(
        tmp_path: Path, service: tuple[ReplicatorConfig, Path]) -> None:  # noqa: F811
    """Not configured since: the teardown's words, and AWS is not read."""
    cfg, path = service
    state = tmp_path / "state"
    _teardown_record(state)
    _configured(path, BEFORE)
    clients: list[Aws] = []

    def aws() -> Aws:
        clients.append(Aws(DENIED))
        return clients[-1]

    screens = _screens(cfg, path, state, aws)
    assert screens["status"].startswith("UNAVAILABLE  no clone: a teardown is recorded on this host\n")
    assert screens["check"].startswith("check: replication would not start: a teardown is recorded on this host\n")
    assert "\ninit cannot run: a teardown is recorded on this host\n" in screens["init"]
    assert [client.calls for client in clients] == [0, 0, 0]


def test_status_check_and_init_keep_the_teardown_after_a_config_d_edit(
        tmp_path: Path, service: tuple[ReplicatorConfig, Path]) -> None:  # noqa: F811
    """A config.d/90-local.yaml written after the host part (dfr config set, or configure on a host
    with a configuration) is not a new configuration: the teardown's words, and AWS is not read
    (the review of V1-V7, F4)."""
    cfg, path = service
    state = tmp_path / "state"
    _teardown_record(state)
    _configured(path, BEFORE)
    local = path.with_name(path.stem + ".d") / "90-local.yaml"
    local.parent.mkdir(exist_ok=True)
    local.write_text("target:\n  database: shop\n")
    _configured(local, AGAIN)
    clients: list[Aws] = []

    def aws() -> Aws:
        clients.append(Aws(DENIED))
        return clients[-1]

    screens = _screens(cfg, path, state, aws)
    assert screens["status"].startswith("UNAVAILABLE  no clone: a teardown is recorded on this host\n")
    assert screens["check"].startswith("check: replication would not start: a teardown is recorded on this host\n")
    assert "\ninit cannot run: a teardown is recorded on this host\n" in screens["init"]
    assert all("copy from here" not in screen for screen in screens.values()), screens
    assert [client.calls for client in clients] == [0, 0, 0]


@pytest.mark.parametrize("answer", ["there", "unreachable", "hang"])
def test_status_check_and_init_keep_the_aws_part_first(tmp_path: Path, service: tuple[ReplicatorConfig, Path],  # noqa: F811
                                                       answer: str) -> None:
    """Configured again, but the teardown's Kinesis stream is still there (or AWS does not
    answer): the AWS part is not done, so the teardown's words with dfr, which gives it."""
    cfg, path = service
    state = tmp_path / "state"
    _teardown_record(state)
    _configured(path, AGAIN)
    unreachable = ReplicatorError("Kinesis is out of reach", kind="unavailable")
    unreachable.counts_as_crash = False

    class Hangs(Aws):
        def kinesis_stream(self, arn: str) -> Any:
            import time

            time.sleep(1.0)
            return super().kinesis_stream(arn)

    aws: Aws = Aws() if answer == "there" else Aws(unreachable) if answer == "unreachable" else Hangs()
    missing = host_state.before_clone(cfg, str(path), aws=aws, state_dir=state, timeout=0.2)
    assert missing is not None and missing.state == host_state.TEARDOWN_STATE
    assert [c.text for c in missing.commands] == ["dfr"] and missing.action == host_state.TEARDOWN_NOTE
    if answer != "hang":
        screens = _screens(cfg, path, state, lambda: Aws() if answer == "there" else Aws(unreachable))
        assert screens["status"].startswith("UNAVAILABLE  no clone: a teardown is recorded on this host\n")


def test_status_check_and_init_keep_a_teardown_stopped_halfway_first(
        tmp_path: Path, service: tuple[ReplicatorConfig, Path]) -> None:  # noqa: F811
    cfg, path = service
    state = tmp_path / "state"
    _teardown_record(state, facts=True)
    _configured(path, AGAIN)
    aws = Aws(DENIED)
    missing = host_state.before_clone(cfg, str(path), aws=aws, state_dir=state)
    assert missing is not None and missing.state == host_state.TEARDOWN_STATE and aws.calls == 0


def test_status_check_and_init_ignore_the_earlier_fallback_s_preparations(
        tmp_path: Path, service: tuple[ReplicatorConfig, Path]) -> None:  # noqa: F811
    """A preparation line before the host part (with this version's tools, or older ones): still
    the bootstrap block, never ./dfr-run prepare nor the tools-only block."""
    cfg, path = service
    state = tmp_path / "state"
    _teardown_record(state)
    _configured(path, AGAIN)
    log = tmp_path / "activity.log"
    log.write_text("".join(activity.line(["setup"], result=f"exit 0 · 0.4s · tools {tools}", now=at,
                                         user="ssm-user") + "\n"
                           for tools, at in ((TOOLS_VERSION - 1, DONE - timedelta(days=2)),
                                             (TOOLS_VERSION, DONE - timedelta(days=1)))))
    activity.current = activity.Settings(path=str(log))
    missing = host_state.before_clone(cfg, str(path), aws=Aws(DENIED), state_dir=state)
    assert missing is not None and missing.code == "aws_missing" and missing.block, missing
    assert missing.block[-1] == BLOCK_END and missing.then == ()
    assert missing.block_note == host_state.AWS_BLOCK_NOTE


def test_the_record_stays_for_the_aws_part(tmp_path: Path, service: tuple[ReplicatorConfig, Path]) -> None:  # noqa: F811
    cfg, path = service
    state = tmp_path / "state"
    _teardown_record(state)
    _configured(path, AGAIN)
    host_state.before_clone(cfg, str(path), aws=Aws(DENIED), state_dir=state)
    found: Optional[TeardownRecord] = host_state.current_teardown(state, config_path=path, by_activity=False)
    assert found is not None and found.host_done_at == DONE
    assert host_state.current_teardown(state, config_path=path) == found


@pytest.mark.parametrize("again", [False, True])
def test_a_rehearsal_s_teardown_on_the_service_s_stream_before_the_clone(
        tmp_path: Path, service: tuple[ReplicatorConfig, Path], monkeypatch: pytest.MonkeyPatch,  # noqa: F811
        again: bool) -> None:
    """A rehearsal's record on the service's Kinesis stream (``kept_shared``): the stream stays the
    service's, so it never says the AWS part is done. Not configured since: the teardown's words,
    and AWS is not read; the file written after the host part (the runbook's rehearsal step 7
    deletes it after the AWS part): a new rehearsal's preparation, the stream read (V5)."""
    cfg, path = service
    monkeypatch.setattr(host_state, "HOST_CONFIG", str(tmp_path / "service" / "config.yaml"))
    state = tmp_path / "state"
    record = TeardownRecord(host_done_at=DONE, by="jdoe", rolled_back=False, delete_clone=False, clone=None,
                            original=None, region="ap-northeast-2", kinesis_stream_arn=KINESIS, cdc_stream_id=None,
                            instance_id=INSTANCE, role=None, config=os.path.abspath(path), kept_shared=True)
    (state / TEARDOWN_RECORD).write_text(json.dumps(record_json(record)))
    _configured(path, AGAIN if again else BEFORE)
    aws = Aws()                     # the service's stream, there: it never says the AWS part is done
    missing = host_state.before_clone(cfg, str(path), aws=aws, state_dir=state)
    assert missing is not None
    if again:
        # The no-clone answer itself: the AWS side is there (the service's), the clone's script next.
        base = host_state.no_clone(cfg, path)
        assert base is not None and missing.what == base.what and aws.calls == 1, (missing.what, aws.calls)
    else:
        assert missing.what == host_state.TEARDOWN_STATE and aws.calls == 0, (missing.what, aws.calls)
