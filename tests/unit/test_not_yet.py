# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The "not yet" states (STYLE rule 1; the 2026-12-07 output review, findings NS1, X2, NS7, E13,
F6, S9 and CRIT-03): planned states, not failures, that every screen words the same way from
``host_state``.

- Before the AWS preparation: configure wrote ``target.clone_of``, so status, init and check named
  the clone and skipped Step 3. They read the Kinesis stream (and its CDC stream) as ``dfr`` does,
  capped at ``host_state.AWS_READ_SECONDS``, and give dfr's rows 7 and 8: ``[aws_missing]`` or
  ``[cdc_not_active]``, the preparation's next step, never the clone's script. A read that does not
  answer, or a teardown's record, sends to ``dfr`` (``see the next step``).
- After the clone, before the first start: ``_dfr_meta`` missing is ``not yet: the clone is
  configured; replication has not started`` with ``dfr start`` (status, ``rollback --dry-run``,
  the admin verbs); a schema version older than this build's is ``the target was prepared by an
  older version``, with ``dfr start`` too. The schema numbers with ``--verbose`` only.

Status's own screens before the clone are ``test_status_outage.py``'s, the no-clone screens
``test_no_clone.py``'s.
"""

from __future__ import annotations

import io
import json
import re
from pathlib import Path
from typing import Any, Optional

import pytest

from dsql_fallback_replicator import activity, host_state
from dsql_fallback_replicator.cli import check_cmd, commands, init_cmd, next_cmd, status_cmd, surface
from dsql_fallback_replicator.cli.main import main
from dsql_fallback_replicator.cli.output import format_error
from dsql_fallback_replicator.cli.report import render_json, render_text
from dsql_fallback_replicator.config import load_config
from dsql_fallback_replicator.config.model import ReplicatorConfig
from dsql_fallback_replicator.errors import ReplicatorError
from dsql_fallback_replicator.exit_codes import StatusExitCode
from dsql_fallback_replicator.meta import schema
from dsql_fallback_replicator.runnable import Command, dfr
from dsql_fallback_replicator.services import Services
from dsql_fallback_replicator.source.aws import CdcStreamInfo, KinesisStreamInfo

from .runnable_checks import rendered_problems
from .setup_harness import CLUSTER, KINESIS
from .test_no_clone import DENIED, Aws, Unopened, configuration, loaded

MISSING = "_dfr_meta does not exist on the target"
OLDER = "_dfr_meta is at schema version 8; this replicator needs 9"
NEWER = "_dfr_meta is at schema version 10, newer than this replicator understands (9)"


class Cdc(Aws):
    """The Kinesis stream is there; the cluster's CDC streams are ``streams``."""

    def __init__(self, *streams: CdcStreamInfo) -> None:
        super().__init__()
        self.streams = streams

    def kinesis_stream(self, arn: str) -> Any:
        self.calls += 1
        return KinesisStreamInfo(arn, "ACTIVE", None, 168)  # type: ignore[arg-type]

    def cdc_streams(self, cluster_id: str) -> tuple[CdcStreamInfo, ...]:
        return self.streams


@pytest.fixture
def service(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[ReplicatorConfig, Path]:
    """The service's configuration as configure writes it (before the clone), no setup line in the
    activity log, and the host's place for the bootstrap block."""
    cfg, path = loaded(tmp_path / "etc")
    monkeypatch.setattr(host_state, "HOST_CONFIG", str(path))
    monkeypatch.setattr(status_cmd, "HOST_CONFIG", str(path))
    monkeypatch.setattr(next_cmd, "_place", lambda cfg: ("i-0abc1234def567890", "ap-northeast-2"))
    monkeypatch.setattr(activity, "current", activity.Settings(path=None))
    (tmp_path / "state").mkdir()
    return cfg, path


# --------------------------------------------------------------------------- before the AWS preparation (NS1)


def test_before_the_preparation_check_and_init_name_it_not_the_clone(tmp_path: Path,
                                                                     service: tuple[ReplicatorConfig, Path]) -> None:
    """The item is dfr's row 7 (``[aws_missing]``, ✗ and exit 1 kept), its next step the bootstrap
    block (no preparation was printed on this host): the clone's script would fail before it. The
    denial is said as dfr says it before a preparation, "no access ... yet" (NEXT-2: the bare
    AccessDenied sent the operator to IAM); after one it is named (below)."""
    cfg, path = service
    services = Unopened(tmp_path / "state", aws=Aws(DENIED))
    report = check_cmd.full_check_report(cfg, services, config_label=str(path))
    text = render_text(report, title=False)
    assert report.exit_code == 1 and services.aws.calls == 1  # type: ignore[attr-defined]
    # check's own layout is its owner's: here dfr's words (G02-aws-missing-bootstrap) and the block.
    lines = text.splitlines()
    assert lines[0] == f"not yet: {host_state.AWS_NOT_DONE}", text
    assert "  ✗ prepared  not yet: the host has no access to the Kinesis stream dfr-cdc" in lines, text
    at = lines.index(f"next: [admin shell] {host_state.AWS_BLOCK_NOTE}:")
    assert lines[at - 1] == "" and lines[at + 1] == "  -- copy from here: 31 lines " + "-" * 46, text
    assert lines[at + 2] == "    mkdir -p ~/dfr-setup && cd ~/dfr-setup && rm -f dfr-prepare.sh", text
    assert lines[at + 3].startswith("    I=i-0abc1234def567890 R=ap-northeast-2"), text
    assert lines[-1] == "  -- to here " + "-" * 63 and "dfr-run clone" not in text   # no More: line
    # The [code] is --verbose's (the 2026-12-18 redesign).
    assert "[aws_missing]" not in text and "[aws_missing]" in render_text(report, title=False, verbose=True)
    assert rendered_problems(text, strict_width=True) == [], text
    # The documents keep their schema: the item's code and the verdict say it.
    out = io.StringIO()
    assert check_cmd.run_check(cfg, Unopened(tmp_path / "state", aws=Aws(DENIED)), config_label=str(path), out=out,
                               as_json=True) == 1
    run_check = json.loads(out.getvalue())
    assert [item["code"] for item in run_check["items"]] == ["aws_missing"]
    assert run_check["verdict"] == f"replication would not start yet: {host_state.AWS_NOT_DONE}"
    # init says it as it cannot run yet, with the same item and step.
    out = io.StringIO()
    assert init_cmd.run_init(cfg, Unopened(tmp_path / "state", aws=Aws(DENIED)), config_label=str(path),
                             out=out) == 1
    screen = out.getvalue()
    assert f"\nnot yet: {host_state.AWS_NOT_DONE}\n  ✗ prepared  not yet: the host" in screen, screen
    assert f"dfr-cdc\n\nnext: [admin shell] {host_state.AWS_BLOCK_NOTE}:\n" in screen and "dfr-run clone" not in screen
    assert screen.endswith("  -- to here ---------------------------------------------------------------\n"), screen
    assert rendered_problems(screen, strict_width=True) == [], screen


def test_once_a_preparation_was_printed_the_step_is_the_script_again(tmp_path: Path,
                                                                     service: tuple[ReplicatorConfig, Path]) -> None:
    from datetime import datetime, timezone

    cfg, path = service
    log = tmp_path / "activity.log"
    now = datetime(2026, 12, 7, 9, 0, tzinfo=timezone.utc)
    log.write_text(activity.line(["setup"], result=f"exit 0 · 0.4s · tools {surface.TOOLS_VERSION}", now=now,
                                 user="ssm-user") + "\n")
    activity.current = activity.Settings(path=str(log))
    report = check_cmd.full_check_report(cfg, Unopened(tmp_path / "state", aws=Aws(DENIED)), config_label=str(path))
    text = render_text(check_cmd.text_reports(report)[0], title=False)        # the screen dfr check prints
    # The lone "not yet" item's step is the screen's next: (V2-10 b), in dfr's words after a
    # preparation (G02-aws-missing-rerun): line 1, the fact as its ✗ row, no citation; the
    # document keeps the step on the item.
    assert text == (f"not yet: {host_state.AWS_NOT_COMPLETE}\n"
                    "  ✗ this host may not read the Kinesis stream dfr-cdc\n"
                    "\n"
                    f"next: [admin shell] {host_state.AWS_AGAIN_NOTE}:\n"
                    "    cd ~/dfr-setup && ./dfr-run prepare"), text
    assert "AccessDenied" not in text and "[aws_missing]" in render_text(report, title=False, verbose=True)
    document = render_json(report)
    assert [c["text"] for c in document["items"][0]["commands"]] == ["cd ~/dfr-setup && ./dfr-run prepare"]
    assert document["next"] == {"note": None, "commands": []}
    assert rendered_problems(text, strict_width=True) == [], text


def test_a_cdc_stream_that_does_not_deliver_is_row_8(tmp_path: Path, service: tuple[ReplicatorConfig, Path]) -> None:
    cfg, path = service
    failed = CdcStreamInfo(CLUSTER, "s-0123", "FAILED", error="the Kinesis stream was deleted", kinesis_arn=KINESIS)
    report = check_cmd.full_check_report(cfg, Unopened(tmp_path / "state", aws=Cdc(failed)), config_label=str(path))
    text = render_text(check_cmd.text_reports(report)[0], title=False)        # the screen dfr check prints
    assert report.exit_code == 1 and [c.code for c in report.checks if c.state == "fail"] == ["cdc_not_active"]
    # dfr's words (G02-aws-missing-rerun's form): the fact a ✗ row, the item's own step as next: (a
    # new CDC stream, not the preparation); why no change reaches Kinesis is --verbose's.
    assert text == (f"not yet: {host_state.AWS_NOT_COMPLETE}\n"
                    "  ✗ the CDC stream is FAILED\n"
                    "\n"
                    "next: [admin shell] create a new CDC stream:\n"
                    "    cd ~/dfr-setup && ./dfr-run stream"), text
    verbose = render_text(check_cmd.text_reports(report)[1], title=False, verbose=True)
    assert "the CDC stream s-0123 is FAILED" in verbose and "no change reaches Kinesis" in " ".join(verbose.split())
    # The stream's id is --verbose's (V2-01).
    assert "s-0123" not in text and "the CDC stream s-0123 is FAILED" in render_text(report, title=False, verbose=True)
    assert "./dfr-run stream" in text and "dfr-run clone" not in text
    assert rendered_problems(text, strict_width=True) == [], text
    # No CDC stream delivers to the Kinesis stream: row 7, the preparation makes one.
    report = check_cmd.full_check_report(cfg, Unopened(tmp_path / "state", aws=Cdc()), config_label=str(path))
    assert [c.code for c in report.checks if c.state == "fail"] == ["aws_missing"]
    # A CDC stream that delivers: the clone is the step.
    active = CdcStreamInfo(CLUSTER, "s-0123", "ACTIVE", kinesis_arn=KINESIS)
    report = check_cmd.full_check_report(cfg, Unopened(tmp_path / "state", aws=Cdc(active)), config_label=str(path))
    assert [c.code for c in report.checks if c.state == "fail"] == ["no_clone"]


def test_a_teardown_s_record_or_a_read_that_cannot_tell_sends_to_dfr(tmp_path: Path,
                                                                    service: tuple[ReplicatorConfig, Path],
                                                                    monkeypatch: pytest.MonkeyPatch) -> None:
    """dfr's rows 4-6 come before rows 7 and 8: a teardown's record stands, and dfr says what it
    means; Kinesis out of reach cannot tell either. Neither reads as the clone's script."""
    cfg, path = service
    unreachable = ReplicatorError("Kinesis is out of reach", kind="unavailable")
    unreachable.counts_as_crash = False
    report = check_cmd.full_check_report(cfg, Unopened(tmp_path / "state", aws=Aws(unreachable)),
                                         config_label=str(path))
    text = render_text(check_cmd.text_reports(report)[0], title=False)        # the screen dfr check prints
    assert text == (f"{host_state.NO_CLONE_STATE}\n"
                    "\n"
                    f"next: [host] {host_state.NEXT_STEP_NOTE}:\n"
                    "    dfr"), text
    assert [c.code for c in report.checks if c.state == "fail"] == ["no_clone"]
    # A record that stands, on a host configured before its host part (after it, once its AWS
    # part is done: the preparation again, test_reprepare_after_teardown).
    from datetime import datetime, timedelta, timezone

    from dsql_fallback_replicator.cli.teardown_cmd import TeardownRecord

    done = datetime.fromtimestamp(path.stat().st_mtime, timezone.utc) + timedelta(minutes=1)
    record = TeardownRecord(host_done_at=done, by="jdoe", rolled_back=False, delete_clone=False, clone=None,
                            original=None, region="ap-northeast-2", kinesis_stream_arn=KINESIS, cdc_stream_id=None,
                            instance_id=None, role=None)
    monkeypatch.setattr(host_state, "current_teardown", lambda *a, **k: record)
    aws = Aws()
    report = check_cmd.full_check_report(cfg, Unopened(tmp_path / "state", aws=aws), config_label=str(path))
    # check's and status's layouts are their owners'; the state's words and dfr as the step are host_state's.
    text = render_text(report, title=False)
    assert aws.calls == 0 and text == (
        "check: replication would not start: a teardown is recorded on this host\n"
        "  ✗ prepared  no clone: a teardown is recorded on this host\n"
        "\n"
        "next: [host] see what is left of the teardown:\n"
        "    dfr"), text
    assert render_text(check_cmd.text_reports(report)[0], title=False) == text
    out = io.StringIO()
    status_cmd.run_status(cfg, Unopened(tmp_path / "state", aws=Aws()), config_label=str(path), out=out)
    assert out.getvalue().startswith("UNAVAILABLE  no clone: a teardown is recorded on this host\n"), out.getvalue()
    assert out.getvalue().endswith("\n\nnext: [host] see what is left of the teardown:\n    dfr\n"), out.getvalue()
    out = io.StringIO()
    init_cmd.run_init(cfg, Unopened(tmp_path / "state", aws=Aws()), config_label=str(path), out=out)
    assert "\ninit cannot run: a teardown is recorded on this host\n" in out.getvalue()


def test_no_aws_client_cannot_tell(tmp_path: Path, service: tuple[ReplicatorConfig, Path]) -> None:
    cfg, path = service
    missing = host_state.before_clone(cfg, str(path), aws=None, state_dir=tmp_path / "state")
    assert isinstance(missing, host_state.NoClone) and missing.commands == (Command("dfr"),)
    assert missing.action == host_state.NEXT_STEP_NOTE and missing.code == "no_clone"


# --------------------------------------------------------------------------- after the clone, before the start (CRIT-03)


class Unprepared(Services):
    """The clone is there; its ``_dfr_meta`` is not (or is at another schema version)."""

    def __init__(self, tmp_path: Path, what: str) -> None:
        super().__init__(aws=Aws(), resolver=None, state_dir=tmp_path)  # type: ignore[arg-type]
        self.what = what

    def open_target(self, cfg: ReplicatorConfig, *, admin: bool = False) -> Any:
        raise schema.StateStoreVersionError(self.what)


# G07-status-before-start (without the deadline: these fakes have no Kinesis stream to read).
NOT_STARTED_SCREEN = """\
UNAVAILABLE  not yet: replication has not started

next: [host] start replication:
    dfr start"""


def _cloned(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, name: str = "config.yaml") -> tuple[ReplicatorConfig,
                                                                                                    Path]:
    """After the clone; main()'s state directory (the host's records) is the test's own."""
    monkeypatch.setenv("DFR_STATE_DIR", str(tmp_path / "host-state"))
    monkeypatch.setattr(activity, "current", activity.Settings(path=None))
    path = configuration(tmp_path / "etc", name, cloned=True)
    monkeypatch.setattr(host_state, "HOST_CONFIG", str(tmp_path / "etc" / "config.yaml"))
    monkeypatch.setattr(status_cmd, "HOST_CONFIG", str(tmp_path / "etc" / "config.yaml"))
    return load_config(path, environ={}), path


def test_status_after_the_clone_says_not_started_yet_with_the_start(tmp_path: Path,
                                                                   monkeypatch: pytest.MonkeyPatch) -> None:
    cfg, path = _cloned(tmp_path, monkeypatch)
    out = io.StringIO()
    code = status_cmd.run_status(cfg, Unprepared(tmp_path, MISSING), config_label=str(path), out=out)
    assert code == StatusExitCode.UNAVAILABLE
    assert out.getvalue() == NOT_STARTED_SCREEN + "\n"
    assert rendered_problems(out.getvalue(), strict_width=True) == []
    out = io.StringIO()
    status_cmd.run_status(cfg, Unprepared(tmp_path, MISSING), config_label=str(path), out=out, verbose=True)
    assert f"UNAVAILABLE  {host_state.NOT_STARTED}\n  {MISSING}\n\nnext:" in out.getvalue(), out.getvalue()
    # After an upgrade that needs _dfr_meta migrated: an older version, dfr start too.
    out = io.StringIO()
    status_cmd.run_status(cfg, Unprepared(tmp_path, OLDER), config_label=str(path), out=out)
    # The start migrates _dfr_meta, one way: start's preview and question say it, where the
    # decision is made (G07-status-before-start).
    assert out.getvalue() == ("UNAVAILABLE  not yet: _dfr_meta is not migrated to this version\n"
                              "\n"
                              "next: [host] start replication:\n"
                              "    dfr start\n"), out.getvalue()
    assert rendered_problems(out.getvalue(), strict_width=True) == []
    # --verbose after the clone: no title either (G07-status-before-start), the schema numbers.
    out = io.StringIO()
    status_cmd.run_status(cfg, Unprepared(tmp_path, OLDER), config_label=str(path), out=out, verbose=True)
    assert out.getvalue().startswith("UNAVAILABLE  not yet: _dfr_meta is not migrated to this version\n"
                                     f"  {OLDER}\n"
                                     "\n"
                                     "next: [host] start replication:"), out.getvalue()
    out = io.StringIO()
    status_cmd.run_status(cfg, Unprepared(tmp_path, MISSING), config_label=str(path), out=out, as_json=True)
    document = json.loads(out.getvalue())
    assert document["exit_code"] == 3 and document["error"]["commands"][0]["text"] == "dfr start"
    assert document["error"]["what"] == host_state.NOT_STARTED and document["error"]["why"] == MISSING
    out = io.StringIO()
    activity.reset()
    status_cmd.run_status(cfg, Unprepared(tmp_path, OLDER), config_label=str(path), out=out, as_json=True)
    assert json.loads(out.getvalue())["error"]["why"] == OLDER
    # --json prints no line 1, and records it (G09): the activity list says UNAVAILABLE.
    assert activity.said_text() == "UNAVAILABLE  not yet: _dfr_meta is not migrated to this version"
    activity.reset()


def test_the_runbook_quotes_the_not_started_screen() -> None:
    from .test_deploy import _quoted_blocks

    # The runbook's quote: line 1 and the step as status prints them; its label may carry the
    # start's deadline (G07-status-before-start).
    first, blank, _, command = NOT_STARTED_SCREEN.splitlines()
    quoted = [block for block in _quoted_blocks() if block[:2] == ["$ dfr status", first]]
    assert quoted, "the runbook quotes no dfr status screen that starts with " + first
    for block in quoted:
        assert len(block) == 5 and block[2] == blank and block[4] == command, block
        assert re.fullmatch(r"next: \[host\] start replication( before \d{4}-\d\d-\d\d \d\d:\d\d UTC)?:",
                            block[3]), block


def test_not_started_keeps_the_error_s_code_and_leaves_the_rest(tmp_path: Path,
                                                                monkeypatch: pytest.MonkeyPatch) -> None:
    _cloned(tmp_path, monkeypatch)
    err = schema.StateStoreVersionError(MISSING)
    explained = host_state.not_started(err)
    assert explained is not None and (explained.exit_code, explained.kind) == (err.exit_code, err.kind)
    assert (explained.what, explained.why, explained.commands) == (host_state.NOT_STARTED, None, (dfr("start"),))
    assert host_state.not_started(err, verbose=True).why == MISSING  # type: ignore[union-attr]
    older = host_state.not_started(schema.StateStoreVersionError(OLDER), verbose=True)
    assert older is not None and (older.what, older.why) == (host_state.OLDER_VERSION, OLDER)
    # A newer _dfr_meta needs the newer replicator, not a start; any other error stands.
    assert host_state.not_started(schema.StateStoreVersionError(NEWER)) is None
    assert host_state.not_started(ReplicatorError(MISSING)) is None


def test_a_rehearsal_s_next_step_is_its_own_init(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _, path = _cloned(tmp_path, monkeypatch, "rehearsal.yaml")
    explained = host_state.not_started(schema.StateStoreVersionError(MISSING))
    assert explained is not None and explained.action == host_state.REHEARSAL_ACTION
    [command] = explained.commands
    assert command.text.endswith(f"{path} init") and "dfr start" not in command.text
    # After an upgrade its init migrates _dfr_meta: one way, said before init's question.
    older = host_state.not_started(schema.StateStoreVersionError(OLDER))
    assert older is not None and older.action == host_state.REHEARSAL_OLDER_ACTION
    assert older.what == host_state.OLDER_VERSION == "not yet: _dfr_meta is not migrated to this version"
    # That it is one way is said where the decision is made, init's and start's preview and
    # question (G02-clone-made-not-prepared), not in the step's label.
    assert host_state.REHEARSAL_OLDER_ACTION == "prepare the target" and host_state.OLDER_ACTION == "start replication"


def _raising_after_the_load(path: Path, error: BaseException) -> Any:
    def handler(*args: Any, **kwargs: Any) -> int:
        load_config(path, environ={})       # as the command's own handler loads it
        raise error
    return handler


@pytest.mark.parametrize(("verbose", "why"), [(False, None), (True, MISSING)], ids=["default", "verbose"])
def test_rollback_dry_run_before_the_start_is_not_yet(verbose: bool, why: Optional[str], tmp_path: Path,
                                                      monkeypatch: pytest.MonkeyPatch,
                                                      capsys: pytest.CaptureFixture[str]) -> None:
    """CRIT-03: the error form, through main(), with the clone script's own next step."""
    _, path = _cloned(tmp_path, monkeypatch)
    error = schema.StateStoreVersionError(MISSING)
    monkeypatch.setattr(commands, "cmd_rollback", _raising_after_the_load(path, error))
    code = main([str(path), "rollback", "--dry-run", *(["--verbose"] if verbose else [])])
    err = capsys.readouterr().err
    assert code == int(error.exit_code)
    # A "not yet" is no error: no "error:" (FOUND, the 2026-12-07 output review).
    assert err == ("not yet: replication has not started\n"
                   + (f"  why: {why}\n" if why else "")
                   + "\n"                  # one blank line before next: (R-D)
                   "next: [host] start replication:\n"
                   "    dfr start\n"), err
    assert "dfr init" not in err and rendered_problems(err, strict_width=True) == []


def test_an_admin_verb_after_an_upgrade_says_an_older_version(tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
                                                              capsys: pytest.CaptureFixture[str]) -> None:
    _, path = _cloned(tmp_path, monkeypatch)
    monkeypatch.setattr(commands, "cmd_transactions_show",
                        _raising_after_the_load(path, schema.StateStoreVersionError(OLDER)))
    main([str(path), "admin", "transactions"])
    err = capsys.readouterr().err
    assert err == ("not yet: _dfr_meta is not migrated to this version\n"
                   "\n"
                   "next: [host] start replication:\n"
                   "    dfr start\n"), err
    assert rendered_problems(err, strict_width=True) == []
    assert "schema version" not in err
    # A newer one keeps its own words: run the newer replicator.
    monkeypatch.setattr(commands, "cmd_transactions_show",
                        _raising_after_the_load(path, schema.StateStoreVersionError(NEWER)))
    main([str(path), "admin", "transactions"])
    assert capsys.readouterr().err.startswith("error: _dfr_meta is at schema version 10, newer than this")


def test_the_words_are_host_state_s(tmp_path: Path) -> None:
    """One wording for each "not yet" (the module docstring's API)."""
    assert host_state.cannot_run_yet("init", host_state.NO_CLONE) == "init cannot run yet: no clone yet"
    assert host_state.would_not_yet("replication", host_state.NO_CLONE, "start") == (
        "replication would not start yet: no clone yet")
    assert host_state.would_not_yet("init", host_state.AWS_NOT_DONE) == (
        "init would not run yet: the AWS resources are not created")
    assert format_error(host_state.not_started(schema.StateStoreVersionError(MISSING)) or ReplicatorError("x"))


# --------------------------------------------------------------------------- the 2026-12-07 review of this change


class Interrupting:
    """The AWS read never answers; Ctrl-C comes while the command waits for it."""

    def __init__(self, *_: Any) -> None:
        pass

    def result(self, timeout: float) -> Any:
        raise KeyboardInterrupt


def test_ctrl_c_during_the_aws_read_is_the_command_s(tmp_path: Path, service: tuple[ReplicatorConfig, Path],
                                                     monkeypatch: pytest.MonkeyPatch) -> None:
    """A KeyboardInterrupt while status, init or check wait on the AWS read goes through to main()
    (``interrupted``, exit 130), never a read that cannot tell (STYLE rule 8)."""
    cfg, path = service
    monkeypatch.setattr(next_cmd, "_Read", Interrupting)
    with pytest.raises(KeyboardInterrupt):
        status_cmd.run_status(cfg, Unopened(tmp_path / "state"), config_label=str(path), out=io.StringIO())
    with pytest.raises(KeyboardInterrupt):
        status_cmd.run_status(cfg, Unopened(tmp_path / "state"), config_label=str(path), out=io.StringIO(),
                              watch=5.0, sleep=lambda seconds: None, iterations=3)
    with pytest.raises(KeyboardInterrupt):
        init_cmd.init_report(cfg, Unopened(tmp_path / "state"), config_label=str(path))
    with pytest.raises(KeyboardInterrupt):
        check_cmd.full_check_report(cfg, Unopened(tmp_path / "state"), config_label=str(path))
    with pytest.raises(KeyboardInterrupt):
        check_cmd.run_check(cfg, Unopened(tmp_path / "state"), config_label=str(path), out=io.StringIO())


def test_the_json_note_names_no_block_it_does_not_hold(tmp_path: Path, service: tuple[ReplicatorConfig, Path]) -> None:
    """status's error document has no block: its note is the step in words, not "paste this
    block"; the screen keeps the block under its own note."""
    cfg, path = service
    out = io.StringIO()
    status_cmd.run_status(cfg, Unopened(tmp_path / "state", aws=Aws(DENIED)), config_label=str(path), out=out,
                          as_json=True)
    error = json.loads(out.getvalue())["error"]
    assert (error["note"], error["commands"]) == (host_state.AWS_RUN_NOTE, [])
    missing = host_state.before_clone(cfg, str(path), aws=Aws(DENIED), state_dir=tmp_path / "state")
    assert missing is not None and missing.block and missing.block_note == host_state.AWS_BLOCK_NOTE
    assert missing.action == host_state.AWS_RUN_NOTE
    assert missing.next_lines()[0] == f"next: [admin shell] {host_state.AWS_BLOCK_NOTE}:"      # G02-aws-missing-bootstrap
    assert "paste this block" not in "\n".join(missing.next_lines())          # the markers say it (V2-10 c)


def test_a_failed_cdc_stream_has_its_own_why(tmp_path: Path, service: tuple[ReplicatorConfig, Path]) -> None:
    """A CDC stream FAILED after a preparation that finished: not "the preparation has not run"."""
    cfg, path = service
    failed = CdcStreamInfo(CLUSTER, "s-0123abcd", "FAILED", error="the Kinesis stream was deleted", kinesis_arn=KINESIS)
    out = io.StringIO()
    status_cmd.run_status(cfg, Unopened(tmp_path / "state", aws=Cdc(failed)), config_label=str(path), out=out)
    # status's own layout (its owner's): line 1 dfr's state, its why, then the step.
    shown = out.getvalue()
    lines = shown.splitlines()
    assert lines[0] == f"UNAVAILABLE  not yet: {host_state.AWS_NOT_COMPLETE}", shown
    assert lines[-2:] == ["next: [admin shell] create a new CDC stream:", "    cd ~/dfr-setup && ./dfr-run stream"]
    # Its own why, not the preparation's: --verbose's (the screen shows only the essential).
    assert "no change reaches Kinesis" not in shown and host_state.AWS_NOT_DONE_WHY not in shown, shown
    out = io.StringIO()
    status_cmd.run_status(cfg, Unopened(tmp_path / "state", aws=Cdc(failed)), config_label=str(path), out=out,
                          verbose=True)
    verbose = out.getvalue()
    assert f"\n  {host_state.CDC_NOT_ACTIVE_WHY}\n" in verbose and host_state.AWS_NOT_DONE_WHY not in verbose, verbose
    # The fact is the error's ✗ row (G02-aws-missing-rerun's form), for the screens that print it.
    missing = host_state.before_clone(cfg, str(path), aws=Cdc(failed), state_dir=tmp_path / "state")
    assert missing is not None and missing.code == "cdc_not_active" and missing.rows[0] == "the CDC stream is FAILED"
    assert (missing.why or "").startswith(host_state.CDC_NOT_ACTIVE_WHY), missing.why


def test_old_tools_with_the_aws_side_there_come_first_as_dfr_says(tmp_path: Path,
                                                                  service: tuple[ReplicatorConfig, Path]) -> None:
    """S35: dfr alone gives the tools-only block, then the clone's script; status and check give
    the same. The document keeps the clone's script."""
    from datetime import datetime, timezone

    cfg, path = service
    log = tmp_path / "activity.log"
    now = datetime(2026, 12, 7, 9, 0, tzinfo=timezone.utc)
    log.write_text(activity.line(["setup"], result="exit 0 · 0.4s · tools 1", now=now, user="ssm-user") + "\n")
    activity.current = activity.Settings(path=str(log))
    out = io.StringIO()
    status_cmd.run_status(cfg, Unopened(tmp_path / "state"), config_label=str(path), out=out)
    screen = out.getvalue()
    # One block that writes the tools and runs the clone's script, under the clone's own label
    # (G02-no-clone-old-tools); no then:. The ✗ row of the fact is the error's (rows), for the
    # screens that print it.
    lines = screen.splitlines()
    assert lines[0] == f"UNAVAILABLE  {host_state.NO_CLONE_STATE}", screen
    at = lines.index(f"next: [admin shell] {host_state.NO_CLONE_ACTION}:")
    assert lines[at - 1] == "" and lines[at + 1].startswith("  -- copy from here: "), screen
    assert "      DFR_TOOLS_ONLY=yes bash dfr-prepare.sh && ./dfr-run clone" in lines, screen
    assert lines[-1].startswith("  -- to here ") and "then:" not in screen, screen
    assert rendered_problems(screen, strict_width=True) == [], screen
    report = check_cmd.full_check_report(cfg, Unopened(tmp_path / "state"), config_label=str(path))
    text = render_text(report, title=False)
    screen_text = render_text(check_cmd.text_reports(report)[0], title=False)   # the screen dfr check prints
    for shown in (text, screen_text):
        assert f"next: [admin shell] {host_state.NO_CLONE_ACTION}:" in shown.splitlines(), shown
        assert "      DFR_TOOLS_ONLY=yes bash dfr-prepare.sh && ./dfr-run clone" in shown.splitlines(), shown
        assert "then:" not in shown, shown
    assert screen_text.startswith(f"{host_state.NO_CLONE_STATE}\n  ✗ {host_state.TOOLS_FACT}\n\nnext: "), screen_text
    out = io.StringIO()
    status_cmd.run_status(cfg, Unopened(tmp_path / "state"), config_label=str(path), out=out, as_json=True)
    error = json.loads(out.getvalue())["error"]
    assert error["note"] == host_state.NO_CLONE_ACTION
    assert [c["text"] for c in error["commands"]] == ["cd ~/dfr-setup && ./dfr-run clone"]


def test_the_dry_run_before_the_preparation_names_it(tmp_path: Path, service: tuple[ReplicatorConfig, Path]) -> None:
    """run --dry-run asks what dfr asks before the clone too (runbook, Why replication does not start)."""
    from dsql_fallback_replicator.cli import shadow_cmd

    cfg, path = service
    out = io.StringIO()
    code = shadow_cmd.run_shadow(cfg, Unopened(tmp_path / "state", aws=Aws(DENIED)), seconds=1.0, records=1,
                                 out=out, config_label=str(path))
    screen = out.getvalue()
    assert code == 1
    # The dry run's layout is its owner's: dfr's words for the state and the bootstrap block's label.
    assert f"dry run cannot run yet: {host_state.AWS_NOT_DONE}" in " ".join(screen.split()), screen   # V2-03
    assert "  ✗ prepared  not yet: the host has no access to the Kinesis stream dfr-cdc" in screen.splitlines()
    assert f"\n\nnext: [admin shell] {host_state.AWS_BLOCK_NOTE}:\n  -- copy from here: " in screen, screen
    assert "dfr-run clone" not in screen and rendered_problems(screen, strict_width=True) == [], screen
    out = io.StringIO()
    shadow_cmd.run_shadow(cfg, Unopened(tmp_path / "state"), seconds=1.0, records=1, out=out,
                          config_label=str(path), as_json=True)
    assert [item["code"] for item in json.loads(out.getvalue())["items"]] == ["no_clone"]


def test_not_started_reads_schema_s_own_errors(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """not_started matches require_current's texts: built through it, a wording change there
    fails here instead of turning CRIT-03 off."""
    _cloned(tmp_path, monkeypatch)

    class Db:
        def rollback(self) -> None:
            pass

    newest = schema.latest_version()
    found = {}
    for version in (0, newest - 1):
        monkeypatch.setattr(schema, "schema_version", lambda db, version=version: version)
        with pytest.raises(schema.StateStoreVersionError) as raised:
            schema.require_current(Db())  # type: ignore[arg-type]
        explained = host_state.not_started(raised.value, verbose=True, state_dir=tmp_path / "state")
        assert explained is not None and explained.why == raised.value.what
        found[version] = explained.what
    assert found == {0: host_state.NOT_STARTED, newest - 1: host_state.OLDER_VERSION}


def _drop(cfg: ReplicatorConfig, state: Path) -> None:
    from datetime import datetime, timedelta, timezone

    state.mkdir(exist_ok=True)
    host_state.write_drop_marker(state, host_state.DropMarker(
        datetime.now(timezone.utc) + timedelta(minutes=1), "jdoe", True, cfg.target.host, cfg.target.effective_port,
        cfg.target.database))


RECORDED_SCREEN = """\
UNAVAILABLE  no replication state: a state drop or a teardown is recorded

next: [host] see what to do next:
    dfr
"""


def test_a_drop_after_the_clone_is_no_first_start(tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
                                                  capsys: pytest.CaptureFixture[str]) -> None:
    """runbook (k): a state drop leaves no _dfr_meta and a drop marker. dfr says "dropped" and dfr
    start refuses: status and the error form must not say replication has not started."""
    cfg, path = _cloned(tmp_path, monkeypatch)
    state = tmp_path / "state"
    _drop(cfg, state)
    out = io.StringIO()
    code = status_cmd.run_status(cfg, Unprepared(state, MISSING), config_label=str(path), out=out)
    assert code == StatusExitCode.UNAVAILABLE and out.getvalue() == RECORDED_SCREEN, out.getvalue()
    assert rendered_problems(out.getvalue(), strict_width=True) == []
    out = io.StringIO()                                      # --verbose: no title after the clone (G07)
    status_cmd.run_status(cfg, Unprepared(state, MISSING), config_label=str(path), out=out, verbose=True)
    assert out.getvalue().startswith(
        "UNAVAILABLE  no replication state: a state drop or a teardown is recorded\n"), out.getvalue()
    # main() reads the host's state directory (DFR_STATE_DIR here).
    _drop(cfg, tmp_path / "host-state")
    monkeypatch.setattr(commands, "cmd_rollback",
                        _raising_after_the_load(path, schema.StateStoreVersionError(MISSING)))
    main([str(path), "rollback", "--dry-run"])
    err = capsys.readouterr().err
    assert err == ("no replication state: a state drop or a teardown is recorded\n"
                   "\n"
                   "next: [host] see what to do next:\n"
                   "    dfr\n"), err
    # A marker that cannot be read counts as standing; an older _dfr_meta is still an older one.
    (state / host_state.DROP_MARKER).write_text("{")
    assert host_state.not_started(schema.StateStoreVersionError(MISSING), state_dir=state).what == (  # type: ignore[union-attr]
        host_state.RECORDED_STATE)
    assert host_state.not_started(schema.StateStoreVersionError(OLDER), state_dir=state).what == (  # type: ignore[union-attr]
        host_state.OLDER_VERSION)


def test_a_teardown_after_the_clone_is_no_first_start(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """runbook (m): the host part dropped _dfr_meta and left its record (written as dfr's tests
    write it); a rehearsal names the program with its file."""
    from datetime import datetime, timedelta, timezone

    from .test_next_step import World

    cfg, path = _cloned(tmp_path, monkeypatch)
    world = World(tmp_path / "world")
    (tmp_path / "world").mkdir()
    world.teardown(datetime.now(timezone.utc) + timedelta(minutes=1))
    out = io.StringIO()
    status_cmd.run_status(cfg, Unprepared(world.state_dir, MISSING), config_label=str(path), out=out)
    # What dfr alone says of the teardown (host_state.taken_down): this record names no original.
    assert out.getvalue() == ("UNAVAILABLE  not yet: the AWS part of the teardown is not done\n"
                              "  ✗ the original is not the host part's (it had none)\n"
                              "\n"
                              "next: [admin shell] once it is set back, delete the AWS resources:\n"
                              "    cd ~/dfr-setup && ./dfr-run teardown\n"), out.getvalue()
    _, rehearsal = _cloned(tmp_path / "rehearsal", monkeypatch, "rehearsal.yaml")
    monkeypatch.setattr(host_state, "HOST_CONFIG", str(path))
    explained = host_state.not_started(schema.StateStoreVersionError(MISSING), state_dir=world.state_dir)
    assert explained is not None and explained.what == host_state.RECORDED_STATE
    [command] = explained.commands
    assert command.text.endswith(f" {rehearsal}") and command.text.startswith("sudo -u dfr ")
    # Without a record it is the first start.
    assert host_state.not_started(schema.StateStoreVersionError(MISSING), state_dir=tmp_path / "none").what == (  # type: ignore[union-attr]
        host_state.NOT_STARTED)
