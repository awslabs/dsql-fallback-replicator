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
    assert text.startswith(
        "check: run would not start yet: the AWS preparation is not done\n"
        "  ✗ prepared  not yet: the host has no access to the Kinesis stream dfr-cdc\n"
        "              [aws_missing]\n"     # the code wraps alone (V2-06)
        "\n"                                # one blank line before next: (R-D)
        "next: [admin shell] create the AWS resources, with admin AWS credentials, on\n"  # CONF-1, CRIT-10
        "your PC or in CloudShell (getting started, Create the AWS resources):\n"        # 2 lines (V2-10 c)
        "  -- copy from here: 28 lines ----------------------------------------------\n"   # R-A (the host's arm: 3 lines; the CLI probe's: 4, other34)
        "    mkdir -p ~/dfr-setup && cd ~/dfr-setup && rm -f dfr-prepare.sh\n"
        "    I=i-0abc1234def567890 R=ap-northeast-2"), text
    assert text.endswith("\n  -- to here ---------------------------------------------------------------\n"
                         "More: dfr check --verbose") and "dfr-run clone" not in text
    assert rendered_problems(text, strict_width=True) == [], text
    # The documents keep their schema: the item's code and the verdict say it.
    out = io.StringIO()
    assert check_cmd.run_check(cfg, Unopened(tmp_path / "state", aws=Aws(DENIED)), config_label=str(path), out=out,
                               as_json=True) == 1
    run_check = json.loads(out.getvalue())
    assert [item["code"] for item in run_check["items"]] == ["aws_missing"]
    assert run_check["verdict"] == "run would not start yet: the AWS preparation is not done"
    # init says it as it cannot run yet, with the same item and step.
    out = io.StringIO()
    assert init_cmd.run_init(cfg, Unopened(tmp_path / "state", aws=Aws(DENIED)), config_label=str(path),
                             out=out) == 1
    screen = out.getvalue()
    assert "\ninit cannot run yet: the AWS preparation is not done\n  ✗ prepared  not yet: the host" in screen
    assert "[aws_missing]\n\nnext: [admin shell] create the AWS resources, with admin" in screen
    assert screen.endswith("\nMore: dfr init --verbose\n") and "dfr-run clone" not in screen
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
    text = render_text(report, title=False)
    # The lone "not yet" item's step is the screen's next: (V2-10 b); the document keeps it on the item.
    assert ("              AccessDenied [aws_missing]\n"
            "\n"
            "next: [admin shell] create the AWS resources\n"
            "(getting started, Create the AWS resources):\n"
            "    cd ~/dfr-setup && ./dfr-run prepare\n"
            "\n"
            "More: dfr check --verbose") in text, text
    document = render_json(report)
    assert [c["text"] for c in document["items"][0]["commands"]] == ["cd ~/dfr-setup && ./dfr-run prepare"]
    assert document["next"] == {"note": None, "commands": []}
    assert rendered_problems(text, strict_width=True) == [], text


def test_a_cdc_stream_that_does_not_deliver_is_row_8(tmp_path: Path, service: tuple[ReplicatorConfig, Path]) -> None:
    cfg, path = service
    failed = CdcStreamInfo(CLUSTER, "s-0123", "FAILED", error="the Kinesis stream was deleted", kinesis_arn=KINESIS)
    report = check_cmd.full_check_report(cfg, Unopened(tmp_path / "state", aws=Cdc(failed)), config_label=str(path))
    text = render_text(report, title=False)
    assert report.exit_code == 1 and [c.code for c in report.checks if c.state == "fail"] == ["cdc_not_active"]
    assert text.startswith("check: run would not start yet: the AWS preparation is not done\n"
                           "  ✗ prepared  the CDC stream is FAILED (the Kinesis stream was deleted): no\n"
                           "              change reaches Kinesis [cdc_not_active]\n"
                           "\n"
                           "next: [admin shell] create a new CDC stream:\n"), text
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
    text = render_text(report, title=False)
    assert ("[no_clone]\n\nnext: see the next step (it checks the AWS preparation first):\n"
            "    dfr\n") in text, text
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
    assert aws.calls == 0 and render_text(report, title=False) == (
        "check: run would not start: a teardown is recorded on this host\n"
        "  ✗ prepared  no clone: a teardown is recorded on this host [no_clone]\n"
        "\n"
        "next: see what is left of the teardown:\n"
        "    dfr\n"
        "\n"
        "More: dfr check --verbose")
    out = io.StringIO()
    status_cmd.run_status(cfg, Unopened(tmp_path / "state", aws=Aws()), config_label=str(path), out=out)
    assert out.getvalue() == ("UNAVAILABLE  no clone: a teardown is recorded on this host\n"
                              "  its record is in the state directory; dfr reads it\n"
                              "\n"
                              "next: see what is left of the teardown:\n"
                              "    dfr\n")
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


NOT_STARTED_SCREEN = """\
UNAVAILABLE  not yet: the clone is configured; replication has not started

next: prepare it and start replication; it asks first
(getting started, Start replication):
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
    assert f"\nUNAVAILABLE  not yet: the clone is configured; replication has not started\n  {MISSING}\n\nnext:" \
        in out.getvalue()
    # After an upgrade that needs _dfr_meta migrated: an older version, dfr start too.
    out = io.StringIO()
    status_cmd.run_status(cfg, Unprepared(tmp_path, OLDER), config_label=str(path), out=out)
    # The start migrates _dfr_meta, one way: said before its question does (rank 14 (1), batch C).
    assert out.getvalue() == ("UNAVAILABLE  the target was prepared by an older version\n"
                              "\n"
                              "next: migrate _dfr_meta and start replication, one way: an older version\n"
                              "cannot read it after; it asks first:\n"
                              "    dfr start\n")
    assert rendered_problems(out.getvalue(), strict_width=True) == []
    out = io.StringIO()
    status_cmd.run_status(cfg, Unprepared(tmp_path, MISSING), config_label=str(path), out=out, as_json=True)
    document = json.loads(out.getvalue())
    assert document["exit_code"] == 3 and document["error"]["commands"][0]["text"] == "dfr start"
    assert document["error"]["what"] == host_state.NOT_STARTED and document["error"]["why"] == MISSING
    out = io.StringIO()
    status_cmd.run_status(cfg, Unprepared(tmp_path, OLDER), config_label=str(path), out=out, as_json=True)
    assert json.loads(out.getvalue())["error"]["why"] == OLDER


def test_the_runbook_quotes_the_not_started_screen() -> None:
    from .test_deploy import _quoted_blocks

    assert ["$ dfr status", *NOT_STARTED_SCREEN.splitlines()] in _quoted_blocks()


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
    assert older.action.startswith("migrate _dfr_meta with its init, one way: an older version cannot read it after")
    assert host_state.OLDER_ACTION.startswith("migrate _dfr_meta and start replication, one way: ")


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
    assert err == ("not yet: the clone is configured; replication has not started\n"
                   + (f"  why: {why}\n" if why else "")
                   + "\n"                  # one blank line before next: (R-D)
                   "  next: prepare it and start replication; it asks first\n"
                   "        (getting started, Start replication):\n"
                   "    dfr start\n"), err
    assert "dfr init" not in err and rendered_problems(err, strict_width=True) == []


def test_an_admin_verb_after_an_upgrade_says_an_older_version(tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
                                                              capsys: pytest.CaptureFixture[str]) -> None:
    _, path = _cloned(tmp_path, monkeypatch)
    monkeypatch.setattr(commands, "cmd_transactions_show",
                        _raising_after_the_load(path, schema.StateStoreVersionError(OLDER)))
    main([str(path), "admin", "transactions"])
    err = capsys.readouterr().err
    assert err == ("the target was prepared by an older version\n"
                   "\n"
                   "  next: migrate _dfr_meta and start replication, one way: an older version\n"
                   "        cannot read it after; it asks first:\n"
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
    assert host_state.would_not_yet("run", host_state.NO_CLONE, "start") == "run would not start yet: no clone yet"
    assert host_state.would_not_yet("init", host_state.AWS_NOT_DONE) == (
        "init would not run yet: the AWS preparation is not done")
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
    assert missing.action == host_state.AWS_RUN_NOTE and "with admin AWS credentials" in "\n".join(missing.next_lines())
    assert "paste this block" not in "\n".join(missing.next_lines())          # the markers say it (V2-10 c)


def test_a_failed_cdc_stream_has_its_own_why(tmp_path: Path, service: tuple[ReplicatorConfig, Path]) -> None:
    """A CDC stream FAILED after a preparation that finished: not "the preparation has not run"."""
    cfg, path = service
    failed = CdcStreamInfo(CLUSTER, "s-0123abcd", "FAILED", error="the Kinesis stream was deleted", kinesis_arn=KINESIS)
    out = io.StringIO()
    status_cmd.run_status(cfg, Unopened(tmp_path / "state", aws=Cdc(failed)), config_label=str(path), out=out)
    assert out.getvalue() == (
        "UNAVAILABLE  not yet: the AWS preparation is not done (the CDC stream\n"
        "             is FAILED)\n"
        "  no change reaches Kinesis until a CDC stream delivers to it\n"
        "\n"
        "next: [admin shell] create a new CDC stream:\n"
        "    cd ~/dfr-setup && ./dfr-run stream\n"), out.getvalue()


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
    assert ("\n\nnext: [admin shell] the tools in ~/dfr-setup are older than this\n"   # V4
            "host's: write them again:\n"
            "  -- copy from here: 24 lines ----------------------------------------------\n"     # R-A (the host's arm)
            "    mkdir -p ~/dfr-setup && cd ~/dfr-setup && rm -f dfr-prepare.sh\n") in screen, screen
    assert screen.endswith("      DFR_TOOLS_ONLY=yes bash dfr-prepare.sh\n"
                           '    else echo "nothing ran: no whole script came from the host"; false; fi\n'
                           "  -- to here ---------------------------------------------------------------\n"
                           "then: [admin shell] create the clone once the migration's replication has\n"
                           "stopped (getting started, Create the clone):\n"
                           "    cd ~/dfr-setup && ./dfr-run clone\n"), screen
    assert rendered_problems(screen, strict_width=True) == [], screen
    report = check_cmd.full_check_report(cfg, Unopened(tmp_path / "state"), config_label=str(path))
    text = render_text(report, title=False)
    assert "the target's checks wait for it [no_clone]\n\nnext: [admin shell] the tools in" in text, text
    assert "\nthen: [admin shell] create the clone once the migration's replication has\n" in text
    out = io.StringIO()
    status_cmd.run_status(cfg, Unopened(tmp_path / "state"), config_label=str(path), out=out, as_json=True)
    error = json.loads(out.getvalue())["error"]
    assert error["note"] == host_state.NO_CLONE_ACTION
    assert [c["text"] for c in error["commands"]] == ["cd ~/dfr-setup && ./dfr-run clone"]


def test_the_dry_run_before_the_preparation_names_it(tmp_path: Path, service: tuple[ReplicatorConfig, Path]) -> None:
    """run --dry-run asks what dfr asks before the clone too (runbook, Why run does not start)."""
    from dsql_fallback_replicator.cli import shadow_cmd

    cfg, path = service
    out = io.StringIO()
    code = shadow_cmd.run_shadow(cfg, Unopened(tmp_path / "state", aws=Aws(DENIED)), seconds=1.0, records=1,
                                 out=out, config_label=str(path))
    screen = out.getvalue()
    assert code == 1
    assert ("\ndry run cannot run yet: the AWS preparation is not done;\nnothing was read or written\n"   # V2-03
            "  ✗ prepared  not yet: the host has no access to the Kinesis stream dfr-cdc\n"
            "              [aws_missing]\n"
            "\n"
            "next: [admin shell] create the AWS resources, with admin AWS credentials, on\n") in screen, screen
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

next: see the next step (it reads the record):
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
    # main() reads the host's state directory (DFR_STATE_DIR here).
    _drop(cfg, tmp_path / "host-state")
    monkeypatch.setattr(commands, "cmd_rollback",
                        _raising_after_the_load(path, schema.StateStoreVersionError(MISSING)))
    main([str(path), "rollback", "--dry-run"])
    err = capsys.readouterr().err
    assert err == ("no replication state: a state drop or a teardown is recorded\n"
                   "\n"
                   "  next: see the next step (it reads the record):\n"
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
    assert out.getvalue() == RECORDED_SCREEN, out.getvalue()
    _, rehearsal = _cloned(tmp_path / "rehearsal", monkeypatch, "rehearsal.yaml")
    monkeypatch.setattr(host_state, "HOST_CONFIG", str(path))
    explained = host_state.not_started(schema.StateStoreVersionError(MISSING), state_dir=world.state_dir)
    assert explained is not None and explained.what == host_state.RECORDED_STATE
    [command] = explained.commands
    assert command.text.endswith(f" {rehearsal}") and command.text.startswith("sudo -u dfr ")
    # Without a record it is the first start.
    assert host_state.not_started(schema.StateStoreVersionError(MISSING), state_dir=tmp_path / "none").what == (  # type: ignore[union-attr]
        host_state.NOT_STARTED)
