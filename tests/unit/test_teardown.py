# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``dfr teardown``, the host part (§3.18, D38, D13), with fakes for its children and systemctl:
the preview and both words, typed or not; the clone question only without a rollback; ``--yes``,
and ``--delete-clone`` refused after a rollback; the order (the reports while run is up, an exit 2
of status kept and not a stop, the disable, the drop as dfr with ``--drop-freeze`` on a frozen
target, the record last); a refused drop stopping with no record and its facts kept for the next
run; a second run printing the ``then:`` block again; not root refused; no terminal: the
preview, exit 2 (a pipe on a terminal's output says why). The facts are read as dfr, by this
module run as a child."""

from __future__ import annotations

import io
import json
import os
import signal
import stat
import subprocess
import sys
import time
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Iterator, Mapping, Optional

import pytest

from dsql_fallback_replicator import activity, host_state, systemd
from dsql_fallback_replicator.cli import admin_meta, teardown_cmd
from dsql_fallback_replicator.cli.output import plain
from dsql_fallback_replicator.cli.teardown_cmd import HostFacts, TeardownRecord
from dsql_fallback_replicator.errors import ReplicatorError
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.meta import operation

from .lock_fakes import Server
from .runnable_checks import problems, rendered_problems
from .setup_harness import CLUSTER, INSTANCE, KINESIS, clone_config

STREAM = "wxyz2345abcd6789efgh0ijklm"
FROZEN = datetime(2026, 12, 3, 10, 4, tzinfo=timezone.utc)
NOW = datetime(2026, 12, 4, 9, 12, 5, tzinfo=timezone.utc)
CONFIG = "/etc/dsql-fallback-replicator/config.yaml"
ACTIVE = "LoadState=loaded\nActiveState=active\nSubState=running\nUnitFileState=enabled\nMainPID=41234\n"
STOPPED = "LoadState=loaded\nActiveState=inactive\nSubState=dead\nUnitFileState=disabled\n"


@dataclass
class Host:
    """The replicator host: its children (as dfr), systemctl and the unit's state."""

    facts: Any = field(default_factory=lambda: HostFacts(meta=True, frozen_at=FROZEN, cdc_stream_id=STREAM))
    drop_code: int = 0
    pending: int = 2                                    # with drop_code: the definitions at the drop
    facts_code: int = 0
    active: bool = True
    ordered: bool = True                                # check that run is up for the reports, down for the drop
    calls: list[list[str]] = field(default_factory=list)
    # What the drop child reports it did (admin_meta.Dropped's fields beyond meta and frozen); by
    # default the configuration's admin role dropped the canary.
    canary: dict[str, Any] = field(default_factory=lambda: {"canary": "dropped",
                                                            "names": "table dfr._dfr_canary and schema dfr"})
    drop_document: Optional[dict[str, Any]] = None      # a drop child's document as is (an error)
    drop_stderr: str = ""                               # and what it wrote on standard error

    def __call__(self, argv: list[str], **kwargs: Any) -> SimpleNamespace:
        self.calls.append(list(argv))
        assert kwargs.get("stdin") is not None          # no child reads the operator's terminal
        if teardown_cmd.MODULE in argv and argv[argv.index(teardown_cmd.MODULE) + 1] == "drop":
            assert not self.active or not self.ordered  # after the disable
            if self.drop_document is not None:
                return SimpleNamespace(returncode=self.drop_code or 1, stdout=json.dumps(self.drop_document),
                                       stderr=self.drop_stderr)
            # drop_code: saved trigger definitions never restored (app.t1, app.t2 by default),
            # refused unless --force with that number, the one the teardown said (re-test P-27).
            if self.drop_code and argv[-2:] != ["--force", str(self.pending)]:
                return SimpleNamespace(returncode=self.drop_code, stderr="", stdout=json.dumps(
                    {"refused": {"pending": [f"app.t{n + 1}" for n in range(self.pending)],
                                 "frozen": "--drop-freeze" in argv}}))
            # --canary: a second teardown checks again a canary the first could not (never _dfr_meta).
            done = admin_meta.Dropped(**{"meta": "--canary" not in argv, "frozen": "--drop-freeze" in argv,
                                         "role": "admin", "pending": self.pending if self.drop_code else 0,
                                         "schema": "dfr", "cluster": "abcdefghijklmnopqrstuvwxyz", **self.canary})
            return SimpleNamespace(returncode=0 if done.canary_done else 1, stderr="",
                                   stdout=json.dumps({"dropped": admin_meta.dropped_json(done)}))
        if teardown_cmd.MODULE in argv:
            document = self.facts if isinstance(self.facts, dict) else teardown_cmd.facts_json(self.facts)
            return SimpleNamespace(returncode=self.facts_code, stdout=json.dumps(document), stderr="")
        if argv[-2:] == ["status", "--json"]:
            assert self.active or not self.ordered      # saved while run is up
            return SimpleNamespace(returncode=2, stdout='{"verdict": "BROKEN"}\n', stderr="")
        if argv[-2:] == ["rollback", "--json"]:
            assert self.active or not self.ordered
            return SimpleNamespace(returncode=1, stdout='{"command": "rollback"}\n', stderr="")
        if argv[:3] == ["systemctl", "disable", "--now"]:
            self.active = False
            return SimpleNamespace(returncode=0, stdout="", stderr="")
        if argv[:2] == ["systemctl", "stop"]:
            return SimpleNamespace(returncode=0, stdout="", stderr="")
        raise AssertionError(argv)

    def unit(self) -> Optional[systemd.UnitState]:
        return systemd.parse_show(ACTIVE if self.active else STOPPED)

    def words(self) -> list[list[str]]:
        """What each child ran, after runuser and env."""
        found = []
        for argv in self.calls:
            if argv[0] == "runuser":
                rest = argv[argv.index("env") + 1:]
                found.append([w for w in rest if "=" not in w or not w.split("=", 1)[0].isupper()])
            else:
                found.append(argv)
        return found


def teardown(tmp_path: Path, host: Host, *, typed: Optional[str] = None, yes: bool = False,
             delete_clone: bool = False, cfg: Any = None, monkeypatch: pytest.MonkeyPatch,
             euid: int = 0, role: Optional[str] = "ecommerce-host-role", config: str = CONFIG,
             color: bool = False, stdin: Optional[io.StringIO] = None,
             hold: Any = None) -> tuple[int, str, str]:
    """``config``: the file the host part is given; CONFIG (no file here) is taken as a fallback
    with its clone made, whatever is at that path on this machine (``host_state.no_clone``);
    ``color``: the CLI's color decision; ``stdin``: another standard input than the typed words
    (a terminal's, under a pipe); ``hold``: the teardown lock's holder (``Holding``), by default
    none (the runner is a fake: no holder child)."""
    monkeypatch.setattr(teardown_cmd, "_load", lambda path, environ: cfg or clone_config())
    if config == CONFIG:
        monkeypatch.setattr(host_state, "no_clone", lambda cfg, config_path=None, **what: None)
    tmp_path.mkdir(parents=True, exist_ok=True)
    monkeypatch.chdir(tmp_path.parent)              # the screens name the directory as given: short
    out, err = io.StringIO(), io.StringIO()
    code = teardown_cmd.run_teardown(
        config_path=config, yes=yes, delete_clone=delete_clone, out=out, err=err,
        stdin=io.StringIO(typed or "") if stdin is None else stdin, runner=host, read_unit=host.unit,
        euid=lambda: euid,
        environ={"DFR_STATE_DIR": tmp_path.name, "DFR_ENV_FILE": "/etc/dsql-fallback-replicator/env",
                 "SUDO_USER": "ssm-user"},
        clock=lambda: NOW, instance_id=lambda: INSTANCE, role=lambda: role, interactive=typed is not None,
        color=color, hold=hold)
    return code, out.getvalue(), err.getvalue()


def no_rollback() -> Host:
    return Host(facts=HostFacts(meta=True, cdc_stream_id=STREAM))


@pytest.fixture(autouse=True)
def _a_fresh_record() -> Iterator[None]:
    """What the host part keeps for its activity record (``activity.keep``) while no capture runs:
    each test's own (``kept``)."""
    activity.reset()
    yield
    activity.reset()


def kept() -> str:
    """What the host part has kept for its record so far (the steps, the full plan, the long
    sentences: G11-01, G11-03), and empties it."""
    return activity.kept_text()


def asked(out: str) -> str:
    """``out`` with each answered question on a line of its own, as a terminal shows it (the typed
    word and its Enter are the terminal's echo, not in ``out``): for the width checks."""
    return out.replace("(Enter cancels): ", "(Enter cancels):\n").replace("(Enter keeps it): ", "(Enter keeps it):\n")


# The host part's preview after a rollback (G11-02's form): one row a change, what stays, then the
# one question. The full plan of both parts is the record's (PLAN).
PREVIEW = """\
would take the fallback down (cannot be undone):
  stop    replication, and keep it off at boot
  drop    _dfr_meta on the clone, with the freeze record
  drop    the DSQL canary
  stays   the clone app-fallback (the application's database)
  stays   the original app, the DSQL cluster

Type teardown to take the host part down (Enter cancels): """

# The full plan, in the record before the question (G11-01's verbose_text).
PLAN = """\
teardown would take the fallback down
  on this host now:  save the final status and trust report, stop
                     replication, and keep it off at boot, drop _dfr_meta
                     (with the freeze record) and the DSQL canary
  in AWS, after:     the CDC and Kinesis streams, the CDC role, the host's
                     policies, the clone's parameter group (and its security
                     group, if the clone script made one)
                     (ap-northeast-2, account 111122223333)
  stays:             the clone app-fallback (the application's database
                     since the rollback at 2026-12-03 10:04 UTC), the
                     original app, the DSQL cluster, this host
"""

# The host part's end (G11-03): line 1, and the AWS part in the admin shell; no More:, no citation.
DONE = """\
done: the host part is taken down

next: [admin shell] delete the AWS resources:
    cd ~/dfr-setup && ./dfr-run teardown
"""

# Each step a ✓ line in the teardown's words, the exit codes of the final reports in the record
# only (the 2026-12-07 output review, findings F1, F21, NS15, X13): the record's, with the long
# sentence of what the host part did (G11-03's verbose_text).
STEPS = """\
  ✓ final status and trust report saved in {dir} (final-status.json,
    final-trust-report.json)
  ✓ replication stopped, and kept off at boot
  ✓ _dfr_meta dropped (with the freeze record)
  ✓ the DSQL canary dropped (table dfr._dfr_canary and schema dfr)
host part done: replication is off, _dfr_meta and the DSQL canary are
dropped; the final reports are in {dir}
"""


def drop_words(words: list[str]) -> list[str]:
    """The drop child's words after this module: ``drop CONFIG [--drop-freeze]``."""
    return words[words.index(teardown_cmd.MODULE) + 1:]


def test_after_a_rollback_the_host_part_goes_in_order_and_records_last(tmp_path: Path,
                                                                      monkeypatch: pytest.MonkeyPatch) -> None:
    host = Host()
    tmp_path = tmp_path / "state"
    code, out, err = teardown(tmp_path, host, typed="teardown\n", monkeypatch=monkeypatch)
    assert code == 0, out + err
    assert out == PREVIEW + DONE
    # The record keeps the full plan before the question and every step after the word (G11-01,
    # G11-03): what the screen leaves out.
    record_text = kept()
    assert record_text.startswith(PLAN) and record_text.endswith(STEPS.format(dir="state")), record_text
    # Every line within 76 columns, no --yes for a person, the AWS part one command (S4, S24, S27).
    assert rendered_problems(asked(out), strict_width=True, tolerate=()) == []
    words = host.words()
    assert [w[-3:] for w in words[1:4]] == [[CONFIG, "status", "--json"], [CONFIG, "rollback", "--json"],
                                            ["disable", "--now", systemd.UNIT]] and len(words) == 5
    assert words[0][-2:] == ["facts", CONFIG] and teardown_cmd.MODULE in words[0]
    assert drop_words(words[4]) == ["drop", CONFIG, "--drop-freeze"]          # this module, as dfr
    for argv in host.calls:
        if argv[0] == "runuser":
            assert argv[:4] == ["runuser", "-u", "dfr", "--"]
            # The drop child writes its own activity line, for the operator (the review of the K6
            # patch); the others write none.
            line = "DFR_BY=ssm-user" if "drop" in argv else "DFR_ACTIVITY=off"
            assert "DFR_NO_PROMPT=1" in argv and line in argv
            assert "DFR_STATE_DIR=state" in argv and "DFR_ENV_FILE=/etc/dsql-fallback-replicator/env" in argv
    assert not [argv for argv in host.calls if "--apply" in argv]       # the trust report is the dry run
    record = teardown_cmd.read_record(tmp_path)
    assert record == TeardownRecord(host_done_at=NOW, by="ssm-user", rolled_back=True, delete_clone=False,
                                    clone="app-fallback", original="app", region="ap-northeast-2",
                                    kinesis_stream_arn=KINESIS, cdc_stream_id=STREAM, instance_id=INSTANCE,
                                    role="ecommerce-host-role",
                                    final_reports={"final-status.json": 2, "final-trust-report.json": 1},
                                    canary="dropped", dsql_cluster=CLUSTER)
    assert (tmp_path / "final-status.json").read_text() == '{"verdict": "BROKEN"}\n'
    assert (tmp_path / "final-trust-report.json").read_text() == '{"command": "rollback"}\n'
    for name in ("final-status.json", "final-trust-report.json", teardown_cmd.TEARDOWN_RECORD):
        assert stat.S_IMODE((tmp_path / name).stat().st_mode) == 0o640
    assert not (tmp_path / teardown_cmd.TEARDOWN_FACTS).exists()


def test_a_word_other_than_teardown_changes_nothing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """G11-03b: the cancel line says what came instead of the word, then how to go ahead after all;
    exit 0. The record never keeps a typed text (``another answer``)."""
    for typed, got in (("yes\n", '"yes"'), ("\n", "an empty line"), ("", "an empty line")):
        host = Host()
        code, out, _ = teardown(tmp_path, host, typed=typed or " ", monkeypatch=monkeypatch)
        assert code == 0
        assert out.endswith("Type teardown to take the host part down (Enter cancels): "
                            f"cancelled: nothing changed (got {got}, not teardown)\n"
                            "\n"
                            "next: [host] to go ahead after all, run it again:\n"
                            "    dfr teardown\n"), out
        assert len(host.calls) == 1 and teardown_cmd.read_record(tmp_path) is None
        assert not (tmp_path / teardown_cmd.TEARDOWN_FACTS).exists()
        record_text = kept()
        assert '"yes"' not in record_text
        assert ("(got another answer, not teardown)" in record_text) == (typed == "yes\n"), record_text


def test_without_a_terminal_it_previews_and_says_how_to_go_on(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    host = Host()
    code, out, _ = teardown(tmp_path, host, monkeypatch=monkeypatch)
    assert code == 2 and len(host.calls) == 1
    # The preview's rows under line 1, its header gone (G11-01's code_changes), then --yes.
    assert out == ("dry run: nothing changed (no terminal to ask in)\n"
                   + "\n".join(PREVIEW.splitlines()[1:-2]) + "\n"
                   "\n"
                   "next: [host] take the host part down:\n"
                   "    dfr teardown --yes\n"), out
    assert "Type" not in out and rendered_problems(out, strict_width=True, tolerate=()) == []


class TerminalInput(io.StringIO):
    """A terminal's standard input, with standard output a pipe (``dfr teardown | tee``)."""

    def isatty(self) -> bool:
        return True


def test_a_pipe_on_a_terminal_s_output_says_why_and_names_the_command_that_asks(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """D35 keeps asking only when both ends are a terminal; under a pipe the preview says why, then
    names the command that asks before the confirmed one (the benchmark review of 2026-12-09, rank
    10). Exit 2, nothing changed."""
    monkeypatch.delenv("DFR_NO_PROMPT", raising=False)
    host = Host()
    code, out, _ = teardown(tmp_path, host, monkeypatch=monkeypatch, stdin=TerminalInput(""))
    assert code == 2 and len(host.calls) == 1 and teardown_cmd.read_record(tmp_path) is None
    assert out.startswith("dry run: nothing changed (stdout is a pipe, not a terminal)\n"
                          "  stop    replication, and keep it off at boot\n"), out
    # One next: on the screen, the command that asks; the confirmed one is the record's.
    assert out.endswith("next: [host] run it without the pipe to be asked:\n    dfr teardown\n"), out
    assert "--yes" not in out and "dfr teardown --yes" in kept()
    assert "Type" not in out and rendered_problems(out, strict_width=True, tolerate=()) == []


def test_under_a_pipe_or_without_a_terminal_the_clone_stays_and_its_fact_is_the_record_s(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Without the clone's choice (no terminal, or a pipe) the preview is G11-02b's: the clone under
    stays, and the "! clone" fact is the record's (G11-01's moved items); --delete-clone stays a
    flag, documented in dfr help teardown. Nothing on the screen carries --yes --delete-clone (S4)."""
    monkeypatch.delenv("DFR_NO_PROMPT", raising=False)
    code, out, _ = teardown(tmp_path / "piped", no_rollback(), monkeypatch=monkeypatch, stdin=TerminalInput(""))
    assert code == 2, out
    assert "  stays   the clone app-fallback\n  stays   the original app, the DSQL cluster\n" in out, out
    assert "! clone" not in out and "--delete-clone" not in out and out.endswith(
        "next: [host] run it without the pipe to be asked:\n    dfr teardown\n"), out
    assert "  ! clone  no rollback was made: the clone app-fallback is only the\n" in kept()
    assert rendered_problems(out, strict_width=True, tolerate=()) == []
    code, out, _ = teardown(tmp_path / "none", no_rollback(), monkeypatch=monkeypatch)
    assert code == 2 and "--delete-clone" not in out and "  stays   the clone app-fallback\n" in out, out


def test_without_a_rollback_it_asks_about_the_clone_first(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """G11-01, G11-02 (walkthrough step 21 as the lead changed it): the clone's choice comes first,
    with no preview before it; its answer shapes the preview, which ends at the one question. The
    full plan, with the "! clone" fact, is the record's, before the choice."""
    host = no_rollback()
    code, out, _ = teardown(tmp_path / "state", host, typed="delete\nteardown\n", monkeypatch=monkeypatch)
    assert code == 0, out
    tmp_path = tmp_path / "state"
    head = out.split("done: ")[0]
    assert head == """\
the clone app-fallback: keep it, or delete it with the fallback?
Type delete to delete it too (Enter keeps it): 
would take the fallback down (cannot be undone):
  stop    replication, and keep it off at boot
  drop    _dfr_meta on the clone
  drop    the DSQL canary
  delete  the clone app-fallback, in the AWS part
  stays   the original app, the DSQL cluster

Type teardown to take the host part down (Enter cancels): """
    assert out == head + DONE
    assert rendered_problems(asked(out), strict_width=True, tolerate=()) == []
    assert drop_words(host.words()[4]) == ["drop", CONFIG]                    # not frozen: no --drop-freeze
    record = teardown_cmd.read_record(tmp_path)
    assert record is not None and record.delete_clone and not record.rolled_back
    record_text = kept()
    assert record_text.startswith("teardown would take the fallback down\n"
                                  "  ! clone  no rollback was made: the clone app-fallback is only the\n"
                                  "           replicator's copy\n"), record_text
    flat = " ".join(record_text.split())
    assert ("the clone app-fallback goes too, in the AWS part, if it is tagged dfr:fallback-of=app (a final "
            "snapshot is kept)") in flat
    assert ("the AWS part deletes the clone app-fallback too, if it is tagged dfr:fallback-of=app (a final snapshot "
            "is kept)") in flat


def test_the_runbook_quotes_the_clone_s_choice_as_teardown_asks_it() -> None:
    """Runbook (m), step 1 quotes G11-01's two lines (walkthrough step 21) as teardown prints them."""
    runbook = " ".join((Path(__file__).resolve().parents[2] / "docs" / "runbook.md").read_text().split())
    line, = teardown_cmd._choice_lines("app-fallback")
    assert line == "the clone app-fallback: keep it, or delete it with the fallback?"
    assert teardown_cmd.CHOICE == "Type delete to delete it too (Enter keeps it)"
    assert f"it first asks `{line}` and `{teardown_cmd.CHOICE}:`, where Enter keeps it" in runbook
    assert "delete the clone too (Enter keeps it)" not in runbook       # the one-line question before


def test_enter_keeps_the_clone(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """G11-02b: Enter keeps the clone; the preview names it under stays, and says nothing of a
    delete."""
    code, out, _ = teardown(tmp_path, no_rollback(), typed="\nteardown\n", monkeypatch=monkeypatch)
    assert code == 0 and "  stays   the clone app-fallback\n  stays   the original app, the DSQL cluster\n" in out
    assert "delete  " not in out and "the clone app-fallback stays\n" in kept()
    record = teardown_cmd.read_record(tmp_path)
    assert record is not None and not record.delete_clone


def test_delete_then_another_word_changes_nothing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The choice changes nothing: the cancel at the confirm question says nothing changed, and
    its run again asks the choice again (``dfr teardown``, not ``--delete-clone``)."""
    host = no_rollback()
    code, out, _ = teardown(tmp_path, host, typed="delete\nno\n", monkeypatch=monkeypatch)
    assert code == 0 and len(host.calls) == 1
    assert out.endswith('cancelled: nothing changed (got "no", not teardown)\n\n'
                        "next: [host] to go ahead after all, run it again:\n    dfr teardown\n"), out


def test_a_ctrl_c_after_the_clone_s_choice_still_changed_nothing(tmp_path: Path,
                                                                 monkeypatch: pytest.MonkeyPatch) -> None:
    """The choice's word does not count as going on (``prompt.choice``): a Ctrl-C at the confirm
    question after it says ``cancelled (Ctrl-C): nothing changed``, and offers the teardown again."""
    from dsql_fallback_replicator.cli import prompt

    class Interrupted(io.StringIO):
        lines = iter(["delete\n"])

        def readline(self, *args: Any) -> str:
            try:
                return next(self.lines)
            except StopIteration:
                raise KeyboardInterrupt from None

    prompt.reset()
    with pytest.raises(KeyboardInterrupt):
        teardown(tmp_path, no_rollback(), typed="", stdin=Interrupted(), monkeypatch=monkeypatch)
    assert not prompt.went_on and [c.text for c in prompt.again] == ["dfr teardown"]
    prompt.reset()


def test_after_a_rollback_there_is_no_clone_question(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    code, out, _ = teardown(tmp_path, Host(), typed="delete\n", monkeypatch=monkeypatch)
    assert code == 0 and "Type delete" not in out and "keep it, or delete it" not in out
    assert teardown_cmd.read_record(tmp_path) is None


def test_yes_asks_nothing_and_delete_clone_answers_the_first_question(tmp_path: Path,
                                                                      monkeypatch: pytest.MonkeyPatch) -> None:
    code, out, _ = teardown(tmp_path / "a", no_rollback(), yes=True, monkeypatch=monkeypatch)
    assert code == 0 and "Type" not in out and "would take" not in out
    record = teardown_cmd.read_record(tmp_path / "a")
    assert record is not None and not record.delete_clone
    code, out, _ = teardown(tmp_path / "b", no_rollback(), yes=True, delete_clone=True, monkeypatch=monkeypatch)
    record = teardown_cmd.read_record(tmp_path / "b")
    assert code == 0 and record is not None and record.delete_clone
    host = no_rollback()
    code, out, _ = teardown(tmp_path / "c", host, typed="teardown\n", delete_clone=True, monkeypatch=monkeypatch)
    assert code == 0 and "Type delete" not in out and "  delete  the clone app-fallback, in the AWS part\n" in out
    assert "the clone app-fallback (a final snapshot is kept)" in " ".join(kept().split())


def test_the_preview_without_a_terminal_keeps_the_clone_and_its_fact_in_the_record(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """G11-01's code_changes: without a terminal, the G11-02b rows (the clone under stays), then one
    next: with dfr teardown --yes, exit 2; the "! clone" fact and the full plan are the record's."""
    code, out, _ = teardown(tmp_path, no_rollback(), monkeypatch=monkeypatch)
    assert code == 2
    assert out == ("dry run: nothing changed (no terminal to ask in)\n"
                   "  stop    replication, and keep it off at boot\n"
                   "  drop    _dfr_meta on the clone\n"
                   "  drop    the DSQL canary\n"
                   "  stays   the clone app-fallback\n"
                   "  stays   the original app, the DSQL cluster\n"
                   "\n"
                   "next: [host] take the host part down:\n"
                   "    dfr teardown --yes\n"), out
    record_text = kept()
    assert "  ! clone  no rollback was made: the clone app-fallback is only the\n" in record_text
    assert ("  stays:             the clone app-fallback, the original app, the DSQL\n"
            "                     cluster, this host\n") in record_text
    # A dry run gives its question's offer alone (report.py: say_confirmed=not dry); --yes on the line.
    assert rendered_problems(out, strict_width=True, tolerate=()) == []


def test_delete_clone_is_refused_after_a_rollback(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    host = Host()
    with pytest.raises(ReplicatorError) as caught:
        teardown(tmp_path, host, yes=True, delete_clone=True, monkeypatch=monkeypatch)
    err = caught.value
    assert err.exit_code == 2 and err.what == "--delete-clone refused: the clone stays"
    assert err.why == "the clone app-fallback is the application's database since the rollback at 2026-12-03 10:04 UTC"
    assert [c.text for c in err.commands] == ["dfr teardown"]          # for a person: it asks (S4)
    assert problems(err.commands, tolerate=()) == [] and len(host.calls) == 1


def test_without_the_state_store_the_clone_stays(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    host = Host(facts=HostFacts(meta=False))
    with pytest.raises(ReplicatorError, match="--delete-clone refused"):
        teardown(tmp_path, host, yes=True, delete_clone=True, monkeypatch=monkeypatch)
    code, out, _ = teardown(tmp_path, Host(facts=HostFacts(meta=False)), monkeypatch=monkeypatch)
    assert code == 2 and "  stays   the clone app-fallback\n" in out and "Type delete" not in out
    assert "whether a rollback was made is not known" in " ".join(kept().split())


def test_a_refused_drop_stops_with_no_record_and_the_next_run_keeps_the_facts(tmp_path: Path,
                                                                             monkeypatch: pytest.MonkeyPatch) -> None:
    """The drop refuses while saved trigger definitions were never restored: said in the
    teardown's words, with one next: whose command asks first (no --yes, S4); the drop's own
    refusal carried --yes and a next: of its own (the 2026-12-07 output review, finding F9). The
    drop asks for its word, so it is its block's last line and the teardown again is then:'s:
    pasted as one block, the teardown's line was the drop's answer, refused."""
    host = Host(drop_code=1)
    tmp_path = tmp_path / "state"
    code, out, err = teardown(tmp_path, host, yes=True, monkeypatch=monkeypatch)
    assert code == 1 and err == ""
    # The section 6 form (G11-02b's code_changes): where it stopped and why, done / to do, one next:.
    assert out == ("stopped at the drop: 2 saved trigger definitions were never restored\n"
                   "  done   the final reports are saved, replication is off\n"
                   "  to do  drop _dfr_meta and the DSQL canary\n"
                   "\n"
                   "next: [host] if no one needs them on the clone, drop them for good:\n"
                   "    dfr admin state drop --drop-freeze --force\n"), out
    assert out.count("next:") == 1 and "--yes" not in out
    # The steps, the names and the host part again after the drop: the record's.
    record_text = kept()
    assert ("  ✓ replication stopped, and kept off at boot\n"
            "  ✗ _dfr_meta not dropped: 2 saved trigger definitions were never restored\n"
            "    (app.t1, app.t2)\n") in record_text
    assert "then: take the host part down again:\n    dfr teardown\n" in record_text, record_text
    # After a rollback the clone stays the application's: never --force (re-test P-27).
    assert drop_words(host.words()[-1]) == ["drop", CONFIG, "--drop-freeze"]
    assert rendered_problems(out, strict_width=True, tolerate=()) == []
    assert teardown_cmd.read_record(tmp_path) is None
    saved = json.loads((tmp_path / teardown_cmd.TEARDOWN_FACTS).read_text())
    assert saved["frozen_at"] == "2026-12-03T10:04:00Z" and saved["final_reports"] == {
        "final-status.json": 2, "final-trust-report.json": 1}
    # The operator dropped it by hand (with --force): _dfr_meta is gone, the freeze record with it.
    again = Host(facts=HostFacts(meta=False), active=False, ordered=False)
    code, out, _ = teardown(tmp_path, again, yes=True, monkeypatch=monkeypatch)
    assert code == 0, out
    assert [w for w in again.words() if "status" in w or "rollback" in w] == []      # the first reports stay
    assert drop_words(again.words()[-1]) == ["drop", CONFIG, "--drop-freeze"]
    record = teardown_cmd.read_record(tmp_path)
    assert record is not None and record.rolled_back and record.cdc_stream_id == STREAM
    assert record.final_reports == {"final-status.json": 2, "final-trust-report.json": 1}
    assert not (tmp_path / teardown_cmd.TEARDOWN_FACTS).exists()


def test_a_host_part_run_again_counts_the_reports_it_saved_before(tmp_path: Path,
                                                                    monkeypatch: pytest.MonkeyPatch) -> None:
    """Decision A of 2026-12-20: n is fixed when the work starts, and a resumed run counts the whole
    job: the reports an earlier run saved are done from the start (``(2 of 4 done)`` at run's
    disable), as the first run counted them one by one."""
    shown: list[tuple[str, Any]] = []

    class Counted(teardown_cmd.LiveLine):
        def __enter__(self) -> Any:
            shown.append((self.what, self.steps.count() if self.steps is not None else None))
            return super().__enter__()

        def say(self, what: Any, **kwargs: Any) -> None:
            shown.append((what, self.steps.count() if self.steps is not None else None))
            super().say(what, **kwargs)

    monkeypatch.setattr(teardown_cmd, "LiveLine", Counted)
    state = tmp_path / "state"
    code, _, _ = teardown(state, Host(drop_code=1), yes=True, monkeypatch=monkeypatch)
    assert code == 1
    assert shown[1:] == [("saving the final status", (0, 4)), (teardown_cmd.TRUST_REPORT_LIVE, (1, 4)),
                         ("stopping replication", (2, 4)), (teardown_cmd.DROPPING_LIVE, (3, 4))]
    shown.clear()
    code, _, _ = teardown(state, Host(facts=HostFacts(meta=False), active=False, ordered=False), yes=True,
                          monkeypatch=monkeypatch)
    assert code == 0
    assert [entry for entry in shown if entry[1] is not None] == [("stopping replication", (2, 4)),
                                                                  (teardown_cmd.DROPPING_LIVE, (3, 4))]


def pending(n: int = 2) -> Host:
    """No rollback, and n saved trigger definitions never restored, which the facts child counts in
    clone mode too (re-test P-27); the drop refuses them unless --force 2."""
    return Host(facts=HostFacts(meta=True, cdc_stream_id=STREAM, triggers=n), drop_code=1 if n else 0, pending=n)


def test_a_delete_drops_the_unrestored_trigger_definitions_with_meta(tmp_path: Path,
                                                                     monkeypatch: pytest.MonkeyPatch) -> None:
    """Re-test P-27: delete chosen, the clone goes, so its saved trigger definitions go with
    _dfr_meta (--force 2 to the drop child, the number it said) and the host part goes on; with
    --delete-clone the preview's drop row said so before the typed word or --yes (G11-02)."""
    host = pending()
    code, out, err = teardown(tmp_path / "state", host, yes=True, delete_clone=True, monkeypatch=monkeypatch)
    assert code == 0 and err == "", out + err
    assert drop_words(host.words()[-1]) == ["drop", CONFIG, "--force", "2"]
    assert out == DONE and "only in" not in out
    # The record's step in the preview's words (G11-02, G11-03): saved, as dfr admin state drop's
    # "unrestored" is not.
    assert "  ✓ _dfr_meta dropped (with 2 saved trigger definitions)\n" in kept()
    assert "unrestored" not in kept()
    record = teardown_cmd.read_record(tmp_path / "state")
    assert record is not None and record.delete_clone and not record.rolled_back
    for typed in ("teardown\n", None):         # the flag at a terminal, and without one
        code, out, _ = teardown(tmp_path / str(typed is None), pending(), typed=typed, delete_clone=True,
                                monkeypatch=monkeypatch)
        assert ("  drop    _dfr_meta on the clone, with 2 saved trigger definitions\n"
                "  drop    the DSQL canary\n"
                "  delete  the clone app-fallback, in the AWS part\n"
                "  stays   the original app, the DSQL cluster\n") in out, out
        assert rendered_problems(asked(out), strict_width=True, tolerate=()) == []
        assert ("on this host now: save the final status and trust report, stop replication, and keep it off at "
                "boot, drop _dfr_meta (with 2 saved trigger definitions) and the DSQL canary in AWS, after:") in " ".join(kept().split())
    # Without a saved definition the row is as before.
    code, out, _ = teardown(tmp_path / "none", pending(0), delete_clone=True, monkeypatch=monkeypatch)
    assert "  drop    _dfr_meta on the clone\n" in out and "trigger" not in out


@pytest.mark.parametrize("n, goes, stays", [(2, "with 2 saved trigger definitions", "without those 2 triggers"),
                                            (1, "with 1 saved trigger definition", "without that trigger")])
def test_the_preview_says_the_saved_trigger_definitions_go_whether_the_clone_goes_or_stays(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch, n: int, goes: str, stays: str) -> None:
    """G11-02, G11-02b (re-test P-27, canonical 9): before the typed word the drop row says the saved
    definitions go with _dfr_meta, and a kept clone's stays row says it lacks them; the drop is
    --force N either way, and their names and statements are the record's, before the drop.
    Never that the original has them."""
    for typed in ("delete\nteardown\n", "\nteardown\n"):
        host = pending(n)
        code, out, _ = teardown(tmp_path / str(len(typed)), host, typed=typed, monkeypatch=monkeypatch)
        assert code == 0, out
        assert f"  drop    _dfr_meta on the clone, {goes}\n" in out, out
        kept_clone = f"  stays   the clone app-fallback, {stays}\n"
        assert (kept_clone in out) == typed.startswith("\n"), out
        assert "original app," in out and "original" not in out.split("would take")[1].split("stays")[0]
        assert drop_words(host.words()[-1]) == ["drop", CONFIG, "--force", str(n)]
        assert rendered_problems(asked(out), strict_width=True, tolerate=()) == []
        record_text = kept()
        lacks = "" if typed.startswith("delete") else f" (the kept clone lacks {'it' if n == 1 else 'them'})"
        definitions = "saved trigger definition that goes" if n == 1 else "saved trigger definitions that go"
        assert f"{definitions} with _dfr_meta{lacks}:\n" in record_text, record_text
    code, out, _ = teardown(tmp_path / "none", pending(n), monkeypatch=monkeypatch)
    assert code == 2 and f"  drop    _dfr_meta on the clone, {goes}\n" in out and f"app-fallback, {stays}\n" in out
    assert rendered_problems(out, strict_width=True, tolerate=()) == []


def test_the_record_keeps_the_saved_trigger_definitions_before_the_drop(tmp_path: Path,
                                                                        monkeypatch: pytest.MonkeyPatch) -> None:
    """Canonical 9: the definitions that go with _dfr_meta are not lost: their names and their
    statements, as the facts child read them from _dfr_meta, go into the record before the drop."""
    statement = "CREATE TRIGGER trg_update_inventory AFTER INSERT ON order_items\nFOR EACH ROW SET @x = 1"
    facts = HostFacts(meta=True, cdc_stream_id=STREAM, triggers=1,
                      definitions=(("ecommerce.trg_update_inventory", statement),))
    assert teardown_cmd.facts_from_json(json.loads(json.dumps(teardown_cmd.facts_json(facts)))) == facts
    host = Host(facts=facts, drop_code=1, pending=1)
    code, out, _ = teardown(tmp_path, host, typed="\nteardown\n", monkeypatch=monkeypatch)
    assert code == 0, out
    record_text = kept()
    assert ("saved trigger definition that goes with _dfr_meta (the kept clone lacks it):\n"
            "  ecommerce.trg_update_inventory\n"
            "    CREATE TRIGGER trg_update_inventory AFTER INSERT ON order_items\n"
            "    FOR EACH ROW SET @x = 1\n") in record_text, record_text
    assert record_text.index("ecommerce.trg_update_inventory") < record_text.index("_dfr_meta dropped")
    assert "CREATE TRIGGER" not in out


def test_the_facts_keep_the_saved_definitions_only_in_clone_mode(monkeypatch: pytest.MonkeyPatch) -> None:
    """``_existing_facts`` reads the pending definitions with their statements (``triggers.saved``);
    an item with no statement (an older reader) gives none."""
    from dsql_fallback_replicator.meta import init_record
    from dsql_fallback_replicator.target import triggers

    saved = [SimpleNamespace(name="app.t1", statement="CREATE TRIGGER t1 ..."), "app.t2"]
    monkeypatch.setattr(triggers, "saved", lambda db, pending_only=False: iter(saved))
    monkeypatch.setattr(init_record, "effective_existing", lambda cfg, db: None)
    found = teardown_cmd._existing_facts(clone_config(), FakeDb(mysql=True))
    assert found == {"triggers": 2, "definitions": (("app.t1", "CREATE TRIGGER t1 ..."),)}
    monkeypatch.setattr(init_record, "effective_existing", lambda cfg, db: "app-db")
    monkeypatch.setattr(admin_meta, "other_setup", lambda cfg, db: None)
    assert "definitions" not in teardown_cmd._existing_facts(clone_config(), FakeDb(mysql=True))
    with pytest.raises(ValueError):
        teardown_cmd.facts_from_json({**teardown_cmd.facts_json(HostFacts(meta=True)), "definitions": [["x"]]})


def test_a_rollback_s_clone_still_stops_at_the_unrestored_trigger_definitions(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """After a rollback the clone is the application's, where a DBA may still create them: no
    --force, the drop stops (the test above). Without one, only a number other than the one said
    stops it: the child drops only the number said, so nothing goes unsaid (the review's R1), in
    the section 6 form, its next: the host part again, which counts them anew and says so."""
    # A delete whose facts counted none (the count failed) said nothing of them: no --force, it stops.
    host = Host(facts=HostFacts(meta=True, cdc_stream_id=STREAM), drop_code=1)
    code, out, _ = teardown(tmp_path / "uncounted", host, yes=True, delete_clone=True, monkeypatch=monkeypatch)
    assert code == 1 and drop_words(host.words()[-1]) == ["drop", CONFIG], out
    assert out == ("stopped at the drop: 2 saved trigger definitions were not counted before\n"
                   "  done   the final reports are saved, replication is off\n"
                   "  to do  drop _dfr_meta and the DSQL canary\n"
                   "\n"
                   "next: [host] to drop them with _dfr_meta, take the host part down again:\n"
                   "    dfr teardown --delete-clone\n"), out
    assert "only in" not in out and "nowhere else" not in out
    # One said, two pending at the drop (one saved since it counted).
    host = Host(facts=HostFacts(meta=True, cdc_stream_id=STREAM, triggers=1), drop_code=1)
    code, out, _ = teardown(tmp_path / "more", host, typed="delete\nteardown\n", monkeypatch=monkeypatch)
    assert code == 1 and drop_words(host.words()[-1]) == ["drop", CONFIG, "--force", "1"], out
    assert out.split("(Enter cancels): ")[1].startswith(
        "stopped at the drop: 2 saved trigger definitions, not 1 as counted\n"), out
    assert ("  ✗ _dfr_meta not dropped: 2 saved trigger definitions were never restored\n"
            "    (app.t1, app.t2)\n") in kept()
    assert "_dfr_meta dropped" not in out and teardown_cmd.read_record(tmp_path / "more") is None
    assert out.endswith("    dfr teardown --delete-clone\n") and "--force" not in out.split("(Enter cancels): ")[1]


def test_a_second_run_prints_the_aws_part_again(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    teardown(tmp_path, Host(), yes=True, monkeypatch=monkeypatch)
    kept()
    host = Host(active=False)                           # the first one disabled run
    code, out, _ = teardown(tmp_path, host, typed="teardown\n", monkeypatch=monkeypatch)
    assert code == 0 and host.calls == []
    assert out == ("nothing to do: the host part is already taken down\n"
                   "\n"
                   "next: [admin shell] delete the AWS resources:\n"
                   "    cd ~/dfr-setup && ./dfr-run teardown\n")
    assert rendered_problems(out, strict_width=True, tolerate=()) == []
    # When and by whom, and what it did: the record's.
    assert kept() == ("host part done at 09:12 UTC by ssm-user: replication is off, _dfr_meta and\n"
                      "the DSQL canary are dropped\n")


LEFT = {"canary": "left", "names": "table dfr._dfr_canary and schema dfr", "role": "dfr_replicator",
        "statements": ("DROP TABLE dfr._dfr_canary", "DROP SCHEMA dfr")}


@pytest.mark.parametrize("canary, step, verdict, row", [
    (LEFT,
     "  ! the DSQL canary is left to the DSQL admin role (source.database_role\n"
     "    is dfr_replicator)\n"
     "    → as admin in DSQL, run each statement on its own:\n"
     "    DROP TABLE dfr._dfr_canary;\n"
     "    DROP SCHEMA dfr;\n",
     "host part done: replication is off and _dfr_meta is dropped; the DSQL canary\n"
     "is left to the DSQL admin role (above); the final reports are in state\n",
     "  ! the DSQL canary is left to the DSQL admin role\n"),
    ({"canary": "kept", "shared_age": 2.0},
     "  ! the DSQL canary is kept: another replicator on this DSQL cluster writes\n"
     "    dfr._dfr_canary (it changed 2s ago, while this replicator is stopped)\n",
     "host part done: replication is off and _dfr_meta is dropped; the DSQL canary\n"
     "is kept for another replicator (above); the final reports are in state\n",
     "  ! the DSQL canary is kept for another replicator\n"),
    ({"canary": "gone"},
     "  ✓ the DSQL canary went with the deleted DSQL cluster\n"
     "    abcdefghijklmnopqrstuvwxyz\n",
     "host part done: replication is off and _dfr_meta is dropped; the DSQL canary\n"
     "went with the deleted DSQL cluster; the final reports are in state\n",
     ""),
])
def test_the_end_says_what_the_drop_did_with_the_canary(tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
                                                        canary: dict[str, Any], step: str, verdict: str,
                                                        row: str) -> None:
    """The verdict said "_dfr_meta and the canary are dropped" whatever the drop did: left to the
    DSQL admin role (the default source.database_role), kept for another replicator. The drop
    child reports what it did; the record's steps and sentence say it, the end a ``!`` row for
    what someone still has to see to (G11-03), and a second run says it again from the record (the
    2026-12-07 output review, finding F1). A deleted DSQL cluster took its canary with it: the
    host part finishes (F2)."""
    state = tmp_path / "state"
    code, out, _ = teardown(state, Host(canary=canary), yes=True, monkeypatch=monkeypatch)
    assert code == 0, out
    assert out == DONE.replace("taken down\n", "taken down\n" + row, 1), out
    assert ("  ✓ _dfr_meta dropped (with the freeze record)\n" + step + verdict) in kept()
    assert rendered_problems(out, strict_width=True, tolerate=()) == []
    record = teardown_cmd.read_record(state)
    assert record is not None and record.canary == canary["canary"]
    code, again, _ = teardown(state, Host(active=False), typed="teardown\n", monkeypatch=monkeypatch)
    said = {"left": "the DSQL canary is left to the DSQL admin role", "kept": "the DSQL canary is kept for another "
            "replicator", "gone": "the DSQL canary went with the deleted DSQL cluster"}[canary["canary"]]
    assert code == 0 and again.startswith("nothing to do: the host part is already taken down\n" + row)
    record_text = kept()
    assert f"replication is off and _dfr_meta is dropped; {said}" in " ".join(record_text.split())
    assert "(above)" not in record_text


def test_the_canary_s_statements_are_the_record_s_and_details_points_at_them(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """G11-03's safety_kept: a canary left to the DSQL admin role keeps a ``!`` row, its statements
    in the record, and only then the dim last line ``details: dfr logs --activity -n 1 --output``,
    when the record will hold them (``activity.holds_detail``): on the screen only, never in the
    record it points to."""
    monkeypatch.setattr(activity, "holds_detail", lambda settings=None: True)
    code, out, _ = teardown(tmp_path / "state", Host(canary=LEFT), yes=True, monkeypatch=monkeypatch)
    assert code == 0
    assert out == ("done: the host part is taken down\n"
                   "  ! the DSQL canary is left to the DSQL admin role\n"
                   "\n"
                   "next: [admin shell] delete the AWS resources:\n"
                   "    cd ~/dfr-setup && ./dfr-run teardown\n"
                   "\n"
                   "details: dfr logs --activity -n 1 --output\n"), out
    record_text = kept()
    assert "    DROP TABLE dfr._dfr_canary;\n    DROP SCHEMA dfr;\n" in record_text
    assert record_text.endswith("done: the host part is taken down\n"
                                "  ! the DSQL canary is left to the DSQL admin role\n"
                                "\n"
                                "next: [admin shell] delete the AWS resources:\n"
                                "    cd ~/dfr-setup && ./dfr-run teardown\n"), record_text
    # A canary dropped: no details: line, nothing to look at.
    code, out, _ = teardown(tmp_path / "dropped", Host(), yes=True, monkeypatch=monkeypatch)
    assert out == DONE


GREEN = "\x1b[32mdone:\x1b[0m"


@pytest.mark.parametrize("canary", [{"canary": "dropped"}, {"canary": "gone"}, LEFT,
                                    {"canary": "kept", "shared_age": 2.0}])
def test_done_is_green_and_the_plain_text_the_same(tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
                                                    canary: dict[str, Any]) -> None:
    """G11-03's code_changes: done is green (no look hue: a ``!`` row says what to see to); the
    commands bold, next: and its tag painted. The plain text is the same."""
    state = tmp_path / "state"
    code, out, _ = teardown(state, Host(canary=canary), yes=True, monkeypatch=monkeypatch, color=True)
    assert code == 0 and out.startswith(f"{GREEN} the host part is taken down"), out
    _, uncolored, _ = teardown(tmp_path / "plain", Host(canary=canary), yes=True, monkeypatch=monkeypatch)
    assert plain(out) == uncolored


def test_a_dsql_that_does_not_answer_finishes_the_host_part_and_says_to_drop_the_canary_first(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """It stopped at the drop each time DSQL did not answer, with no record, so the AWS part could
    never run (finding F2): now the host part finishes, line 1 says the canary is not dropped yet,
    and its one next: is the host part again, which drops the canary (and keeps that in the record)
    before the AWS part deletes this host's policies (dfr admin state drop, as dfr, cannot write
    the record: R2-1). The AWS part is the next screen's (G11-03's safety_kept)."""
    state = tmp_path / "state"
    error = "cannot connect to Aurora DSQL abc.dsql.ap-northeast-2.on.aws as admin"
    code, out, _ = teardown(state, Host(canary={"canary": "unchecked", "error": error}), yes=True,
                            monkeypatch=monkeypatch)
    assert code == 0, out
    assert out == ("not yet: the DSQL canary is not dropped (DSQL did not answer)\n"
                   "\n"
                   "next: [host] once DSQL answers, drop it before the AWS part:\n"
                   "    dfr teardown\n"), out
    assert "dfr-run" not in out and rendered_problems(out, strict_width=True, tolerate=()) == []
    assert ("  ! the DSQL canary was not checked: DSQL did not answer (cannot connect to\n"
            "    Aurora DSQL abc.dsql.ap-northeast-2.on.aws as admin)\n"
            "host part done: replication is off and _dfr_meta is dropped; the DSQL canary\n"
            "was not checked (above); the final reports are in state\n") in kept()
    record = teardown_cmd.read_record(state)
    assert record is not None and record.canary == "unchecked"
    # DSQL still does not answer: the second run checks the canary again, and still says to drop it.
    still = Host(active=False, canary={"canary": "unchecked", "error": error})
    code, again, _ = teardown(state, still, typed="teardown\n", monkeypatch=monkeypatch)
    assert code == 0 and again == out, again
    assert kept().startswith("  ! the DSQL canary was not checked: DSQL did not answer (cannot connect to\n")
    assert teardown_cmd.read_record(state).canary == "unchecked"
    # A statement that failed: its own words, and the host part again.
    code, out, _ = teardown(tmp_path / "failed", Host(canary={"canary": "failed", "error": "permission denied"}),
                            yes=True, monkeypatch=monkeypatch)
    assert out == ("not yet: the DSQL canary is not dropped (a statement failed)\n"
                   "\n"
                   "next: [host] once the cause is fixed, drop it before the AWS part:\n"
                   "    dfr teardown\n"), out


def test_a_second_teardown_checks_a_canary_not_checked_again_and_keeps_what_it_finds(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A second dfr teardown said "not checked" from the record for good, and its next: was the
    drop, after DSQL answered and the canary was dropped (the review of the K6 patch, S6): it
    looks again first, through the drop child with --canary (never _dfr_meta, never the freeze
    record), and the record keeps what it found, so a third run says it without looking."""
    state = tmp_path / "state"
    error = "cannot connect to Aurora DSQL abc.dsql.ap-northeast-2.on.aws as admin"
    teardown(state, Host(canary={"canary": "unchecked", "error": error}), yes=True, monkeypatch=monkeypatch)
    kept()
    host = Host(active=False)
    code, again, _ = teardown(state, host, typed="teardown\n", monkeypatch=monkeypatch)
    assert code == 0, again
    assert again == DONE, again
    assert kept() == ("  ✓ the DSQL canary dropped (table dfr._dfr_canary and schema dfr)\n"
                      "host part done at 09:12 UTC by ssm-user: replication is off, _dfr_meta and\n"
                      "the DSQL canary are dropped\n")
    [drop] = [words for words in host.words() if teardown_cmd.MODULE in words]
    assert drop[-3:] == ["drop", CONFIG, "--canary"] and "--drop-freeze" not in drop
    assert teardown_cmd.read_record(state).canary == "dropped"
    third = Host(active=False)
    code, said, _ = teardown(state, third, typed="teardown\n", monkeypatch=monkeypatch)
    assert code == 0 and third.words() == [] and said.startswith("nothing to do: the host part is already taken")
    assert "the DSQL canary are dropped" in " ".join(kept().split())


def test_a_canary_that_cannot_be_checked_again_says_why_and_keeps_the_record(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The drop child's error whole, its why under its line (S4), in the record; line 1 says it
    could not be checked again, and the record as it was."""
    state = tmp_path / "state"
    error = "cannot connect to Aurora DSQL abc.dsql.ap-northeast-2.on.aws as admin"
    teardown(state, Host(canary={"canary": "unchecked", "error": error}), yes=True, monkeypatch=monkeypatch)
    kept()
    host = Host(active=False, drop_document={"error": {"what": "cannot read the config", "why": "no such file"}})
    code, again, _ = teardown(state, host, typed="teardown\n", monkeypatch=monkeypatch)
    assert code == 0
    assert again == ("not yet: the DSQL canary is not dropped (it could not be checked again)\n"
                     "\n"
                     "next: [host] once DSQL answers, drop it before the AWS part:\n"
                     "    dfr teardown\n"), again
    assert kept().startswith("  ! the DSQL canary was not checked again: cannot read the config\n"
                             "    no such file\n"
                             "host part done at 09:12 UTC by ssm-user: replication is off and _dfr_meta is\n"
                             "dropped; the DSQL canary was not checked (above)\n")
    assert teardown_cmd.read_record(state).canary == "unchecked"


# admin_meta's note for a drop marker that could not be written.
MARKER_NOTE = ("the start of replication does not know the state was dropped; do not start replication on "
               "this target before a first init")


def test_a_drop_that_stops_says_where_and_what_is_done(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """F2: "nothing after this step was done" hid what was: the host part names its step, and
    what is done so far."""
    host = Host(drop_document={"error": {"what": "cannot connect to the target"}})
    code, out, _ = teardown(tmp_path / "state", host, yes=True, monkeypatch=monkeypatch)
    assert code == 1
    # The section 6 form (G11-03's code_changes): the step and its cause, done / to do, one next:.
    assert out == ("stopped at the drop: cannot connect to the target\n"
                   "  done   the final reports are saved, replication is off\n"
                   "  to do  drop _dfr_meta and the DSQL canary\n"
                   "\n"
                   "next: [host] once that is fixed, take the host part down again:\n"
                   "    dfr teardown\n"), out
    assert ("  ✗ the drop stopped: cannot connect to the target\n"
            "host part stopped at the drop: the final reports are saved, replication is\n"
            "off; no teardown record was written\n") in kept()
    # The child's why and note under the step, in the record: only its what was read, and a marker
    # that could not be written lost what not to do (the review of the K6 patch, S4); what not to
    # do stays on the screen, a ! row.
    host = Host(drop_document={"error": {"what": "cannot write the drop marker", "why": "Permission denied",
                                         "note": MARKER_NOTE}})
    code, out, _ = teardown(tmp_path / "again", host, yes=True, monkeypatch=monkeypatch)
    assert code == 1
    assert ("  ✗ the drop stopped: cannot write the drop marker\n"
            "    Permission denied\n"
            "    → the start of replication does not know the state was dropped; do not\n"
            "      start replication on this target before a first init\n"
            "host part stopped at the drop:") in kept()
    assert ("  ! the start of replication does not know the state was dropped; do not\n"
            "    start replication on this target before a first init\n") in out, out
    assert rendered_problems(out, strict_width=True, tolerate=()) == []


def test_a_stop_says_details_only_when_the_record_holds_them(tmp_path: Path,
                                                             monkeypatch: pytest.MonkeyPatch) -> None:
    """A stop ends with the dim ``details:`` line, on the screen only, when the record will hold the
    full rendering (``activity.holds_detail``; G11-03's safety_kept)."""
    monkeypatch.setattr(activity, "holds_detail", lambda settings=None: True)
    host = Host(drop_document={"error": {"what": "cannot connect to the target"}})
    code, out, _ = teardown(tmp_path / "state", host, yes=True, monkeypatch=monkeypatch)
    assert code == 1 and out.endswith("    dfr teardown\n\ndetails: dfr logs --activity -n 1 --output\n"), out
    assert "details:" not in kept()


def test_a_bug_in_the_drop_child_names_its_crash_file_under_the_step(tmp_path: Path,
                                                                    monkeypatch: pytest.MonkeyPatch) -> None:
    """Rank 3 of the 2026-12-09 CLI benchmark (STYLE rule 32): the child's traceback was lost. Its
    crash file, written as dfr, under the step that stopped, with the bug's note."""
    trace = "/var/log/dsql-fallback-replicator/crash/20261211-0912-teardown-drop.txt"
    host = Host(drop_document={"error": {"what": "KeyError: 'shard_id'", "detail": f"trace: {trace}",
                                         "note": teardown_cmd.crash.CHILD_NOTE, "kind": "internal"}})
    code, out, _ = teardown(tmp_path / "state", host, yes=True, monkeypatch=monkeypatch)
    assert code == 1
    assert ("  ✗ the drop stopped: KeyError: 'shard_id'\n"
            "    trace:\n"
            f"      {trace}\n"
            "    → a bug in dfr: attach the trace file and what this prints to a\n"
            "      GitHub issue:\n"
            "    dfr --version --verbose\n"
            "host part stopped at the drop:") in kept()
    # It never asks to take the host part down again (STYLE rule 32, D15): that ran into the bug.
    # See where it stands first, as a facts child's bug says (format_error's form: the trace row,
    # next:, and the bug's then:).
    assert out == ("stopped at the drop: KeyError: 'shard_id'\n"
                   "  done   the final reports are saved, replication is off\n"
                   "  to do  drop _dfr_meta and the DSQL canary\n"
                   "  trace:\n"
                   f"    {trace}\n"
                   "\n"
                   "next: [host] do not run it again to get the trace; see where it\n"
                   "stands first:\n"
                   "    dfr\n"
                   "then: [host] attach the trace file and what this prints to a GitHub issue:\n"
                   "    dfr --version --verbose\n"), out
    assert "take the host part down again" not in out and "dfr teardown" not in out
    assert rendered_problems(out, strict_width=True, tolerate=()) == []
    # Not written (no permission): the child's report follows on standard error, masked again
    # (a traceback the child wrote itself is not).
    host = Host(drop_document={"error": {"what": "KeyError: 'shard_id'", "kind": "internal",
                                         "detail": "trace: not written (/var/log/x/crash: Permission denied)",
                                         "note": teardown_cmd.crash.CHILD_NOTE}},
                drop_stderr="dfr crash report\nTraceback (most recent call last):\nKeyError: password=hunter2pw\n")
    code, out, err = teardown(tmp_path / "again", host, yes=True, monkeypatch=monkeypatch)
    assert code == 1 and "  trace: not written (/var/log/x/crash: Permission denied)\n" in out, out
    assert "dfr crash report\n" in err and "KeyError: password=***" in err and "hunter2pw" not in err


def test_a_bug_in_the_facts_child_names_its_crash_file_and_asks_for_no_rerun(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    trace = "/var/log/dsql-fallback-replicator/crash/20261211-0912-teardown-facts.txt"
    host = Host(facts={"error": {"what": "KeyError: 'shard_id'", "detail": f"trace: {trace}", "kind": "internal",
                                 "note": teardown_cmd.crash.CHILD_NOTE}}, facts_code=1)
    with pytest.raises(ReplicatorError) as caught:
        teardown(tmp_path, host, yes=True, monkeypatch=monkeypatch)
    err = caught.value
    assert err.what == "teardown could not read the state store: KeyError: 'shard_id'" and err.kind == "internal"
    # Exit 3, as every facts child's error was before batch B (its release notes: exit codes unchanged).
    assert err.exit_code == ExitCode.SENTINEL
    assert (err.trace, err.trace_text) == (trace, None)
    assert [c.text for c in err.commands] == ["dfr"] and err.action == teardown_cmd.crash.NOT_AGAIN
    assert [c.text for c in err.then_commands] == ["dfr --version --verbose"] and len(host.calls) == 1


def test_the_children_write_a_bug_s_crash_file_masked(monkeypatch: pytest.MonkeyPatch,
                                                      crash_directory: Path) -> None:
    """The first line went out unmasked (``text[0][:300]``); a bug's crash file is written by the
    child (as dfr), named in ``detail``; an error the tool explains (a lost connection) writes none."""
    import psycopg

    from dsql_fallback_replicator import config, services as services_module

    monkeypatch.setattr(activity, "current", activity.Settings(path=None))
    monkeypatch.setattr(activity, "configure", lambda path, verbose: None)
    monkeypatch.setattr(teardown_cmd.envfile, "load", lambda environ: None)
    monkeypatch.setattr(config, "load_config", lambda path, environ: clone_config())
    monkeypatch.setattr(services_module, "default_services", lambda cfg: "services")
    monkeypatch.setattr(teardown_cmd.systemd, "read_unit", lambda unit: None)
    monkeypatch.setattr(teardown_cmd, "read_facts", lambda *a, **k: (_ for _ in ()).throw(
        KeyError("shard_id password=hunter2pw")))
    out = io.StringIO()
    assert teardown_cmd._facts_main(["facts", CONFIG], out=out) == 1
    error = json.loads(out.getvalue())["error"]
    [path] = list(crash_directory.iterdir())
    assert error == {"what": "KeyError: 'shard_id password=***", "detail": f"trace: {path}",
                     "note": teardown_cmd.crash.CHILD_NOTE, "kind": "internal"}
    assert path.name.endswith("-teardown-facts.txt") and "hunter2pw" not in path.read_text()
    assert f"command: python -m {teardown_cmd.MODULE} facts {CONFIG}" in path.read_text()
    monkeypatch.setattr(admin_meta, "run_drop", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("boom")))
    out = io.StringIO()
    assert teardown_cmd._drop_main(["drop", CONFIG], out=out) == 1
    error = json.loads(out.getvalue())["error"]
    assert error["what"] == "RuntimeError: boom" and error["detail"].endswith("-teardown-drop.txt")
    assert teardown_cmd._drop_result(1, out.getvalue(), "").trace == error["detail"].removeprefix("trace: ")
    # A lost connection is no bug: no file, the line masked as before.
    monkeypatch.setattr(teardown_cmd, "read_facts", lambda *a, **k: (_ for _ in ()).throw(
        psycopg.OperationalError("connection to server failed: password=hunter2pw")))
    out = io.StringIO()
    assert teardown_cmd._facts_main(["facts", CONFIG], out=out) == 1
    assert json.loads(out.getvalue())["error"] == {"what": "connection to server failed: password=***"}
    assert len(list(crash_directory.iterdir())) == 2


def test_the_preview_says_who_drops_the_canary(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """With a dedicated DSQL role the drop prints the canary's statements for the DSQL admin role,
    as admin state drop's own preview says; the teardown's preview said it drops it (F1)."""
    cfg = clone_config()
    cfg = cfg.model_copy(update={"source": cfg.source.model_copy(update={"database_role": "dfr_replicator"})})
    code, out, _ = teardown(tmp_path, Host(), cfg=cfg, monkeypatch=monkeypatch)
    assert code == 2
    assert ("  drop    _dfr_meta on the clone, with the freeze record\n"
            "  print   the DSQL canary's statements, for the DSQL admin role\n") in out, out
    assert ("on this host now: save the final status and trust report, stop replication, and keep it off at boot, "
            "drop _dfr_meta (with the freeze record), print the DSQL canary's statements for the DSQL admin role") in " ".join(kept().split())


def test_a_live_line_shows_each_child_on_a_terminal_and_nothing_without_one(tmp_path: Path,
                                                                           monkeypatch: pytest.MonkeyPatch) -> None:
    """STYLE rule 7 (finding F7): after the typed word the children ran for up to 40 minutes with
    nothing on the screen. On a terminal's stderr each one shows a live line, erased before the
    next ✓; without a terminal nothing more is written, and the screen is the same."""
    class Terminal(io.StringIO):
        def isatty(self) -> bool:
            return True

    monkeypatch.setattr(teardown_cmd, "_load", lambda path, environ: clone_config())
    monkeypatch.setattr(host_state, "no_clone", lambda cfg, config_path=None, **what: None)
    monkeypatch.chdir(tmp_path)
    (tmp_path / "state").mkdir()
    outputs = []
    for err in (Terminal(), io.StringIO()):
        out = io.StringIO()
        host = Host()
        seconds = [0.0]

        def runner(argv: list[str], **kwargs: Any) -> SimpleNamespace:
            # Each child takes its time on the step's clock: 102s for the trust report.
            seconds[0] += 102.0 if argv[-2:] == ["rollback", "--json"] else 3.0
            return host(argv, **kwargs)

        code = teardown_cmd.run_teardown(
            config_path=CONFIG, yes=True, delete_clone=False, out=out, err=err, stdin=io.StringIO(), runner=runner,
            read_unit=host.unit, euid=lambda: 0, environ={"DFR_STATE_DIR": "state", "SUDO_USER": "ssm-user"},
            clock=lambda: NOW, instance_id=lambda: INSTANCE, role=lambda: None, interactive=False,
            ticks=lambda: seconds[0])
        assert code == 0
        (tmp_path / "state" / teardown_cmd.TEARDOWN_RECORD).unlink()
        outputs.append((out.getvalue(), err.getvalue()))
    (terminal_out, live), (plain_out, quiet) = outputs
    assert quiet == "" and "◌" not in plain_out
    for what in ("reading the state store", "saving the final status", "saving the final trust report",
                 "stopping replication", "dropping _dfr_meta and the DSQL canary"):
        assert f"\r\033[K  ◌ {what}" in live, what
    assert live.endswith("\r\033[K")                    # erased: the screen's lines are the last left
    # The steps that took 10 seconds or more keep their time on their ✓ line in the record,
    # terminal or not; the screens are the same, and the end says the run's total from a minute on.
    assert terminal_out == plain_out == DONE.replace("taken down\n", "taken down (1m 51s)\n"), plain_out
    assert ("  ✓ final status and trust report saved in state (final-status.json,\n"
            "    final-trust-report.json) (1m 45s)\n"
            "  ✓ replication stopped, and kept off at boot\n") in kept()
    # One count and one clock for the host part's steps after the word (decision A of 2026-12-20):
    # n fixed at the start (the two reports, replication's stop, the drop), the time the run's.
    assert f"\r\033[K  ◌ {teardown_cmd.TRUST_REPORT_LIVE} (1 of 4 done), 3s\r" in live
    assert "\r\033[K  ◌ stopping replication (2 of 4 done), 1m 45s\r" in live
    assert "\r\033[K  ◌ dropping _dfr_meta and the DSQL canary (3 of 4 done), 1m 48s\r" in live
    assert "reading the state store, 0s" in live and "reading the state store (" not in live    # before the word


@pytest.mark.parametrize("elapsed", [3.0, 42.0, 83.0, 29 * 60 + 59.0, 3 * 3600 + 3599.0])
def test_the_trust_report_s_live_line_is_never_cut(elapsed: float) -> None:
    """Retest P64: the step the operator watches longest (up to 30 minutes) lost its last word to
    the 76 cells from 3s on (``…checks: minu…, 3s``); its label is short enough for any time."""
    from dsql_fallback_replicator.cli.live_line import LiveLine
    from dsql_fallback_replicator.cli.output import cells

    clock = [0.0]
    live = LiveLine(io.StringIO(), teardown_cmd.TRUST_REPORT_LIVE, enabled=True, ticks=lambda: clock[0])
    clock[0] = elapsed
    text = live.text()
    assert text.startswith(f"  ◌ {teardown_cmd.TRUST_REPORT_LIVE}, ") and "…" not in text, text
    assert cells(text) <= 76


def test_the_live_line_shows_from_the_start_while_the_lock_s_holder_starts(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Retest P65: the holder child may take seconds to answer (up to HOLD_SECONDS["start"]), and
    the screen stayed blank until the facts' live line. It shows before the holder is started, one
    line whose clock runs across the lock and the facts, and is erased before the screen."""
    class Terminal(io.StringIO):
        def isatty(self) -> bool:
            return True

    monkeypatch.setattr(teardown_cmd, "_load", lambda path, environ: clone_config())
    monkeypatch.setattr(host_state, "no_clone", lambda cfg, config_path=None, **what: None)
    monkeypatch.chdir(tmp_path)
    (tmp_path / "state").mkdir()
    err, seconds, seen = Terminal(), [0.0], []
    host = Host()

    class SlowHolding(Holding):
        def __call__(self, config_path: str, environ: Mapping[str, str], by: str) -> Holding:
            seen.append(err.getvalue())                 # what the terminal shows while it starts
            seconds[0] += 5.0
            return super().__call__(config_path, environ, by)

    def runner(argv: list[str], **kwargs: Any) -> SimpleNamespace:
        seconds[0] += 3.0
        return host(argv, **kwargs)

    holding = SlowHolding()
    code = teardown_cmd.run_teardown(
        config_path=CONFIG, yes=True, delete_clone=False, out=io.StringIO(), err=err, stdin=io.StringIO(),
        runner=runner, read_unit=host.unit, euid=lambda: 0, environ={"DFR_STATE_DIR": "state", "SUDO_USER": "ssm-user"},
        clock=lambda: NOW, instance_id=lambda: INSTANCE, role=lambda: None, interactive=False,
        ticks=lambda: seconds[0], hold=holding)
    assert code == 0 and holding.ended == 1
    assert seen == [f"\r\033[K  ◌ {teardown_cmd.READING_LIVE}, 0s"]
    live = err.getvalue()
    # One line for both: it is painted once at its start, never again from 0s after the lock.
    assert live.count(f"\r\033[K  ◌ {teardown_cmd.READING_LIVE}, 0s") == 1, live
    assert live.endswith("\r\033[K")


def test_a_record_of_an_earlier_fallback_is_replaced_once_replication_is_on_again(tmp_path: Path,
                                                                                 monkeypatch: pytest.MonkeyPatch) -> None:
    """Set up again on this host after a teardown: replication is on again, so the record is the
    earlier fallback's. This teardown goes on, says so, and the AWS part cannot be fetched from the
    old record meanwhile."""
    teardown(tmp_path, Host(), yes=True, monkeypatch=monkeypatch)
    earlier = teardown_cmd.read_record(tmp_path)
    assert earlier is not None
    # Enabled again by mistake, but no fallback set up since (no state store): the record stands.
    kept()
    code, out, _ = teardown(tmp_path, Host(facts=HostFacts(meta=False)), monkeypatch=monkeypatch)
    assert code == 0 and out.startswith("nothing to do: the host part is already taken down\n")
    assert kept().startswith("host part done at 09:12 UTC by ssm-user")
    assert teardown_cmd.read_record(tmp_path) == earlier
    code, out, _ = teardown(tmp_path, Host(), monkeypatch=monkeypatch)            # replication on, at boot too
    assert code == 2 and out.startswith("dry run: nothing changed (no terminal to ask in)\n")
    assert ("! record the record of an earlier teardown (host part done 09:12 UTC) is replaced: the fallback "
            "was set up again since") in " ".join(kept().split())
    assert rendered_problems(out) == []
    assert teardown_cmd.read_record(tmp_path) == earlier                         # nothing changed yet
    later = datetime(2027, 1, 5, 8, 0, tzinfo=timezone.utc)
    monkeypatch.setattr(teardown_cmd, "_load", lambda path, environ: clone_config())
    host = Host(facts=HostFacts(meta=True, cdc_stream_id="newstream00000000000000000"), drop_code=1)
    out_io = io.StringIO()
    code = teardown_cmd.run_teardown(config_path=CONFIG, yes=True, delete_clone=False, out=out_io, err=io.StringIO(),
                                     stdin=io.StringIO(), runner=host, read_unit=host.unit, euid=lambda: 0,
                                     environ={"DFR_STATE_DIR": str(tmp_path)}, clock=lambda: later,
                                     instance_id=lambda: None, role=lambda: None, interactive=False)
    assert code == 1 and teardown_cmd.read_record(tmp_path) is None            # the old one is gone
    assert len([w for w in host.words() if w[-2:] == ["status", "--json"]]) == 1  # the reports taken anew
    host = Host(facts=HostFacts(meta=False), active=False, ordered=False)
    code = teardown_cmd.run_teardown(config_path=CONFIG, yes=True, delete_clone=False, out=io.StringIO(),
                                     err=io.StringIO(), stdin=io.StringIO(), runner=host, read_unit=host.unit,
                                     euid=lambda: 0, environ={"DFR_STATE_DIR": str(tmp_path)}, clock=lambda: later,
                                     instance_id=lambda: None, role=lambda: None, interactive=False)
    record = teardown_cmd.read_record(tmp_path)
    assert code == 0 and record is not None and record.host_done_at == later
    # this fallback's, kept from its store
    assert record.cdc_stream_id == "newstream00000000000000000" and not record.rolled_back


def test_a_stop_after_delete_was_typed_keeps_the_answer_in_its_command(tmp_path: Path,
                                                                       monkeypatch: pytest.MonkeyPatch) -> None:
    host = Host(facts=HostFacts(meta=True, cdc_stream_id=STREAM), drop_code=1)
    code, out, _ = teardown(tmp_path, host, typed="delete\nteardown\n", monkeypatch=monkeypatch)
    assert code == 1 and out.endswith("next: [host] to drop them with _dfr_meta, take the host part down again:\n"
                                      "    dfr teardown --delete-clone\n"), out
    assert problems([teardown_cmd._again(True), teardown_cmd._again(False)], tolerate=()) == []


def test_not_root_is_refused(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    host = Host()
    with pytest.raises(ReplicatorError) as caught:
        teardown(tmp_path, host, yes=True, euid=1000, monkeypatch=monkeypatch)
    assert caught.value.what == "dfr teardown runs systemctl as root: run it through dfr"
    assert caught.value.exit_code == 2 and host.calls == [] and problems(caught.value.commands) == []
    assert [c.text for c in caught.value.commands] == ["dfr teardown"]       # through dfr, it asks (S4)


@pytest.mark.parametrize("name", ["my rehearsal.yaml", "my dir/rehearsal.yaml"])
@pytest.mark.parametrize("before", [False, True])
def test_a_name_the_admin_shell_cannot_hold_is_refused_before_anything_runs(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch, name: str, before: bool) -> None:
    """The AWS part is ./dfr-run teardown-<stem>, from dfr setup teardown, which holds the whole
    path: a name a shell reads (in the file's name or its directory's) is refused before any child
    or systemctl runs, as configure refuses it before it asks. It was refused only after the
    drop, the record written, with no done screen (the review of 2026-12-08,
    SAFE1-TEARDOWN-AFTER-EFFECTS); a record already there is no way round it (``before``)."""
    state = tmp_path / "state"
    config = str(tmp_path / name)
    if before:
        assert teardown(state, Host(), yes=True, monkeypatch=monkeypatch)[0] == 0      # a host part done
    host = Host(active=not before)
    with pytest.raises(ReplicatorError) as caught:
        teardown(state, host, yes=True, config=config, monkeypatch=monkeypatch)
    error = caught.value
    assert error.what == f"the configuration's path {config!r} cannot go into the admin shell's commands"
    assert error.exit_code == 2 and error.action.startswith("give the file a name of letters, digits")
    assert host.calls == []                         # no facts, no reports, no systemctl, no drop
    assert (teardown_cmd.read_record(state) is not None) == before


def test_the_drop_child_writes_its_marker_next_to_the_record(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """S12: the host part drops through admin state drop, which writes state-dropped.json in its
    state directory. The child gets this teardown's directory, the one teardown.json goes in, also
    when the wrapper's environment does not name it."""
    from dsql_fallback_replicator import host_state

    class Dropping(Host):
        def __call__(self, argv: list[str], **kwargs: Any) -> SimpleNamespace:
            done = super().__call__(argv, **kwargs)
            if argv[0] == "runuser" and "drop" in argv:       # as admin_meta does after a drop
                given = dict(word.split("=", 1) for word in argv[argv.index("env") + 1:] if "=" in word)
                host_state.write_drop_marker(Path(given["DFR_STATE_DIR"]), host_state.DropMarker(
                    NOW, "ssm-user", "--drop-freeze" in argv, "app-fallback.cluster-c1.rds.amazonaws.com", 5432,
                    "app"))
            return done

    state = tmp_path / "state"
    state.mkdir()
    monkeypatch.setattr(teardown_cmd, "_load", lambda path, environ: clone_config())
    monkeypatch.setattr(teardown_cmd, "default_state_dir", lambda environ: state)
    host = Dropping()
    code = teardown_cmd.run_teardown(config_path=CONFIG, yes=True, delete_clone=False, out=io.StringIO(),
                                     err=io.StringIO(), stdin=io.StringIO(), runner=host, read_unit=host.unit,
                                     euid=lambda: 0, environ={"SUDO_USER": "ssm-user"}, clock=lambda: NOW,
                                     instance_id=lambda: INSTANCE, role=lambda: None, interactive=False)
    assert code == 0
    [drop] = [argv for argv in host.calls if "drop" in argv]
    assert f"DFR_STATE_DIR={state}" in drop and drop_words(drop) == ["drop", CONFIG, "--drop-freeze"]
    assert (state / host_state.DROP_MARKER).is_file() and teardown_cmd.read_record(state) is not None
    marker = host_state.marker_from_json(json.loads((state / host_state.DROP_MARKER).read_text()))
    assert marker.frozen and marker.dropped_at == NOW


def test_no_command_printed_for_a_person_carries_its_confirmation() -> None:
    """S4: the refusals and the stop name dfr teardown, which shows and asks; only the preview's
    lines without a terminal carry --yes, marked confirmed."""
    source = (Path(teardown_cmd.__file__)).read_text(encoding="utf-8")
    assert 'dfr("teardown", "--yes"' not in source and "fetch_command" not in source
    assert teardown_cmd._again(False).text == "dfr teardown" and not teardown_cmd._again(True).confirmed
    flagged = teardown_cmd._with_flag(True)
    assert flagged.text == "dfr teardown --yes --delete-clone" and flagged.confirmed
    assert problems([teardown_cmd._with_flag(False), flagged], tolerate=()) == []
    assert teardown_cmd._WIDTH == 76


def test_without_systemd_it_refuses(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    host = Host()
    host.unit = lambda: None  # type: ignore[method-assign]
    with pytest.raises(ReplicatorError, match="systemd does not answer here"):
        teardown(tmp_path, host, yes=True, monkeypatch=monkeypatch)
    assert host.calls == []


def test_a_resync_in_its_unit_is_stopped_first(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    host = Host(facts=HostFacts(meta=True, frozen_at=FROZEN, resync_running=True, resync_unit=systemd.RESYNC_UNIT,
                                resync_tables=("app.orders",)))
    code, out, _ = teardown(tmp_path, host, typed="teardown\n", monkeypatch=monkeypatch)
    assert code == 0, out
    assert out.startswith("would take the fallback down (cannot be undone):\n"
                          "  stop    the resync of app.orders\n"
                          "  stop    replication, and keep it off at boot\n"), out
    record_text = kept()
    assert "  ! resync  a resync is reloading app.orders: the host part stops it first\n" in record_text
    assert "on this host now:  stop the resync, save the final status" in record_text
    assert host.calls[1] == ["systemctl", "stop", systemd.RESYNC_UNIT]
    assert "  ✓ the resync stopped\n" in record_text


def test_a_resync_that_does_not_stop_stops_the_host_part_first(tmp_path: Path,
                                                               monkeypatch: pytest.MonkeyPatch) -> None:
    host = Host(facts=HostFacts(meta=True, frozen_at=FROZEN, resync_running=True, resync_unit=systemd.RESYNC_UNIT,
                                resync_tables=("app.orders",)))
    real = host.__call__

    def runner(argv: list[str], **kwargs: Any) -> SimpleNamespace:
        if argv[:2] == ["systemctl", "stop"]:
            return SimpleNamespace(returncode=1, stdout="", stderr="Failed to stop unit: Access denied\n")
        return real(argv, **kwargs)

    monkeypatch.setattr(teardown_cmd, "_load", lambda path, environ: clone_config())
    out = io.StringIO()
    code = teardown_cmd.run_teardown(config_path=CONFIG, yes=True, delete_clone=False, out=out, err=io.StringIO(),
                                     stdin=io.StringIO(), runner=runner, read_unit=host.unit, euid=lambda: 0,
                                     environ={"DFR_STATE_DIR": str(tmp_path)}, clock=lambda: NOW,
                                     instance_id=lambda: None, role=lambda: None, interactive=False)
    assert code == 1
    assert out.getvalue() == ("stopped at the resync: systemctl could not stop it\n"
                              "  to do  stop the resync and replication, drop _dfr_meta and the DSQL canary\n"
                              "\n"
                              "next: [host] once that is fixed, take the host part down again:\n"
                              "    dfr teardown\n"), out.getvalue()
    assert "  ✗ the resync did not stop: Failed to stop unit: Access denied\n" in kept()


def test_a_resync_in_a_terminal_refuses_the_teardown(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    host = Host(facts=HostFacts(meta=True, resync_running=True, resync_tables=("app.orders",), resync_by="kim"))
    code, out, _ = teardown(tmp_path, host, yes=True, monkeypatch=monkeypatch)
    assert code == 1 and len(host.calls) == 1
    assert out == ("refused: a resync is running\n"
                   "  ✗ a resync in a terminal by kim is reloading app.orders: stop it there\n"
                   "    (Ctrl-C) or let it end\n"
                   "\n"
                   "next: [host] once it has ended, take the host part down:\n"
                   "    dfr teardown\n"), out
    assert rendered_problems(out, strict_width=True, tolerate=()) == []


def test_the_facts_child_failing_says_the_target_is_needed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    host = Host(facts={"error": {"what": "the target does not answer (connection refused)"}}, facts_code=3)
    with pytest.raises(ReplicatorError) as caught:
        teardown(tmp_path, host, yes=True, monkeypatch=monkeypatch)
    assert caught.value.what == ("teardown could not read the state store: the target does not answer "
                                 "(connection refused)")
    assert caught.value.exit_code == 3 and len(host.calls) == 1


def test_the_unit_not_installed_is_nothing_to_disable(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    host = Host(ordered=False)
    host.unit = lambda: systemd.parse_show("LoadState=not-found\nActiveState=inactive\n")  # type: ignore[method-assign]
    code, out, _ = teardown(tmp_path, host, yes=True, monkeypatch=monkeypatch)
    assert code == 0 and out == DONE
    assert "  · dsql-fallback-replicator is not installed: nothing to disable\n" in kept()
    assert not [argv for argv in host.calls if argv[0] == "systemctl"]
    # The preview has no stop row for a unit that is not there (G11-02's code_changes).
    code, out, _ = teardown(tmp_path / "preview", host, monkeypatch=monkeypatch)
    assert code == 2 and "  stop    " not in out and "  drop    _dfr_meta on the clone" in out, out


def test_a_disable_that_fails_stops_before_the_drop(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    host = Host()
    real = host.__call__

    def runner(argv: list[str], **kwargs: Any) -> SimpleNamespace:
        if argv[:2] == ["systemctl", "disable"]:
            host.calls.append(argv)
            return SimpleNamespace(returncode=1, stdout="", stderr="Failed to disable unit: Access denied\n")
        return real(argv, **kwargs)

    monkeypatch.setattr(teardown_cmd, "_load", lambda path, environ: clone_config())
    out = io.StringIO()
    code = teardown_cmd.run_teardown(config_path=CONFIG, yes=True, delete_clone=False, out=out, err=io.StringIO(),
                                     stdin=io.StringIO(), runner=runner, read_unit=host.unit, euid=lambda: 0,
                                     environ={"DFR_STATE_DIR": str(tmp_path)}, clock=lambda: NOW,
                                     instance_id=lambda: None, role=lambda: None, interactive=False)
    assert code == 1 and "  ✗ replication is not kept off: Failed to disable unit: Access denied\n" in kept()
    assert out.getvalue() == ("stopped at the disable: systemctl could not keep replication off\n"
                              "  done   the final reports are saved\n"
                              "  to do  stop replication, drop _dfr_meta and the DSQL canary\n"
                              "\n"
                              "next: [host] once that is fixed, take the host part down again:\n"
                              "    dfr teardown\n"), out.getvalue()
    assert not [argv for argv in host.calls if "drop" in argv] and teardown_cmd.read_record(tmp_path) is None


def test_the_record_is_what_dfr_setup_teardown_reads(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from dsql_fallback_replicator.cli import setup_forms

    teardown(tmp_path, no_rollback(), yes=True, delete_clone=True, monkeypatch=monkeypatch)
    record = teardown_cmd.read_record(tmp_path)
    script = setup_forms.render_teardown(clone_config(), CONFIG, record=record)
    assert "DELETE_CLONE=yes" in script and "CLONE=app-fallback" in script and f"CDC_STREAM:-{STREAM}" in script


def test_a_target_that_names_no_clone_has_none_to_delete(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = clone_config(host="db.internal.example.com")
    with pytest.raises(ReplicatorError, match="--delete-clone refused") as caught:
        teardown(tmp_path, no_rollback(), yes=True, delete_clone=True, cfg=cfg, monkeypatch=monkeypatch)
    assert caught.value.why == "target.host names no clone of the original"
    code, out, _ = teardown(tmp_path, no_rollback(), yes=True, cfg=cfg, monkeypatch=monkeypatch)
    record = teardown_cmd.read_record(tmp_path)
    assert code == 0 and record is not None and record.clone is None and record.original == "app"


def test_one_activity_note(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    activity._notes.clear()
    teardown(tmp_path / "a", Host(), monkeypatch=monkeypatch)
    teardown(tmp_path / "b", Host(), typed="no\n", monkeypatch=monkeypatch)
    teardown(tmp_path / "c", Host(), yes=True, monkeypatch=monkeypatch)
    assert activity._notes == ["previewed", "declined at the prompt", "host part done"]
    activity._notes.clear()


# ----------------------------------------------------------------------------- before the clone (S15, D38)


def rehearsal_next(out: str) -> bool:
    """A rehearsal's end names its own AWS part (``run_command``: ``./dfr-run teardown-<stem>``), as
    its one next:; no More: line (G11-03's code_changes)."""
    return out.endswith("\n\nnext: [admin shell] delete the AWS resources:\n"
                        "    cd ~/dfr-setup && ./dfr-run teardown-rehearsal\n") and "More:" not in out


def before_the_clone(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, name: str = "config.yaml") -> tuple[Any, str]:
    """A configuration as configure writes it, before the clone's script ran (``target.clone_of``,
    no ``<stem>.d/50-clone.yaml``); config.yaml stands for the service's (``./dfr-run teardown``)."""
    from dsql_fallback_replicator import runnable
    from dsql_fallback_replicator.cli import report, service_cmd

    from .test_no_clone import loaded

    cfg, path = loaded(tmp_path / "etc", name)
    if name == "config.yaml":
        for module in (runnable, report, host_state, service_cmd):
            monkeypatch.setattr(module, "HOST_CONFIG", str(path))
    return cfg, str(path)


def preparation() -> Host:
    """The host before the clone: run installed, never started. No facts child may run (there is no
    target to read them from): ``facts`` None would fail one."""
    return Host(facts=None, active=False, ordered=False)


# Said once, in the header: no step line for what is not done (re-test Q-03).
NO_CLONE_PREVIEW = """\
would take the preparation down (no clone was made):
  stop    replication, and keep it off at boot
  stays   the original app, the DSQL cluster

Type teardown to take the host part down (Enter cancels): """

NO_CLONE_DONE = """\
done: the host part is taken down (no clone was made)

next: [admin shell] delete the AWS resources:
    cd ~/dfr-setup && ./dfr-run teardown
"""


def test_before_the_clone_the_host_part_only_disables_run_and_records(tmp_path: Path,
                                                                     monkeypatch: pytest.MonkeyPatch) -> None:
    """The 2026-12-07 hands-on test: before the clone the facts child could not read the original's
    secret, and its error sent the operator to dfr status, which says to create the clone: the
    teardown was a dead end. Now no child reads the target: run is disabled and the record written
    (no clone deleted, no final reports), and the AWS part takes the preparation down."""
    from dsql_fallback_replicator.cli import setup_forms

    cfg, config = before_the_clone(tmp_path, monkeypatch)
    host = preparation()
    state = tmp_path / "state"
    activity._notes.clear()
    code, out, err = teardown(state, host, typed="teardown\n", cfg=cfg, config=config, monkeypatch=monkeypatch)
    assert code == 0 and err == "", out + err
    assert out == NO_CLONE_PREVIEW + NO_CLONE_DONE
    assert rendered_problems(asked(out), strict_width=True, tolerate=()) == []
    record_text = kept()
    assert record_text.startswith("no clone was made: teardown undoes the preparation\n"
                                  "  on this host now:  stop replication, and keep it off at boot\n"), record_text
    assert record_text.endswith("  ✓ replication stopped, and kept off at boot\n"
                                "host part done: replication is off (no clone was made: nothing else to\n"
                                "do here)\n")
    assert host.words() == [["systemctl", "disable", "--now", systemd.UNIT]]
    record = teardown_cmd.read_record(state)
    assert record == TeardownRecord(host_done_at=NOW, by="ssm-user", rolled_back=False, delete_clone=False,
                                    clone="app-fallback", original="app", region="ap-northeast-2",
                                    kinesis_stream_arn=KINESIS, cdc_stream_id=None, instance_id=INSTANCE,
                                    role="ecommerce-host-role", final_reports={}, dsql_cluster=CLUSTER)
    assert not (state / teardown_cmd.TEARDOWN_FACTS).exists() and not (state / "final-status.json").exists()
    assert activity._notes == ["host part done, no clone yet"]
    activity._notes.clear()
    # dfr setup teardown reads it: the clone the configuration plans, kept (it is not there).
    script = setup_forms.render_teardown(cfg, config, record=record)
    assert "DELETE_CLONE=no" in script and "CLONE=app-fallback" in script
    # A second run: done, the AWS part's command again; --delete-clone changes nothing.
    host = preparation()
    code, out, _ = teardown(state, host, typed="teardown\n", delete_clone=True, cfg=cfg, config=config,
                            monkeypatch=monkeypatch)
    assert code == 0 and host.calls == []
    assert out == ("nothing to do: the host part is already taken down\n"
                   "  ! --delete-clone changes nothing now: there is no clone to delete\n"
                   "\n"
                   "next: [admin shell] delete the AWS resources:\n"
                   "    cd ~/dfr-setup && ./dfr-run teardown\n"), out
    assert kept() == ("host part done at 09:12 UTC by ssm-user: replication is off (no clone was\n"
                      "made: nothing else to do here)\n")
    assert rendered_problems(out, strict_width=True, tolerate=()) == []


def test_before_the_clone_without_a_terminal_it_previews(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    cfg, config = before_the_clone(tmp_path, monkeypatch)
    host = preparation()
    code, out, _ = teardown(tmp_path / "state", host, cfg=cfg, config=config, monkeypatch=monkeypatch)
    assert code == 2 and host.calls == []
    assert out == ("dry run: nothing changed (no terminal to ask in)\n"
                   + "\n".join(NO_CLONE_PREVIEW.splitlines()[1:-2]) + "\n"
                   "\n"
                   "next: [host] take the host part down:\n"
                   "    dfr teardown --yes\n"), out
    assert rendered_problems(out, strict_width=True, tolerate=()) == []


def test_before_the_clone_delete_clone_is_refused(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    cfg, config = before_the_clone(tmp_path, monkeypatch)
    host = preparation()
    with pytest.raises(ReplicatorError, match="--delete-clone refused") as caught:
        teardown(tmp_path / "state", host, yes=True, delete_clone=True, cfg=cfg, config=config,
                 monkeypatch=monkeypatch)
    assert caught.value.why == "no clone yet: there is no clone to delete" and caught.value.exit_code == 2
    assert host.calls == [] and teardown_cmd.read_record(tmp_path / "state") is None


def test_a_rehearsal_before_the_clone_names_its_own_teardown_script(tmp_path: Path,
                                                                   monkeypatch: pytest.MonkeyPatch) -> None:
    """Run's unit is the service's (S32): a rehearsal's host part never reads it, nor drives it
    (the benchmark review of 2026-12-09, rank 1, A), and its record names its file."""
    from dsql_fallback_replicator.cli import service_cmd

    cfg, config = before_the_clone(tmp_path, monkeypatch, "rehearsal.yaml")
    monkeypatch.setattr(service_cmd, "HOST_CONFIG", str(tmp_path / "etc" / "none.yaml"))   # no service here
    host = preparation()

    def unit() -> None:
        raise AssertionError("the service's unit was read")

    host.unit = unit  # type: ignore[method-assign]
    code, out, _ = teardown(tmp_path / "state", host, yes=True, cfg=cfg, config=config, monkeypatch=monkeypatch)
    assert code == 0 and host.calls == []
    assert out.startswith("done: the host part is taken down (no clone was made)\n"), out
    assert "  · the service's unit is not touched: it runs only\n" in kept() and "disable" not in out
    assert rehearsal_next(out)
    assert rendered_problems(out, strict_width=True, tolerate=()) == []
    record = teardown_cmd.read_record(tmp_path / "state")
    assert record is not None and record.delete_clone is False and record.final_reports == {}
    assert record.config == os.path.abspath(config) and record.kept_shared is False


def test_once_the_clone_is_made_the_host_part_reads_the_facts_again(tmp_path: Path,
                                                                   monkeypatch: pytest.MonkeyPatch) -> None:
    cfg, config = before_the_clone(tmp_path, monkeypatch)
    drop_ins = Path(config).parent / "config.d"
    drop_ins.mkdir()
    (drop_ins / "50-clone.yaml").write_text("target: {}\n")
    from dsql_fallback_replicator.config import load_config

    cfg = load_config(Path(config), environ={})     # as dfr loads it: the drop-in with it
    host = Host()
    code, out, _ = teardown(tmp_path / "state", host, yes=True, cfg=cfg, config=config, monkeypatch=monkeypatch)
    assert code == 0 and teardown_cmd.MODULE in host.calls[0]
    assert "no clone yet" not in out and "no clone was made" not in out


# ----------------------------------------------------------------------------- the facts, as dfr


class FakeDb:
    def __init__(self, mysql: bool = False) -> None:
        self.closed = False
        self.dialect = SimpleNamespace(is_mysql=mysql)

    def rollback(self) -> None:
        pass

    def close(self) -> None:
        self.closed = True


def test_read_facts_reads_the_freeze_the_stream_and_the_resync(monkeypatch: pytest.MonkeyPatch) -> None:
    from dsql_fallback_replicator.meta import lease, resync_run, schema, stream_identity

    db = FakeDb()
    services = SimpleNamespace(open_target=lambda cfg, admin: db if admin else None)
    monkeypatch.setattr(schema, "schema_version", lambda d: 5)
    monkeypatch.setattr(lease, "read_state", lambda d: SimpleNamespace(frozen_at=FROZEN))
    monkeypatch.setattr(stream_identity, "read_identity", lambda d: SimpleNamespace(cdc_stream_id=STREAM))
    run = SimpleNamespace(unit=systemd.RESYNC_UNIT, by="kim", tables=("app.a", "app.b"))
    monkeypatch.setattr(resync_run, "state", lambda d, now, unit_active: SimpleNamespace(
        running=unit_active, run=run, reloading=frozenset({"app.b"})))
    facts = teardown_cmd.read_facts(clone_config(), services, now=NOW, unit_active=True)
    assert facts == HostFacts(meta=True, frozen_at=FROZEN, cdc_stream_id=STREAM, resync_running=True,
                              resync_unit=systemd.RESYNC_UNIT, resync_tables=("app.b",), resync_by="kim")
    assert db.closed
    assert teardown_cmd.facts_from_json(json.loads(json.dumps(teardown_cmd.facts_json(facts)))) == facts
    monkeypatch.setattr(stream_identity, "read_identity", lambda d: (_ for _ in ()).throw(RuntimeError("no table")))
    assert teardown_cmd.read_facts(clone_config(), services, now=NOW, unit_active=False).cdc_stream_id is None
    monkeypatch.setattr(schema, "schema_version", lambda d: 0)
    assert teardown_cmd.read_facts(clone_config(), services, now=NOW, unit_active=None) == HostFacts(meta=False)


def test_the_facts_count_the_unrestored_trigger_definitions_in_clone_mode_too(monkeypatch: pytest.MonkeyPatch) -> None:
    """A teardown that deletes the clone says first that they go (re-test P-27): on MySQL the facts
    child counts them in clone mode too, and the count round-trips; PostgreSQL saves none.
    A database dfr did not make counts them as before."""
    from dsql_fallback_replicator.meta import lease, resync_run, schema, stream_identity
    from dsql_fallback_replicator.target import triggers

    from .test_teardown_existing import EXISTING, existing_config

    monkeypatch.setattr(schema, "schema_version", lambda d: 5)
    monkeypatch.setattr(lease, "read_state", lambda d: SimpleNamespace(frozen_at=None))
    monkeypatch.setattr(stream_identity, "read_identity", lambda d: SimpleNamespace(cdc_stream_id=STREAM))
    monkeypatch.setattr(resync_run, "state", lambda d, now, unit_active: None)
    monkeypatch.setattr(triggers, "saved", lambda d, pending_only=False: ["app.t1", "app.t2"] if pending_only else [])
    monkeypatch.setattr(admin_meta, "other_setup", lambda cfg, db: None)

    def facts(cfg: Any, mysql: bool) -> HostFacts:
        db = FakeDb(mysql=mysql)
        return teardown_cmd.read_facts(cfg, SimpleNamespace(open_target=lambda cfg, admin: db), now=NOW,
                                       unit_active=None)

    found = facts(clone_config(), True)
    assert found == HostFacts(meta=True, cdc_stream_id=STREAM, triggers=2) and found.existing is None
    document = json.loads(json.dumps(teardown_cmd.facts_json(found)))
    assert document["triggers"] == 2 and "existing" not in document
    assert teardown_cmd.facts_from_json(document) == found
    assert facts(clone_config(), False) == HostFacts(meta=True, cdc_stream_id=STREAM)
    assert "triggers" not in teardown_cmd.facts_json(HostFacts(meta=True))      # none: as before
    assert facts(existing_config(), True) == HostFacts(meta=True, cdc_stream_id=STREAM, existing=EXISTING,
                                                       other_setup=None, triggers=2)


def test_the_facts_child_prints_json(monkeypatch: pytest.MonkeyPatch) -> None:
    from dsql_fallback_replicator import config, services as services_module

    monkeypatch.setattr(teardown_cmd.envfile, "load", lambda environ: None)
    monkeypatch.setattr(config, "load_config", lambda path, environ: clone_config())
    monkeypatch.setattr(services_module, "default_services", lambda cfg: "services")
    monkeypatch.setattr(teardown_cmd.systemd, "read_unit", lambda unit: None)
    seen = []
    monkeypatch.setattr(teardown_cmd, "read_facts", lambda cfg, services, now, unit_active: seen.append(
        unit_active) or HostFacts(meta=True, cdc_stream_id=STREAM))
    out = io.StringIO()
    assert teardown_cmd._facts_main(["facts", CONFIG], out=out) == 0
    assert json.loads(out.getvalue())["cdc_stream_id"] == STREAM and seen == [None]
    monkeypatch.setattr(teardown_cmd, "read_facts", lambda *a, **k: (_ for _ in ()).throw(
        ReplicatorError("the target does not answer", exit_code=3)))  # type: ignore[arg-type]
    out = io.StringIO()
    assert teardown_cmd._facts_main(["facts", CONFIG], out=out) == 3
    assert json.loads(out.getvalue())["error"]["what"] == "the target does not answer"
    assert teardown_cmd._facts_main([], out=io.StringIO()) == 2


def test_the_drop_child_prints_what_the_drop_did_as_json(monkeypatch: pytest.MonkeyPatch) -> None:
    """The drop child runs the confirmed drop and prints what it did, a refusal or an error as
    JSON, which the host part says in its own words (findings F1, F2, F9 and X13)."""
    from dsql_fallback_replicator import config, services as services_module

    # The child configures the activity log from the configuration: none here, whatever this host has.
    monkeypatch.setattr(activity, "current", activity.Settings(path=None))
    monkeypatch.setattr(activity, "configure", lambda path, verbose: None)
    monkeypatch.setattr(teardown_cmd.envfile, "load", lambda environ: None)
    monkeypatch.setattr(config, "load_config", lambda path, environ: clone_config())
    monkeypatch.setattr(services_module, "default_services", lambda cfg: "services")
    asked: list[dict[str, Any]] = []

    def drop(cfg: Any, services: Any, **options: Any) -> int:
        asked.append(options)
        options["seen"](admin_meta.Dropped(meta=True, canary="kept", frozen=options["drop_freeze"], shared_age=2.0,
                                           schema="dfr"))
        return 0

    monkeypatch.setattr(admin_meta, "run_drop", drop)
    out = io.StringIO()
    assert teardown_cmd._drop_main(["drop", CONFIG, "--drop-freeze"], out=out) == 0
    [options] = asked
    assert options["yes"] and not options["force"] and options["counted"] is None and options["drop_freeze"]
    done = admin_meta.dropped_from_json(json.loads(out.getvalue())["dropped"])
    assert done.canary == "kept" and done.frozen and done.shared_age == 2.0

    def refuse(cfg: Any, services: Any, **options: Any) -> int:
        raise admin_meta.PendingTriggers("2 saved trigger definitions were never restored", names=("app.t1", "app.t2"),
                                         frozen=False)

    monkeypatch.setattr(admin_meta, "run_drop", refuse)
    out = io.StringIO()
    assert teardown_cmd._drop_main(["drop", CONFIG], out=out) == 1
    assert json.loads(out.getvalue()) == {"refused": {"pending": ["app.t1", "app.t2"], "frozen": False}}
    monkeypatch.setattr(admin_meta, "run_drop", lambda cfg, services, **options: 0)    # said nothing
    out = io.StringIO()
    assert teardown_cmd._drop_main(["drop", CONFIG], out=out) == 1
    assert "error" in json.loads(out.getvalue())
    assert teardown_cmd._drop_main(["drop", CONFIG, "--yes"], out=io.StringIO()) == 2
    assert teardown_cmd._main.__doc__ is not None


def test_the_drop_child_takes_force_alone_or_with_the_freeze(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """--force N, the host part's when the clone goes too (re-test P-27), reaches run_drop with its
    number (``counted``) and the child's activity line; never with --canary or --restore-triggers
    (a database dfr did not make), nor without a number of 1 or more."""
    from dsql_fallback_replicator import config, services as services_module

    parse = teardown_cmd.drop_options
    assert parse(["drop", "c", "--force", "2"]) == teardown_cmd.DropOptions("c", force=2)
    assert parse(["drop", "c", "--drop-freeze", "--force", "1"]) == teardown_cmd.DropOptions("c", drop_freeze=True,
                                                                                              force=1)
    for bad in (["drop", "c", "--force", "2", "--canary"], ["drop", "c", "--force", "2", "--restore-triggers"],
                ["drop", "c", "--force", "2", "--force", "3"], ["drop", "c", "--force"], ["drop", "c", "--force", "0"],
                ["drop", "c", "--force", "two"], ["drop", "c", "--force", "-1"]):
        assert parse(bad) is None, bad
    words = teardown_cmd.drop_argv(CONFIG, {}, drop_freeze=False, force=2)
    assert drop_words(words) == ["drop", CONFIG, "--force", "2"]
    assert drop_words(teardown_cmd.drop_argv(CONFIG, {}, drop_freeze=False, canary=True, force=2)) == [
        "drop", CONFIG, "--canary"]
    assert drop_words(teardown_cmd.drop_argv(CONFIG, {}, drop_freeze=False, force=0)) == ["drop", CONFIG]
    log = tmp_path / "activity.log"
    monkeypatch.setattr(activity, "current", activity.Settings(path=None))
    real_configure = activity.configure
    monkeypatch.setattr(activity, "configure", lambda path, verbose: real_configure(str(log), verbose))
    monkeypatch.setenv(activity.BY_ENV, "ssm-user")
    monkeypatch.delenv(activity.OFF_ENV, raising=False)
    monkeypatch.setattr(teardown_cmd.envfile, "load", lambda environ: None)
    monkeypatch.setattr(config, "load_config", lambda path, environ: clone_config())
    monkeypatch.setattr(services_module, "default_services", lambda cfg: "services")
    asked: list[dict[str, Any]] = []

    def drop(cfg: Any, services: Any, **options: Any) -> int:
        asked.append(options)
        options["seen"](admin_meta.Dropped(meta=True, canary="dropped", pending=2, names="table dfr._dfr_canary",
                                           schema="dfr"))
        return 0

    monkeypatch.setattr(admin_meta, "run_drop", drop)
    out = io.StringIO()
    assert teardown_cmd._drop_main(["drop", CONFIG, "--force", "2"], out=out) == 0
    [options] = asked
    assert options["force"] and options["counted"] == 2 and options["yes"] and not options["drop_freeze"]
    assert "restore_triggers" not in options
    assert admin_meta.dropped_from_json(json.loads(out.getvalue())["dropped"]).pending == 2
    [line] = log.read_text().splitlines()
    assert "  ssm-user  admin state drop --yes --force  → exit 0 · " in line


def test_the_drop_child_keeps_the_why_and_writes_its_own_activity_line(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A refused or failed drop left no line in the activity log, and an error's why and note
    were lost on the way (the review of the K6 patch, S4 and S11): the child writes its own line,
    for the operator the host part names in DFR_BY, and its error keeps them; --canary drops the
    canary alone (S6)."""
    from dsql_fallback_replicator import config, services as services_module

    log = tmp_path / "activity.log"
    monkeypatch.setattr(activity, "current", activity.Settings(path=None))
    real_configure = activity.configure
    monkeypatch.setattr(activity, "configure", lambda path, verbose: real_configure(str(log), verbose))
    monkeypatch.setenv(activity.BY_ENV, "ssm-user")
    monkeypatch.delenv(activity.OFF_ENV, raising=False)
    monkeypatch.setattr(teardown_cmd.envfile, "load", lambda environ: None)
    monkeypatch.setattr(config, "load_config", lambda path, environ: clone_config())
    monkeypatch.setattr(services_module, "default_services", lambda cfg: "services")

    def fail(cfg: Any, services: Any, **options: Any) -> int:
        raise ReplicatorError("cannot write the drop marker", why="Permission denied", action=MARKER_NOTE)

    monkeypatch.setattr(admin_meta, "run_drop", fail)
    out = io.StringIO()
    assert teardown_cmd._drop_main(["drop", CONFIG, "--drop-freeze"], out=out) != 0
    error = json.loads(out.getvalue())["error"]
    assert (error["what"], error["why"], error["note"]) == ("cannot write the drop marker", "Permission denied",
                                                            MARKER_NOTE)
    [failed] = log.read_text().splitlines()
    assert "  ssm-user  admin state drop --yes --drop-freeze  → exit " in failed
    assert "for dfr teardown" in failed and "cannot write the drop marker" in failed

    def run_drop(cfg: Any, services: Any, **options: Any) -> int:
        raise AssertionError("--canary never drops _dfr_meta")

    monkeypatch.setattr(admin_meta, "run_drop", run_drop)
    monkeypatch.setattr(admin_meta, "drop_canary", lambda cfg, services, out: admin_meta.Dropped(
        meta=False, canary="dropped", names="table dfr._dfr_canary and schema dfr", schema="dfr"))
    out = io.StringIO()
    assert teardown_cmd._drop_main(["drop", CONFIG, "--canary"], out=out) == 0
    done = admin_meta.dropped_from_json(json.loads(out.getvalue())["dropped"])
    assert done.canary == "dropped" and not done.meta
    canary = log.read_text().splitlines()[1]
    assert "  ssm-user  admin state drop --yes  → exit 0 · " in canary
    assert "for dfr teardown, the DSQL canary only · the DSQL canary: dropped" in canary


def test_the_record_keeps_what_became_of_the_canary(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A second run says the verdict again from the record: what the drop did with the canary is
    kept in it (F1); a record of an earlier version has none, and an unknown word is refused."""
    teardown(tmp_path, Host(canary={"canary": "none"}), yes=True, monkeypatch=monkeypatch)
    record = teardown_cmd.read_record(tmp_path)
    assert record is not None and record.canary == "none"
    document = teardown_cmd.record_json(record)
    assert teardown_cmd.from_json({**document, "canary": None}).canary is None
    older = dict(document)
    del older["canary"]
    assert teardown_cmd.from_json(older).canary is None
    with pytest.raises(ValueError, match="canary is not one of"):
        teardown_cmd.from_json({**document, "canary": "vanished"})


def test_the_children_run_as_dfr_with_the_wrapper_s_variables() -> None:
    argv = teardown_cmd.program_argv("c.yaml", ("status", "--json"), {"DFR_STATE_DIR": "/var/lib/x", "OTHER": "1"})
    assert argv[:7] == ["runuser", "-u", "dfr", "--", "env", "DFR_STATE_DIR=/var/lib/x", "DFR_ACTIVITY=off"]
    assert argv[7] == "DFR_NO_PROMPT=1" and argv[-2:] == ["status", "--json"] and "OTHER=1" not in argv
    facts = teardown_cmd.facts_argv("c.yaml", {})
    assert facts[-4:-1] == ["-m", teardown_cmd.MODULE, "facts"] and facts[-1].endswith("/c.yaml")


# ----------------------------------------------------------------------------- the teardown lock (D4, D9 of batch B)


class Holding:
    """The teardown lock as the host part drives it (``start_hold``'s result): who started it, the
    phases it was told, how often it was ended; ``refused``: the command in progress that refuses
    the teardown (the holder child's first answer)."""

    failed: Optional[ReplicatorError] = None
    noted: Optional[str] = None

    def __init__(self, refused: Optional[operation.InProgress] = None) -> None:
        self.refused = refused
        self.held = refused is None
        self.started: list[tuple[str, str]] = []
        self.phases: list[str] = []
        self.ended = 0

    def __call__(self, config_path: str, environ: Mapping[str, str], by: str) -> Holding:
        self.started.append((config_path, by))
        return self

    def phase(self, text: str) -> None:
        assert not self.ended
        self.phases.append(text)

    def end(self) -> None:
        self.ended += 1


ROLLBACK = operation.InProgress("rollback", command="rollback", by="alice", pid=4242, host="ip-10-0-1-5",
                                session=7, phase="at its questions", since=NOW.replace(minute=9))


def test_a_teardown_that_may_change_something_holds_its_lock_and_says_each_phase(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    for typed, yes in (("teardown\n", False), (None, True)):
        holding = Holding()
        code, out, err = teardown(tmp_path / str(yes), Host(), typed=typed, yes=yes, monkeypatch=monkeypatch,
                                  hold=holding)
        assert code == 0, out + err
        assert holding.started == [(CONFIG, "ssm-user")] and holding.ended == 1
        assert holding.phases == ["saving the final reports", "stopping replication", "dropping _dfr_meta"]
        assert set(holding.phases) <= set(operation.PHASES)


def test_a_rollback_in_progress_refuses_the_teardown_before_its_question(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The refusal form the rollback's and the resync's use (operation.refusal, STYLE rule 31):
    ``…; nothing changed``, its why, the way out by the holder's phase with ``dfr status``, then
    the host part again once it has finished; exit 1, and no ``started`` line (it held nothing)."""
    from dsql_fallback_replicator.cli.output import format_error

    started: list[bool] = []
    monkeypatch.setattr(activity, "started", lambda: started.append(True))
    host, holding = Host(), Holding(refused=ROLLBACK)
    with pytest.raises(ReplicatorError) as caught:
        teardown(tmp_path, host, typed="teardown\n", monkeypatch=monkeypatch, hold=holding)
    err = caught.value
    assert host.calls == [] and holding.ended == 1 and holding.phases == [] and started == []
    assert teardown_cmd.read_record(tmp_path) is None
    assert (err.exit_code, err.kind) == (ExitCode.RUNTIME_ERROR, "refused")
    # format_error's form (section 6): ``refused:`` once, its way out, then the host part again;
    # the why is the full rendering's (the record).
    shown = format_error(err)
    assert " ".join(shown.split()) == (
        "refused: dfr rollback by alice is in progress (since 09:09 UTC, at its questions) "
        "next: [host] it waits for an answer and has changed nothing: ask alice to answer it or press Ctrl-C in "
        "its terminal, or stop pid 4242 on ip-10-0-1-5 once you know it was left there (its lock ends with it); "
        "then see where it stands: dfr status then: [host] once it has finished, take the host part down: "
        "dfr teardown"), shown
    assert rendered_problems(shown, strict_width=True, tolerate=()) == []
    assert ("why: a teardown now would drop _dfr_meta, where the rollback records its freeze"
            in " ".join(format_error(err, verbose=True).split()))
    assert err.what == ("teardown refused: dfr rollback by alice is in progress (since 09:09 UTC, at its "
                        "questions); nothing changed")
    # Another teardown holds the lock: one at a time; a later phase is let finish.
    other = operation.InProgress("teardown", by="bob", pid=9, host="h", phase="stopping replication", since=NOW)
    with pytest.raises(ReplicatorError) as caught:
        teardown(tmp_path, Host(), yes=True, monkeypatch=monkeypatch, hold=Holding(refused=other))
    shown = " ".join(format_error(caught.value, verbose=True).split())
    assert shown.startswith("refused: dfr teardown by bob is in progress (since 09:12 UTC, "
                            "stopping replication)"), shown
    assert "one teardown at a time: bob's holds the teardown lock (pid 9 on h)" in shown
    assert "next: [host] let it finish; see when it ends (it changes nothing): dfr status" in shown
    assert started == []


def test_a_teardown_that_holds_its_lock_writes_its_started_line(tmp_path: Path,
                                                              monkeypatch: pytest.MonkeyPatch) -> None:
    started: list[bool] = []
    monkeypatch.setattr(activity, "started", lambda: started.append(True))
    code, out, err = teardown(tmp_path, Host(), yes=True, monkeypatch=monkeypatch, hold=Holding())
    assert code == 0 and started == [True], out + err


def test_a_preview_takes_no_lock_and_a_fake_runner_starts_no_holder(tmp_path: Path,
                                                                     monkeypatch: pytest.MonkeyPatch) -> None:
    holding = Holding()
    code, _, _ = teardown(tmp_path / "preview", Host(), monkeypatch=monkeypatch, hold=holding)
    assert code == 2 and holding.started == [] and holding.ended == 0
    # Without hold=, only subprocess.run starts the holder child: a test's runner starts none.
    monkeypatch.setattr(teardown_cmd, "start_hold", lambda *a, **k: (_ for _ in ()).throw(AssertionError(a)))
    code, out, err = teardown(tmp_path / "run", Host(), typed="teardown\n", monkeypatch=monkeypatch)
    assert code == 0, out + err


def child(monkeypatch: pytest.MonkeyPatch, server: Server, *, fail: Optional[Exception] = None) -> list[Any]:
    """The holder child's configuration and target: ``server``'s next session (each one it
    opened, in the list returned), or ``fail`` raised by the open."""
    from dsql_fallback_replicator import config, services as services_module

    opened: list[Any] = []

    def open_target(cfg: Any, admin: bool = False) -> Any:
        assert not admin                                # the replicator's role: it writes status_cache
        if fail is not None:
            raise fail
        opened.append(server.session())
        return opened[-1]

    monkeypatch.setattr(teardown_cmd.envfile, "load", lambda environ: None)
    monkeypatch.setattr(config, "load_config", lambda path, environ: clone_config())
    monkeypatch.setattr(services_module, "default_services", lambda cfg: SimpleNamespace(open_target=open_target))
    return opened


def answers(out: io.StringIO) -> list[Any]:
    return [json.loads(line) for line in out.getvalue().splitlines()]


@pytest.mark.parametrize("mysql", [False, True], ids=["postgresql", "mysql"])
def test_the_holder_child_holds_the_lock_and_its_row_until_its_input_ends(monkeypatch: pytest.MonkeyPatch,
                                                                         mysql: bool) -> None:
    server = Server(mysql=mysql)
    opened = child(monkeypatch, server)
    seen: list[Any] = []

    def lines() -> Iterator[str]:
        # Between two lines the child holds the lock, its row written and committed. An earlier
        # version's word ("stopping run") is no phase it writes, as any other (the run words of
        # 2026-12-24: the host part and its child are one installed program).
        for line in ("stopping replication\n", "not a phase\n", "stopping run\n", "dropping _dfr_meta\n"):
            seen.append((dict(server.locks), json.loads(server.rows["in_progress:teardown"])["phase"]))
            yield line

    out = io.StringIO()
    code = teardown_cmd._hold_main(["hold", CONFIG, "--by", "ssm-user", "--pid", "31337"], out=out,
                                   inp=lines())   # type: ignore[arg-type]
    assert code == 0
    [db] = opened
    assert answers(out) == [{"held": True, "session": db.id}] + [{"ok": True}] * 4
    assert seen == [({"teardown": db.id}, "at its question"), ({"teardown": db.id}, "stopping replication"),
                    ({"teardown": db.id}, "stopping replication"), ({"teardown": db.id}, "stopping replication")]
    # At the end of its input: the row taken away, the lock given back, the connection closed.
    assert server.rows == {} and server.locks == {} and db.closed


def test_the_holder_child_names_what_refuses_the_teardown(monkeypatch: pytest.MonkeyPatch) -> None:
    server = Server()
    rollback = server.session()
    assert operation.begin(rollback, "rollback", command="rollback", by="alice", phase="at its questions",
                           pid=4242, host="ip-10-0-1-5", now=NOW) is not None
    child(monkeypatch, server)
    out = io.StringIO()
    assert teardown_cmd._hold_main(["hold", CONFIG], out=out, inp=io.StringIO("stopping replication\n")) == 1
    [answer] = answers(out)
    assert answer["refused"]["kind"] == "rollback" and answer["refused"]["by"] == "alice"
    assert operation.entries([answer["refused"]])[0].who() == "dfr rollback by alice"
    # The teardown's lock given back at once; the rollback's untouched.
    assert server.locks == {"rollback": rollback.id} and list(server.rows) == ["in_progress:rollback"]
    # Another teardown holding the lock: refused, by it.
    server = Server()
    first = server.session()
    assert operation.begin(first, "teardown", command="teardown", by="bob", phase="stopping replication") is not None
    child(monkeypatch, server)
    out = io.StringIO()
    assert teardown_cmd._hold_main(["hold", CONFIG], out=out, inp=io.StringIO()) == 1
    assert answers(out)[0]["refused"]["by"] == "bob" and server.locks == {"teardown": first.id}


def test_the_holder_child_says_why_it_holds_nothing(monkeypatch: pytest.MonkeyPatch,
                                                    crash_directory: Path) -> None:
    """What the host part goes on after (the target out of reach; a store no rollback can run on)
    is told apart from what refuses the teardown (a login refused, a privilege, a bug, which writes
    its crash file)."""
    import psycopg

    from dsql_fallback_replicator.errors import TargetUnavailable

    child(monkeypatch, Server(), fail=TargetUnavailable("the target does not answer", why="timed out"))
    out = io.StringIO()
    assert teardown_cmd._hold_main(["hold", CONFIG], out=out, inp=io.StringIO()) == 1
    assert answers(out) == [{"error": {"what": "the target does not answer", "unreachable": True}}]
    child(monkeypatch, Server(), fail=ReplicatorError("the target refused the login of dfr_run (password=hunter2x)",
                                                      exit_code=3))
    out = io.StringIO()
    assert teardown_cmd._hold_main(["hold", CONFIG], out=out, inp=io.StringIO()) == 3
    [answer] = answers(out)
    assert "hunter2x" not in out.getvalue() and "unreachable" not in answer["error"]
    assert answer["error"]["what"].startswith("the target refused the login of dfr_run (password=")
    # No status_cache (an older store), no _dfr_meta: no rollback runs there either; nothing held.
    for server, why in ((Server(cache=False), "_dfr_meta is at schema version 1"),
                        (Server(version=0, cache=False), "_dfr_meta does not exist")):
        child(monkeypatch, server)
        out = io.StringIO()
        assert teardown_cmd._hold_main(["hold", CONFIG], out=out, inp=io.StringIO()) == 1
        assert answers(out) == [{"absent": why}] and server.locks == {}
    # A privilege the role lacks: an error the host part refuses on, no crash file.
    server = Server(refuse=psycopg.errors.InsufficientPrivilege("permission denied for table status_cache"))
    child(monkeypatch, server)
    out = io.StringIO()
    assert teardown_cmd._hold_main(["hold", CONFIG], out=out, inp=io.StringIO()) == 1
    [answer] = answers(out)
    assert "permission denied for table status_cache" in answer["error"]["what"] and server.locks == {}
    assert "unreachable" not in answer["error"] and not crash_directory.exists()
    # A bug: its crash file, named in detail (STYLE rule 32).
    child(monkeypatch, Server(refuse=KeyError("shard_id")))
    out = io.StringIO()
    assert teardown_cmd._hold_main(["hold", CONFIG], out=out, inp=io.StringIO()) == 1
    [answer] = answers(out)
    [path] = list(crash_directory.iterdir())
    assert answer["error"]["detail"] == f"trace: {path}" and path.name.endswith("-teardown-hold.txt")
    assert answer["error"]["kind"] == "internal"
    out = io.StringIO()
    assert teardown_cmd._hold_main(["hold"], out=out, inp=io.StringIO()) == 2
    assert answers(out)[0]["error"]["what"].startswith("usage: python -m " + teardown_cmd.MODULE + " hold CONFIG")


def test_the_holder_child_s_row_names_the_teardown_as_it_was_typed(monkeypatch: pytest.MonkeyPatch) -> None:
    """The row's command is the activity line's (masked), as the rollback's and the resync's: it
    was the literal ``teardown``, whatever its flags (batch B's review, B-C10)."""
    server = Server()
    child(monkeypatch, server)
    seen: list[str] = []

    def lines() -> Iterator[str]:
        seen.append(json.loads(server.rows["in_progress:teardown"])["command"])
        yield from ()

    out = io.StringIO()
    assert teardown_cmd._hold_main(["hold", CONFIG, "--command", "teardown --yes --delete-clone"], out=out,
                                   inp=lines()) == 0  # type: ignore[arg-type]
    assert seen == ["teardown --yes --delete-clone"]
    # The host part passes it: the words typed, as the activity line writes them.
    monkeypatch.setattr(activity, "words", ["teardown", "--yes", "--delete-clone"])
    argv: list[list[str]] = []

    def popen(words: list[str], **kwargs: Any) -> Any:
        argv.append(words)
        raise OSError(2, "No such file or directory")

    monkeypatch.setattr(teardown_cmd.subprocess, "Popen", popen)
    held = teardown_cmd.start_hold(CONFIG, {}, "ssm-user")
    assert argv[0][-2:] == ["--command", "teardown --yes --delete-clone"]
    assert held.failed is not None and held.failed.what == teardown_cmd.LOCK_NOT_TAKEN


# A holder child as start_hold reads it, on real pipes: its first line, then an "ok" a line.
FAKE_CHILD = """\
import json, sys, time
first = json.loads(sys.argv[1])
if first is None:
    time.sleep(30)
print(json.dumps(first), flush=True)
if first.get("held"):
    for line in sys.stdin:
        with open(sys.argv[2], "a") as f:
            f.write(line)
        print(json.dumps({"ok": True}), flush=True)
    with open(sys.argv[2], "a") as f:
        f.write("end\\n")
"""


def fake_child(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, first: Any) -> Path:
    said = tmp_path / "said"
    monkeypatch.setattr(teardown_cmd, "hold_argv", lambda config_path, environ, by, pid, command=None: [
        sys.executable, "-I", "-c", FAKE_CHILD, json.dumps(first), str(said)])
    return said


def test_start_hold_drives_the_holder_child_on_its_pipes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    said = fake_child(monkeypatch, tmp_path, {"held": True, "session": 7})
    holding = teardown_cmd.start_hold(CONFIG, {}, "ssm-user")
    assert holding.refused is None
    holding.phase("saving the final reports")
    holding.phase("stopping replication")
    holding.end()
    holding.end()                                       # once
    assert said.read_text() == "saving the final reports\nstopping replication\nend\n"
    # A refusal: what refuses it, nothing held.
    fake_child(monkeypatch, tmp_path, {"refused": ROLLBACK.as_json()})
    holding = teardown_cmd.start_hold(CONFIG, {}, "ssm-user")
    assert holding.refused is not None and holding.refused.who() == "dfr rollback by alice"
    holding.phase("stopping replication")               # holds nothing: tells no one
    holding.end()
    # The target out of reach: on without the lock, which a ! step names; no store a rollback could
    # run on: on without a word.
    fake_child(monkeypatch, tmp_path, {"error": {"what": "the target does not answer", "unreachable": True}})
    holding = teardown_cmd.start_hold(CONFIG, {}, "ssm-user")
    assert isinstance(holding, teardown_cmd._NoHold) and holding.noted == "the target does not answer"
    fake_child(monkeypatch, tmp_path, {"absent": "_dfr_meta does not exist"})
    holding = teardown_cmd.start_hold(CONFIG, {}, "ssm-user")
    assert isinstance(holding, teardown_cmd._NoHold) and holding.noted is None
    # Any other error, no answer in time, or a child that died: refused, saying why (it went on
    # without the lock, and without a word: batch B's review, B-R2).
    fake_child(monkeypatch, tmp_path, {"error": {"what": "permission denied for table status_cache"}})
    holding = teardown_cmd.start_hold(CONFIG, {}, "ssm-user")
    assert holding.failed is not None and holding.failed.why == "permission denied for table status_cache"
    assert holding.failed.what == teardown_cmd.LOCK_NOT_TAKEN and holding.failed.exit_code == 1
    monkeypatch.setattr(teardown_cmd, "HOLD_SECONDS", {"start": 0.3, "phase": 0.3, "end": 0.3})
    fake_child(monkeypatch, tmp_path, None)
    holding = teardown_cmd.start_hold(CONFIG, {}, "ssm-user")
    assert holding.failed is not None and holding.failed.why == "its holder said nothing in 0.3s"
    monkeypatch.setattr(teardown_cmd, "hold_argv", lambda *a, **k: [
        sys.executable, "-I", "-c", "import sys; sys.stderr.write('boom password=hunter2x\\n'); sys.exit(1)"])
    holding = teardown_cmd.start_hold(CONFIG, {}, "ssm-user")
    assert holding.failed is not None and holding.failed.why == "its holder stopped: boom password=***"
    # A bug in the child: its crash file, and no rerun (STYLE rule 32).
    trace = "/var/log/dsql-fallback-replicator/crash/20261211-0912-teardown-hold.txt"
    fake_child(monkeypatch, tmp_path, {"error": {"what": "KeyError: 'shard_id'", "detail": f"trace: {trace}",
                                                 "kind": "internal", "note": teardown_cmd.crash.CHILD_NOTE}})
    monkeypatch.setattr(teardown_cmd, "HOLD_SECONDS", {"start": 5.0, "phase": 0.3, "end": 0.3})
    holding = teardown_cmd.start_hold(CONFIG, {}, "ssm-user")
    assert holding.failed is not None and holding.failed.trace == trace
    assert holding.failed.action == teardown_cmd.crash.NOT_AGAIN and holding.failed.kind == "internal"


# The holder child for real (_hold_main): its target a lock_fakes Server whose status_cache is a
# file, so that what is left of it outlives the child. CHILD_SLOW: seconds it waits once its row
# is written, before it says it holds the lock.
HOLD_CHILD = """\
import json, os, sys, time
from pathlib import Path
from types import SimpleNamespace
from dsql_fallback_replicator import config, crash, services
from dsql_fallback_replicator.cli import teardown_cmd
from dsql_fallback_replicator.meta import operation
from tests.unit.lock_fakes import Server

rows = Path(sys.argv[1])
rows.with_name("child.pid").write_text(str(os.getpid()))
crash.DIRECTORY = rows.with_name("crash")


class Rows(dict):
    def __setitem__(self, key, value):
        super().__setitem__(key, value)
        rows.write_text(json.dumps(self))

    def pop(self, key, default=None):
        found = super().pop(key, default)
        rows.write_text(json.dumps(self))
        return found


server = Server()
server.rows = Rows()
begin = operation.begin


def slow(*args, **kwargs):
    holder = begin(*args, **kwargs)
    time.sleep(float(os.environ.get("CHILD_SLOW") or 0))
    return holder


operation.begin = slow
teardown_cmd.envfile.load = lambda environ: None
config.load_config = lambda path, environ: None
services.default_services = lambda cfg: SimpleNamespace(open_target=lambda cfg, admin=False: server.session())
sys.exit(teardown_cmd._main(sys.argv[2:]))
"""

# The host part at its question, as run_teardown holds the lock (its finally ends the holder). A
# SIGHUP or a SIGTERM is its Ctrl-C, as main's Hangups makes it.
HOST_PART = """\
import signal, sys
from pathlib import Path
from dsql_fallback_replicator import crash
from dsql_fallback_replicator.cli import teardown_cmd

rows, child, config_path = sys.argv[1:4]
crash.DIRECTORY = Path(rows).with_name("crash")


def hung_up(signum, frame):
    raise KeyboardInterrupt


signal.signal(signal.SIGHUP, hung_up)
signal.signal(signal.SIGTERM, hung_up)
teardown_cmd.hold_argv = lambda config_path, environ, by, pid, command=None: [
    sys.executable, child, rows, "hold", config_path, "--by", by, "--pid", str(pid)]
holding = teardown_cmd._NoHold()
try:
    print("taking the lock", flush=True)
    holding = teardown_cmd.start_hold(config_path, {}, "ssm-user")
    print("held" if holding.held else "not held", flush=True)
    sys.stdin.readline()
except KeyboardInterrupt:
    pass
finally:
    holding.end()
"""


@contextmanager
def host_part(tmp_path: Path, *, slow: float = 0.0) -> Iterator[tuple[Any, Path]]:
    """The host part and its holder child as real processes, the host part in a process group of
    its own, as sudo's use_pty runs dfr (and a shell a job): the host part, and the file that is
    status_cache. Its pipes closed at the end, and its end waited for."""

    def ctrl_c_at_its_default() -> None:
        # As a person's shell starts dfr, and sudo it: a job in the background of a non-interactive
        # shell (several test runs at once, `… &`) starts pytest with SIGINT ignored, which the host
        # part would keep (as dfr does), so that no Ctrl-C reached it.
        signal.signal(signal.SIGINT, signal.SIG_DFL)

    (tmp_path / "child.py").write_text(HOLD_CHILD)
    (tmp_path / "host.py").write_text(HOST_PART)
    rows = tmp_path / "rows.json"
    root = Path(__file__).resolve().parents[2]
    env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "HOME": str(tmp_path), "CHILD_SLOW": str(slow),
           "PYTHONPATH": os.pathsep.join((str(root / "src"), str(root)))}
    host = subprocess.Popen([sys.executable, str(tmp_path / "host.py"), str(rows), str(tmp_path / "child.py"),
                             CONFIG], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, env=env,
                            start_new_session=True, preexec_fn=ctrl_c_at_its_default)
    with host:
        assert host.stdout is not None and host.stdout.readline() == "taking the lock\n"
        yield host, rows


def left(rows: Path, *, gone: bool = False) -> dict[str, Any]:
    """status_cache as the holder child left it (``gone``: once it is gone, 20 s at most)."""
    pid = int((rows.parent / "child.pid").read_text()) if gone else None
    deadline = time.monotonic() + 20
    while pid is not None and time.monotonic() < deadline:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            break
        time.sleep(0.05)
    try:
        found: dict[str, Any] = json.loads(rows.read_text())
    except (OSError, ValueError):                           # not written yet, or being written
        return {}
    return found


@pytest.mark.parametrize("sig", ["SIGINT", "SIGHUP", "SIGTERM"], ids=["ctrl-c", "hangup", "sigterm"])
def test_the_terminal_s_ctrl_c_or_hangup_never_ends_the_holder_before_its_input(tmp_path: Path, sig: str) -> None:
    """The e2e of 2026-12-24: a tab closed at the teardown's first question, or Ctrl-C there, said
    nothing changed, and dfr and dfr status said for 24 h that the teardown ended without
    finishing. The terminal sends its Ctrl-C to its foreground process group, and sudo's use_pty
    sends every signal it relays to the command's whole group: the holder child was in it, and
    ended before it took its row away. Only the host part gets them now; its holder ends at the end
    of its input, its row taken away."""
    with host_part(tmp_path) as (host, rows):
        assert host.stdout.readline() == "held\n"
        assert set(left(rows)) == {"in_progress:teardown"}
        time.sleep(0.2)                                     # at its question
        os.killpg(host.pid, getattr(signal, sig))
        assert host.wait(timeout=20) == 0
    assert left(rows) == {}


def test_a_ctrl_c_while_the_holder_takes_the_lock_ends_it_too(tmp_path: Path) -> None:
    """A Ctrl-C while the holder child is still taking the lock (a slow target, HOLD_SECONDS
    ["start"] at most): the host part ends without it, and the child, which cannot say it holds
    the lock to a host part gone, takes its row away. In a session of its own alone, it stopped
    there, its row left."""
    with host_part(tmp_path, slow=2.0) as (host, rows):
        deadline = time.monotonic() + 20
        while not left(rows) and time.monotonic() < deadline:
            time.sleep(0.05)
        assert set(left(rows)) == {"in_progress:teardown"}
        os.killpg(host.pid, signal.SIGINT)
        assert host.wait(timeout=20) == 0
    assert left(rows, gone=True) == {}


def test_a_host_part_killed_at_its_question_still_has_its_holder_s_row_taken_away(tmp_path: Path) -> None:
    """SIGKILL of the host part alone: no finally of its own runs, but its holder's input ends."""
    with host_part(tmp_path) as (host, rows):
        assert host.stdout.readline() == "held\n"
        host.kill()
        assert host.wait(timeout=20) == -signal.SIGKILL
    assert left(rows, gone=True) == {}


def test_a_lock_not_taken_refuses_the_teardown_or_says_so(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    host = Host()
    failed = Holding()
    failed.held, failed.failed = False, teardown_cmd._refusal(teardown_cmd.LOCK_NOT_TAKEN, why="x")
    with pytest.raises(ReplicatorError) as caught:
        teardown(tmp_path, host, yes=True, monkeypatch=monkeypatch, hold=failed)
    assert caught.value.what == teardown_cmd.LOCK_NOT_TAKEN and host.calls == [] and failed.ended == 1
    # The target out of reach: a ! step, then the facts say the rest.
    noted = Holding()
    noted.held, noted.noted = False, "the target does not answer"
    code, out, err = teardown(tmp_path / "noted", Host(), yes=True, monkeypatch=monkeypatch, hold=noted)
    assert code == 0, out + err
    # --yes showed no preview: the end's ! row says it, the record why.
    assert out == DONE.replace("taken down\n", "taken down\n"
                               "  ! a rollback started now is not refused: the teardown lock was not taken\n"), out
    assert kept().startswith("! the teardown lock was not taken (the target does not answer): a rollback\n"
                             "started now is not refused\n")
    # In a terminal the preview's ! row says it before the word.
    noted = Holding()
    noted.held, noted.noted = False, "the target does not answer"
    code, out, err = teardown(tmp_path / "asked", Host(), typed="teardown\n", monkeypatch=monkeypatch, hold=noted)
    assert code == 0, out + err
    assert out == PREVIEW.replace("DSQL cluster\n\n", "DSQL cluster\n\n"
                                  "  ! a rollback started now is not refused: the teardown lock was not taken\n\n"
                                  ) + DONE, out


def test_the_holder_child_runs_as_dfr_with_no_activity_line_of_its_own() -> None:
    argv = teardown_cmd.hold_argv("c.yaml", {"DFR_STATE_DIR": "/var/lib/x"}, by="ssm-user", pid=31337)
    assert argv[:7] == ["runuser", "-u", "dfr", "--", "env", "DFR_STATE_DIR=/var/lib/x", "DFR_ACTIVITY=off"]
    assert argv[-8:-5] == ["-m", teardown_cmd.MODULE, "hold"] and argv[-5].endswith("/c.yaml")
    assert argv[-4:] == ["--by", "ssm-user", "--pid", "31337"]
    named = teardown_cmd.hold_argv("c.yaml", {}, by="ssm-user", pid=31337, command="teardown --yes")
    assert named[-6:] == ["--by", "ssm-user", "--pid", "31337", "--command", "teardown --yes"]
