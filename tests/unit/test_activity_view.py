# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``dfr logs --activity`` as G09 of the 2026-12-18 redesign has it: a row a command (folded,
without a teardown's drop child), one outcome word, the default from this fallback's configure
with a dim ``above:`` line where a view reaches past it, and the record in full with --output."""

from __future__ import annotations

import copy
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pytest
import yaml

from dsql_fallback_replicator import activity
from dsql_fallback_replicator.cli import logs_cmd
from dsql_fallback_replicator.cli.main import main
from dsql_fallback_replicator.cli.output import cells

from .conftest import _MINIMAL

NOW = datetime(2026, 12, 18, 6, 0, tzinfo=timezone.utc)      # pinned: never the real clock


@pytest.fixture(autouse=True)
def _defaults(monkeypatch: pytest.MonkeyPatch) -> Any:
    monkeypatch.setattr(logs_cmd, "_utc_now", lambda: NOW)
    yield
    activity.configure(activity.DEFAULT_PATH, None)
    activity._notes.clear()


def _config(tmp_path: Path, rows: list[str]) -> Path:
    log = tmp_path / "log" / "activity.log"
    log.parent.mkdir()
    log.write_text("".join(row + "\n" for row in rows))
    data = copy.deepcopy(_MINIMAL)
    data["observability"] = {"activity_log": str(log)}
    path = tmp_path / "config.yaml"
    path.write_text(yaml.safe_dump(data))
    return path


def _shown(config: Path, capsys: Any, *words: str) -> list[str]:
    assert main([str(config), "logs", "--activity", *words]) == 0
    out = capsys.readouterr().out.splitlines()
    assert all(cells(line) <= 76 for line in out), out
    return out


# Two fallbacks: the first taken down on 12-14 (its start folded, a drop child, a declined try), a
# rehearsal's configure, then this fallback's configure and its commands; a rollback killed while
# it ran (its start, no end).
FALLBACKS = [
    "2026-12-14T01:10:41Z  systemd  run  → exit 0 · 2d 1h · said: stopped (SIGTERM) at the end of a batch",
    "2026-12-14T01:14:00Z  ssm-user  teardown --delete-clone  → started",
    "2026-12-14T01:16:08Z  ssm-user  teardown --delete-clone  → exit 0 · 2.0s · declined at the prompt",
    "2026-12-14T01:16:19Z  ssm-user  teardown --delete-clone  → started",
    "2026-12-14T01:16:30Z  ssm-user  admin state drop --yes  → exit 0 · 1.0s · for dfr teardown · the DSQL canary: "
    "dropped",
    "2026-12-14T01:17:19Z  ssm-user  teardown --delete-clone  → exit 0 · 1m 0s · said: done: the fallback is taken "
    "down",
    f"{activity.OUTPUT_PREFIX}done: the fallback is taken down",
    "2026-12-18T02:39:33Z  ssm-user  install.sh --with-mysql-client  → installed 0.1.0 (commit 2ca892e)",
    "2026-12-18T02:42:19Z  ssm-user  --config rehearsal configure  → exit 0 · 3.0s · said: done: wrote the rehearsal",
    "2026-12-18T02:43:00Z  ssm-user  configure --rehearsal  → exit 0 · 3.0s · said: done: wrote the rehearsal",
    "2026-12-18T02:44:05Z  ssm-user  configure  → exit 0 · 30.0s · said: done: wrote "
    "/etc/dsql-fallback-replicator/config.yaml",
    "2026-12-18T02:45:45Z  root  setup --packed  → exit 0 · 0.2s",
    "2026-12-18T02:51:46Z  ssm-user  status  → exit 3 · 0.6s · said: UNAVAILABLE  not yet: replication has not started",
    "2026-12-18T03:06:13Z  systemd  run  → started",
    "2026-12-18T03:06:14Z  ssm-user  start  → exit 0 · 30.9s · said: done: replication is running",
    f"{activity.OUTPUT_PREFIX}done: replication is running",
    "2026-12-18T03:07:00Z  ssm-user  rollback --apply --reason x  → started",
]


def test_the_default_starts_at_this_fallback_s_configure(tmp_path: Path, capsys: Any) -> None:
    """R-04 of the 2026-12-18 test: the list mixed the fallback taken down on 12-14 with this one.
    Without -n, --since and --until it starts at the configure after a done teardown, and line 1
    says why; --grep alone keeps the stop. run's start stays, a killed command's start reads
    started, setup --packed reads fetched (the host cannot tell how it ran on the admin shell)."""
    config = _config(tmp_path, FALLBACKS)
    assert _shown(config, capsys) == [
        "the 6 commands run since this fallback was configured", "",
        "2026-12-18 UTC",
        "  02:44:05  ssm-user  configure                    done",
        "  02:45:45  root      setup --packed               fetched",
        "  02:51:46  ssm-user  status                       UNAVAILABLE",
        "  03:06:13  systemd   run                          started",
        "  03:06:14  ssm-user  start                        done",
        "  03:07:00  ssm-user  rollback --apply --reason x  started"]
    assert _shown(config, capsys, "--grep", "^teardown") == [
        'no command matching "^teardown" since this fallback was configured']
    # The outcome word is matched too: ^start finds start and the two rows that read started.
    assert _shown(config, capsys, "--grep", "^start")[0] == (
        'the 3 commands matching "^start" since this fallback was configured')
    assert _shown(config, capsys, "--grep", "^start$")[3:] == ["  03:06:14  ssm-user  start  done"]


def test_a_view_that_reaches_past_the_configure_marks_it(tmp_path: Path, capsys: Any) -> None:
    """-n (or --since, --until) crosses the place: one dim line in the row column right before it,
    with the time the earlier fallback was taken down. A started line folds into its end, the drop
    child a teardown ran is left out, install.sh's own line is a row that ended done, and a
    rehearsal's configure (either form) is a row that moves no boundary."""
    config = _config(tmp_path, FALLBACKS)
    assert _shown(config, capsys, "-n", "20") == [
        "the 12 commands run on this host", "",
        "2026-12-14 UTC",
        "  01:10:41  systemd   run                             stopped",
        "  01:16:08  ssm-user  teardown --delete-clone         cancelled",
        "  01:17:19  ssm-user  teardown --delete-clone         done",
        "",
        "2026-12-18 UTC",
        "  02:39:33  ssm-user  install.sh --with-mysql-client  done",
        "  02:42:19  ssm-user  --config rehearsal configure    done",
        "  02:43:00  ssm-user  configure --rehearsal           done",
        "  above: the fallback taken down 2026-12-14 01:17 UTC",
        "  02:44:05  ssm-user  configure                       done",
        "  02:45:45  root      setup --packed                  fetched",
        "  02:51:46  ssm-user  status                          UNAVAILABLE",
        "  03:06:13  systemd   run                             started",
        "  03:06:14  ssm-user  start                           done",
        "  03:07:00  ssm-user  rollback --apply --reason x     started"]
    assert _shown(config, capsys, "--grep", "done", "-n", "3")[3:] == [
        "  02:43:00  ssm-user  configure --rehearsal  done",
        "  above: the fallback taken down 2026-12-14 01:17 UTC",
        "  02:44:05  ssm-user  configure              done",
        "  03:06:14  ssm-user  start                  done"]
    assert _shown(config, capsys, "--since", "2026-12-14 01:16", "--until", "2026-12-14 01:20")[0] == (
        "the 2 commands since 2026-12-14 01:16 UTC until 2026-12-14 01:20 UTC")
    # On a terminal the line is dim, and the outcome painted by its role.
    found = activity.commands(activity.entries(activity.read(activity.Settings(str(tmp_path / "log" /
                                                                                   "activity.log")))))
    painted = logs_cmd.rows(list(enumerate(found)), logs_cmd._above(activity.boundaries(found),
                                                                     list(enumerate(found))), color=True)
    assert any("\x1b[" in line and "above: the fallback taken down" in line for line in painted)
    assert activity.boundary(found) == 6 and len(found) == 12


@pytest.mark.parametrize("rows", [
    # A teardown with no configure after it (or a configuration written by hand): nothing hidden.
    FALLBACKS[:7] + ["2026-12-18T02:51:46Z  ssm-user  status  → exit 3 · 0.6s"],
    # A configure that did not end done (cancelled at its question).
    FALLBACKS[:7] + ["2026-12-18T02:42:19Z  ssm-user  configure  → exit 0 · 3.0s · said: cancelled: nothing written"],
    # Only a rehearsal's configure after it.
    FALLBACKS[:10],
    # A configure with no teardown before it (the first fallback of the host).
    FALLBACKS[7:],
])
def test_no_boundary_unless_a_done_configure_follows_a_done_teardown(rows: list[str], tmp_path: Path,
                                                                     capsys: Any) -> None:
    config = _config(tmp_path, rows)
    out = _shown(config, capsys)
    assert out[0].endswith(" commands run on this host") and not any("above:" in line for line in out)
    assert activity.boundaries(activity.commands(activity.entries(rows))) == []


def test_an_old_record_of_several_lines_is_one_row(tmp_path: Path, capsys: Any) -> None:
    """Before re-test batch 1 (P-14) a command's line breaks went into the file as they were: its
    record is one command, which the view shows (the lines joined with a space) and counts once."""
    config = _config(tmp_path, [
        "2026-12-13T05:00:00Z  ssm-user  shell dsql --write -c INSERT INTO app.t",
        "VALUES (1),",
        "  (2)  → exit 0 · 1.2s",
        "2026-12-13T05:01:00Z  ssm-user  status  → exit 0 · 0.4s"])
    assert _shown(config, capsys) == [
        "the 2 commands run on this host", "", "2026-12-13 UTC",
        "  05:00:00  ssm-user  shell dsql --write -c INSERT INTO app.t VAL...  exit 0",
        "  05:01:00  ssm-user  status                                          exit 0"]
    assert _shown(config, capsys, "-n", "2", "--output")[3:5] == [
        "  05:00:00  ssm-user  shell dsql --write -c INSERT INTO app.t VALUES (1),",
        "                      (2)  exit 0 (1.2s)"]
    assert activity.entries(["a  → b", "    | kept", "not a record"]) == [["a  → b", "    | kept"], ["not a record"]]


def test_a_command_as_the_view_shows_it() -> None:
    """``display``: dfr alone, bash's $'…' word in double quotes with its escapes read, and every run
    of whitespace one space (the file keeps the command as written). dfr alone with its own
    options reads as dfr's (dfr-alone F3: ``--verbose`` alone did not say it was bare dfr's); a
    rehearsal's ``--config`` and a subcommand keep their text."""
    assert activity.display("") == "dfr"
    assert activity.display("shell dsql -c $'SELECT 1\\nFROM t'") == 'shell dsql -c "SELECT 1 FROM t"'
    assert activity.display("shell dsql -c $'it\\'s \\x41'") == "shell dsql -c \"it's A\""
    assert activity.display("status   --verbose") == "status --verbose"
    assert activity.display("--verbose") == "dfr --verbose"
    assert activity.display("--json") == "dfr --json"
    assert activity.display("--set a=b --verbose") == "dfr --set a=b --verbose"
    assert activity.display("--config r --verbose") == "--config r --verbose"
    assert activity.display("status --verbose") == "status --verbose"
    assert activity.display("shell -c 'x") == "shell -c 'x"                 # cannot be split: as it is
    assert activity.display("install.sh --with-mysql-client") == "install.sh --with-mysql-client"
    assert activity.verb("--debug teardown --yes") == ("teardown", ("teardown", "--yes"))
    assert activity.verb("--set a.b=1 setup clone")[0] == "setup"
    assert activity.verb("--config rehearsal configure")[0] is None        # a rehearsal's
    assert activity.verb("")[0] == "dfr" and activity.verb("shell -c 'x")[0] is None


@pytest.mark.parametrize(("row", "word"), [
    # The line 1 a record keeps (said): its lead, or a status word.
    ("start  → exit 0 · 30.9s · said: done: replication is running", "done"),
    ("status  → exit 3 · 0.6s · said: UNAVAILABLE  not yet: replication has not started", "UNAVAILABLE"),
    ("status --wait  → exit 0 · 2m 0s · said: READY  replication is current", "READY"),
    ("check  → exit 1 · 2.0s · said: not yet: 2 checks to clear", "not yet"),
    ("rollback  → exit 0 · 4.0s · said: cancelled: no reason given", "cancelled"),
    ("rollback --dry-run  → exit 0 · 4.0s · said: dry run: the rollback would go ahead", "dry run"),
    ("verify  → exit 3 · 9.4s · said: cannot tell: 1 table could not be compared", "cannot tell"),
    ("teardown  → exit 1 · 47m 40s · said: stopped (Ctrl-C) at the final snapshot · error: interrupted", "stopped"),
    ("init  → exit 1 · 0.4s · said: refused: the target has rows · error: the target has rows", "refused"),
    ("setup clone --packed  → exit 0 · 0.2s · tools 5 · said: fetched", "fetched"),
    ("verify --tables app.t  → exit 1 · 1.2s · said: differs: 1 table, only in rows replication never wrote",
     "differs"),
    # A clean word with an exit other than 0 reads by its exit: an older verify that found a difference,
    # a dry run that would be refused, one without a terminal (G09: ``rollback --dry-run  exit 1``).
    ("verify --tables app.t  → exit 1 · 1.2s · said: done: 1 table differs from DSQL, only in rows replication "
     "never wrote", "exit 1"),
    ("rollback --dry-run  → exit 1 · 0.0s · said: dry run: a rollback now would be refused (5 of 7 tables not "
     "proven equal)", "exit 1"),
    ("teardown  → exit 2 · 0.3s · said: dry run: nothing changed (no terminal to ask in)", "exit 2"),
    # An older record, before line 1 was kept: by its notes and its error.
    ("verify --tables app.t  → exit 0 · 9.1s · declined at the prompt", "cancelled"),
    ("rollback  → exit 0 · 3.0s · previewed", "dry run"),
    ("rollback --dry-run  → exit 1 · 3.0s · previewed", "exit 1"),
    ("teardown  → exit 1 · 2.0s · refused: the stream is still there", "refused"),
    ("teardown  → exit 1 · 9m 0s · stopped at the final snapshot", "stopped"),
    ("teardown  → exit 0 · 9m 0s · host part done", "done"),
    ("configure  → exit 0 · 30.0s · wrote /etc/dsql-fallback-replicator/config.yaml", "done"),
    ("config set a.b=1  → exit 0 · 0.3s · changed config.d/50-x.yaml: a.b", "done"),
    ("config set-password  → exit 0 · 1.0s · set target.password in config.d/90-password.yaml", "done"),
    ("rollback --apply  → exit 1 · 2.0s · error: refused", "refused"),
    ("teardown  → exit 1 · 2.0s · error: teardown refused: the stream is there", "refused"),
    ("teardown  → exit 130 · 9.0s · error: interrupted", "stopped"),
    ("run  → exit 143 · 2d 1h · error: terminated (SIGTERM)", "stopped"),
    ("status  → exit 3 · 0.4s · error: cannot read secret", "error"),
    ("setup --packed  → exit 0 · 0.2s", "fetched"),
    ("setup  → exit 0 · 0.2s", "exit 0"),                    # shown on the host: not fetched
    ("shell dsql -c 'SELECT 1'  → exit 0 · 0.2s", "exit 0"),
    ("status  → exit 1 · 0.4s", "exit 1"),
    ("run  → started", "started"),
    # install.sh's own line (no exit).
    ("install.sh --with-mysql-client  → installed 0.1.0 (commit 2ca892e)", "done"),
    ("install.sh  → upgraded 0.1.0 -> 0.1.1", "done"),
    ("install.sh  → refused: run it as root", "refused"),
    ("install.sh  → stopped at the download", "stopped"),
])
def test_each_record_reads_as_one_outcome_word(row: str, word: str) -> None:
    entry = activity.view_line(f"2026-12-18T03:00:00Z  ssm-user  {row}")
    assert entry is not None and entry.outcome == word, row


@pytest.mark.parametrize("took", ["4s", "1m 5s"])
@pytest.mark.parametrize(("code", "result", "word"), [
    (0, "installed 0.1.0 (7f3e2a1)", "done"),
    (0, "installed 0.1.0 (commit not recorded)", "done"),
    (1, "stopped at the download", "stopped"),
    (130, "stopped (Ctrl-C)", "stopped"),
    (130, "stopped (Ctrl-C) at the packages", "stopped"),
    (1, "refused: older schema 5 < 6", "refused"),
])
def test_install_sh_s_line_with_an_exit_reads_by_its_result(code: int, result: str, word: str, took: str) -> None:
    """install.sh records ``→ exit N · <took> · <result>`` (the form of dfr's own lines): its result
    says how it ended, not its exit (an install read ``exit 0``, a Ctrl-C ``exit 130``), under a
    minute and from a minute on; the result stays its note, and the time its took."""
    for command in ("install.sh --with-mysql-client", "install.sh"):
        entry = activity.view_line(f"2026-12-18T02:39:33Z  ssm-user  {command}  → exit {code} · {took} · {result}")
        assert entry is not None and (entry.command, entry.exit_code, entry.took) == (command, code, took)
        assert entry.notes == (result,) and entry.said is None and entry.outcome == word, result


def test_another_command_s_result_is_not_read_as_install_sh_s() -> None:
    """Only install.sh's line reads by its result: a dfr command that notes ``installed …`` (or a
    Ctrl-C's line with no error) keeps its exit."""
    for row, word in [("status  → exit 0 · 4s · installed 0.1.0 (7f3e2a1)", "exit 0"),
                      ("configure  → exit 130 · 1m 5s · stopped (Ctrl-C)", "exit 130"),
                      ("dfr-install.sh  → exit 0 · 4s · installed 0.1.0 (7f3e2a1)", "exit 0")]:
        entry = activity.view_line(f"2026-12-18T02:39:33Z  ssm-user  {row}")
        assert entry is not None and entry.outcome == word, row


def test_install_sh_s_line_is_a_done_row_as_in_the_walkthrough(tmp_path: Path, capsys: Any) -> None:
    """Walkthrough step 18: ``02:39:33  ssm-user  install.sh --with-mysql-client  done``, and with
    --output the exit, the time and the result under it; a Ctrl-C's line reads stopped."""
    config = _config(tmp_path, [
        "2026-12-18T02:38:46Z  ssm-user  install.sh --with-mysql-client  → exit 130 · 1m 5s · stopped (Ctrl-C) at "
        "the packages",
        "2026-12-18T02:39:33Z  ssm-user  install.sh --with-mysql-client  → exit 0 · 4s · installed 0.1.0 (2ca892e)"])
    assert _shown(config, capsys)[2:] == [
        "2026-12-18 UTC",
        "  02:38:46  ssm-user  install.sh --with-mysql-client  stopped",
        "  02:39:33  ssm-user  install.sh --with-mysql-client  done"]
    assert _shown(config, capsys, "-n", "1", "--output")[3:] == [
        "  02:39:33  ssm-user  install.sh --with-mysql-client  done (exit 0, 4s)",
        "                      installed 0.1.0 (2ca892e)"]


def test_a_watch_ended_by_ctrl_c_is_listed_by_its_last_frame_s_verdict(tmp_path: Path, capsys: Any,
                                                                       monkeypatch: pytest.MonkeyPatch) -> None:
    """Walkthrough step 18, G09-activity-n60: ``03:10:37  ssm-user  status --watch  DEGRADED``. A
    watch ends only with Ctrl-C, at its wait between frames or during a read; the screen says the
    stop and the record's row keeps the last frame's verdict. A watch stopped before its first
    frame, and a wait stopped before it ended (it says its verdict only then), read stopped. Each
    through main(), its record written to the log, then -n 60."""
    import functools

    from dsql_fallback_replicator.cli import prompt, status_cmd

    from .test_status import NOTIFIED, report

    look = report(holds=3, cfg=NOTIFIED)
    line_1 = status_cmd.render(look).splitlines()[0]
    assert line_1.startswith("DEGRADED  ")
    config = _config(tmp_path, [])
    monkeypatch.setenv(activity.BY_ENV, "ssm-user")
    real = status_cmd.run_status

    def ctrl_c(*args: Any, **kwargs: Any) -> Any:
        raise KeyboardInterrupt

    def ran(words: list[str], looks: list[Any], sleep: Any) -> int:
        seen = list(looks)

        def once(*args: Any, **kwargs: Any) -> Any:
            found = seen.pop(0) if len(seen) > 1 else seen[0]
            return found() if callable(found) else found

        monkeypatch.setattr(status_cmd, "_once", once)
        monkeypatch.setattr(status_cmd, "run_status", functools.partial(real, sleep=sleep))
        prompt.reset()
        activity.reset()
        code = main([str(config), *words])
        captured = capsys.readouterr()
        assert captured.err.splitlines()[-1].startswith("stopped (Ctrl-C): "), captured.err
        return code

    assert ran(["status", "--watch", "2"], [look], ctrl_c) == 1              # at the wait between frames
    assert ran(["status", "--watch", "2"], [look, ctrl_c], lambda seconds: None) == 130     # during a read
    assert ran(["status", "--watch", "2"], [ctrl_c], lambda seconds: None) == 130           # before a frame
    assert ran(["status", "--wait"], [look], ctrl_c) == 130
    prompt.reset()
    record = config.with_name("log").joinpath("activity.log").read_text()
    assert record.count(f"said: {line_1}") == 2 and record.count("said: stopped (Ctrl-C): ") == 2
    rows = [line.split()[1:] for line in _shown(config, capsys, "-n", "60") if "status --" in line]
    assert rows == [["ssm-user", "status", "--watch", "2", "DEGRADED"],
                    ["ssm-user", "status", "--watch", "2", "DEGRADED"],
                    ["ssm-user", "status", "--watch", "2", "stopped"],
                    ["ssm-user", "status", "--wait", "stopped"]]


def test_a_said_part_leaves_last_and_setup_lines_as_they_were(tmp_path: Path) -> None:
    """The record's ``said:`` part (line 1) is not a note: run's last line, a setup line's tools N
    and its file read as before, and the said part is the said property."""
    log = tmp_path / "activity.log"
    log.write_text("2026-12-18T02:45:45Z  root  setup clone --packed  → exit 0 · 0.2s · tools 5 · for "
                   "/etc/dsql-fallback-replicator/rehearsal.yaml · said: fetched\n"
                   "2026-12-18T03:06:14Z  ssm-user  start  → exit 0 · 30.9s · said: done: replication is running\n"
                   f"{activity.OUTPUT_PREFIX}done: replication is running\n")
    settings = activity.Settings(str(log))
    found = activity.last("start", settings=settings)
    assert found is not None and found.exit_code == 0 and found.said == "done: replication is running"
    assert found.notes == () and found.took == "30.9s"
    [line] = activity.setup_lines(settings)
    assert (line.form, line.tools, line.config, line.exit_code) == (
        "clone", 5, "/etc/dsql-fallback-replicator/rehearsal.yaml", 0)


def test_an_empty_log_and_one_with_no_match_say_so_in_one_line(tmp_path: Path, capsys: Any) -> None:
    config = _config(tmp_path, [])
    assert main([str(config), "logs", "--activity"]) == 0
    assert capsys.readouterr().out == f"{logs_cmd.NONE_YET}\n" == "no command recorded on this host yet\n"
    config.with_name("log").joinpath("activity.log").write_text(
        "2026-12-18T03:06:14Z  ssm-user  start  → exit 0 · 30.9s\n")
    assert main([str(config), "logs", "--activity", "--since", "2026-12-18 03:19", "--grep",
                 "teardown|state drop"]) == 0
    assert capsys.readouterr().out == 'no command since 2026-12-18 03:19 UTC matching "teardown|state drop"\n'


def test_output_shows_what_a_record_without_a_kept_screen_said(tmp_path: Path, capsys: Any) -> None:
    """A record that kept nothing (a view, a shell, an older record): under its header, at the
    command column, what it said, its notes and its error. One blank line between records."""
    config = _config(tmp_path, [
        "2026-12-18T03:10:00Z  ssm-user  status  → exit 3 · 0.6s · said: UNAVAILABLE  not yet: replication has "
        "not started",
        "2026-12-18T03:11:00Z  ssm-user  teardown  → exit 1 · 2.0s · refused: the stream is still there · error: "
        "the stream is still there"])
    assert _shown(config, capsys, "-n", "2", "--output") == [
        "the 2 commands run on this host, in full", "",
        "2026-12-18 UTC",
        "  03:10:00  ssm-user  status  UNAVAILABLE (exit 3, 0.6s)",
        "                      UNAVAILABLE  not yet: replication has not started",
        "",
        "  03:11:00  ssm-user  teardown  refused (exit 1, 2.0s)",
        "                      refused: the stream is still there",
        "                      error: the stream is still there"]


def test_a_command_that_exited_non_zero_never_reads_as_a_clean_end(tmp_path: Path, capsys: Any) -> None:
    """A verify that found a difference reads ``differs``; one of an earlier version said ``done: …``
    and exited 1, a refused dry run says ``dry run: …`` and exits 1: each is listed by its exit (G09's ``rollback --dry-run  exit 1``), so
    that the list alone never reads like a match or a go-ahead; a dry run that would go ahead
    stays ``dry run``. --output's header has the exit and the time, the line 1 it said under it."""
    config = _config(tmp_path, [
        "2026-12-18T03:10:50Z  ssm-user  verify --tables ecommerce.orders  → exit 1 · 8.0s · said: done: 1 table "
        "differs from DSQL, only in rows replication never wrote",
        f"{activity.OUTPUT_PREFIX}done: 1 table differs from DSQL, only in rows replication never wrote",
        "2026-12-18T03:12:58Z  ssm-user  rollback --dry-run  → exit 1 · 1.4s · said: dry run: a rollback now would "
        "be refused (6 of 7 tables not proven equal)",
        f"{activity.OUTPUT_PREFIX}dry run: a rollback now would be refused (6 of 7 tables not proven equal)",
        "2026-12-18T03:13:30Z  ssm-user  rollback --dry-run  → exit 0 · 1.4s · said: dry run: a rollback now would "
        "go ahead",
        f"{activity.OUTPUT_PREFIX}dry run: a rollback now would go ahead"])
    assert _shown(config, capsys)[2:] == [
        "2026-12-18 UTC",
        "  03:10:50  ssm-user  verify --tables ecommerce.orders  exit 1",
        "  03:12:58  ssm-user  rollback --dry-run                exit 1",
        "  03:13:30  ssm-user  rollback --dry-run                dry run"]
    assert _shown(config, capsys, "-n", "3", "--output")[2:] == [
        "2026-12-18 UTC",
        "  03:10:50  ssm-user  verify --tables ecommerce.orders  exit 1 (8.0s)",
        "",
        "done: 1 table differs from DSQL, only in rows replication never wrote",
        "",
        "  03:12:58  ssm-user  rollback --dry-run  exit 1 (1.4s)",
        "",
        "dry run: a rollback now would be refused (6 of 7 tables not proven equal)",
        "",
        "  03:13:30  ssm-user  rollback --dry-run  dry run (exit 0, 1.4s)",
        "",
        "dry run: a rollback now would go ahead"]
    assert _shown(config, capsys, "--grep", "^exit")[0] == 'the 2 commands matching "^exit"'


def test_a_verify_that_found_a_difference_reads_differs_in_red(tmp_path: Path, capsys: Any) -> None:
    config = _config(tmp_path, [
        "2026-12-18T03:10:50Z  ssm-user  verify --tables ecommerce.orders  → exit 1 · 8.0s · said: differs: 1 table, "
        "only in rows replication never wrote",
        f"{activity.OUTPUT_PREFIX}differs: 1 table, only in rows replication never wrote"])
    assert _shown(config, capsys)[2:] == [
        "2026-12-18 UTC", "  03:10:50  ssm-user  verify --tables ecommerce.orders  differs"]
    assert _shown(config, capsys, "-n", "1", "--output")[2:] == [
        "2026-12-18 UTC",
        "  03:10:50  ssm-user  verify --tables ecommerce.orders",
        "                      differs (exit 1, 8.0s)",
        "",
        "differs: 1 table, only in rows replication never wrote"]
    line = activity.view_line(
        "2026-12-18T03:10:50Z  ssm-user  verify  → exit 1 · 8.0s · said: differs: 1 table, only in rows replication "
        "never wrote")
    assert line is not None
    from dsql_fallback_replicator.cli.output import ROLE_COLORS

    assert logs_cmd._paint(line) == ROLE_COLORS["fail"]


@pytest.mark.parametrize(("words", "said", "command"), [
    (["--since", "1h"], "error: --since 1h is not a time",
     "dfr logs --activity --since today"),
    (["--until", "an hour ago", "--grep", "start"], 'error: --until "an hour ago" is not a time',
     "dfr logs --activity --grep start --until now"),
    (["-n", "5", "--since=-1x"], "error: --since -1x is not a time",
     "dfr logs --activity -n 5 --since today"),
])
def test_a_time_it_cannot_read_gives_the_command_with_one_it_can(tmp_path: Path, capsys: Any, words: list[str],
                                                                 said: str, command: str) -> None:
    config = _config(tmp_path, ["2026-12-18T03:06:14Z  ssm-user  start  → exit 0 · 30.9s"])
    assert main([str(config), "logs", "--activity", *words]) == 2
    captured = capsys.readouterr()
    lines = captured.err.splitlines()
    assert captured.out == "" and lines[0] == said, captured.err
    assert lines[-2:] == ["next: [host] give a time such as today, -1h or 2026-12-03 04:59 UTC:", f"    {command}"]
    assert all(cells(line) <= 76 for line in lines)


def test_a_pattern_it_cannot_read_gives_the_command_with_one_it_can(tmp_path: Path, capsys: Any) -> None:
    """logs F3: --grep's refusal, as a bad time's is: one tagged next: with one command (the typed
    one with a pattern it reads), never an action alone."""
    config = _config(tmp_path, ["2026-12-18T03:06:14Z  ssm-user  start  → exit 0 · 30.9s"])
    assert main([str(config), "logs", "--activity", "--grep", "("]) == 2
    captured = capsys.readouterr()
    lines = captured.err.splitlines()
    assert captured.out == "" and lines[0] == 'error: --grep "(" is not a regular expression', captured.err
    assert lines[-2:] == ["next: [host] give a regular expression, such as 'stopped|refused':",
                          '    dfr logs --activity --grep "stopped|refused"'], captured.err
    assert all(cells(line) <= 76 for line in lines)


def test_a_long_pattern_is_cut_inside_its_quotes(tmp_path: Path, capsys: Any) -> None:
    config = _config(tmp_path, ["2026-12-18T03:06:14Z  ssm-user  start  → exit 0 · 30.9s"])
    pattern = "start|" + "|".join(f"verify --tables app.table_{n}" for n in range(6))
    out = _shown(config, capsys, "--grep", pattern)
    assert out[0].startswith('the 1 command matching "start|verify --tables') and out[0].endswith('..."')
    assert cells(out[0]) <= 76
