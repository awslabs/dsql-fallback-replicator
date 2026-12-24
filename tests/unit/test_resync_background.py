# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Where ``dfr admin resync`` runs (D46, D35, D14, H21, H22).

In a terminal, through the wrapper (as root, with systemd): the preview from a child run as dfr,
the question, then the transient unit, and the command returns at once. ``--yes`` there skips
the question. Without a terminal: the preview and exit 2 (it was 0: the benchmark review of
2026-12-09, rank 10; the child's preview exits so too), or with ``--yes`` the resync in the
foreground, run again as dfr when root. Without systemd, or with ``--foreground``, in this
process. One resync at a time. Every subprocess is a recorded fake: nothing runs.
"""

from __future__ import annotations

import io
import json
import subprocess
from types import SimpleNamespace
from typing import Any, Optional

import pytest

from dsql_fallback_replicator import activity
from dsql_fallback_replicator.cli import admin_tables
from dsql_fallback_replicator.cli.admin_tables import Plan, TablePlan, Words
from dsql_fallback_replicator.cli.output import plain
from dsql_fallback_replicator.cli.report import Report, render_json
from dsql_fallback_replicator.config.model import MappingConfig
from dsql_fallback_replicator.errors import ReplicatorError
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.mapping.derive import derive_mappings
from dsql_fallback_replicator.meta.resync_run import ResyncRun, ResyncState

from .catalog_builders import col, snapshot, table
from .lock_fakes import Server
from .runnable_checks import rendered_problems

PG = "aurora-postgresql"
CONFIG = "/etc/dsql-fallback-replicator/config.yaml"
ENVIRON = {"DFR_STATE_DIR": "/var/lib/dsql-fallback-replicator", "DFR_ENV_FILE": "/etc/dsql-fallback-replicator/env",
           "DFR_WRAPPER": "1", "SUDO_USER": "ssm-user"}
ORDERS = table("app.orders", [col("id", "int8", nullable=False), col("note", "text")], ("id",))
MAPPINGS = derive_mappings(snapshot("dsql", "aurora-dsql", ORDERS), snapshot("target", PG, ORDERS), MappingConfig(), PG)


class Terminal(io.StringIO):
    """A terminal's standard input: what the operator types."""

    def isatty(self) -> bool:
        return True


# The child's preview, --json without --yes, exits as any preview without a terminal does.
PREVIEWED = ExitCode.CONFIG_ERROR


def show(active: str) -> str:
    return f"LoadState=loaded\nActiveState={active}\nSubState={'running' if active == 'active' else 'dead'}\n"


def preview_document(tables: tuple[str, ...] = ("app.orders",)) -> dict[str, Any]:
    plan = Plan([TablePlan(ORDERS, MAPPINGS.tables["app.orders"], None, dsql_count=1_000_004, target_count=10)],
                "r1", False, True, "ssm-user")
    report = admin_tables.preview_report(plan, Words(None), config=CONFIG)
    report.data["tables"] = list(tables)
    report.exit_code = PREVIEWED            # the child's --json preview, without a terminal
    return render_json(report)


class Runner:
    """``subprocess.run`` for systemctl, runuser and systemd-run, recorded."""

    def __init__(self, *, unit: Optional[str] = "inactive", after: str = "active",
                 child: Any = None, child_code: int = PREVIEWED) -> None:
        self.calls: list[list[str]] = []
        self.unit = unit                      # None: no systemd here
        self.after = after
        self.child = preview_document() if child is None else child
        self.child_code = child_code
        self.started = False

    def __call__(self, argv: list[str], **kwargs: Any) -> Any:
        self.calls.append(list(argv))
        if argv[0] == "systemctl":
            if self.unit is None:
                raise FileNotFoundError("systemctl")
            if argv[1] == "reset-failed":
                return SimpleNamespace(returncode=0, stdout="", stderr="")
            return SimpleNamespace(returncode=0, stdout=show(self.after if self.started else self.unit), stderr="")
        if argv[0] == "runuser":
            assert kwargs.get("stdout") == subprocess.PIPE and "stderr" not in kwargs     # its lines show
            return SimpleNamespace(returncode=self.child_code, stdout=json.dumps(self.child), stderr=None)
        if argv[0] == "systemd-run":
            self.started = True
            return SimpleNamespace(returncode=0, stdout="", stderr="")
        raise AssertionError(argv)

    def named(self, program: str) -> list[list[str]]:
        return [c for c in self.calls if c[0] == program]


class Exec:
    def __init__(self) -> None:
        self.argv: Optional[list[str]] = None

    def __call__(self, program: str, argv: list[str]) -> None:
        assert program == argv[0]
        self.argv = argv


@pytest.fixture(autouse=True)
def _notes() -> Any:
    activity._notes.clear()
    yield
    activity._notes.clear()


def resync(*, tables: Optional[str] = None, yes: bool = False, terminal: bool = True, root: bool = True,
           typed: str = "yes\n", runner: Optional[Runner] = None, foreground: bool = False,
           execvp: Optional[Exec] = None, here: Any = None, monkeypatch: Optional[pytest.MonkeyPatch] = None,
           verbose: bool = False, color: bool = False) -> tuple[int, str]:
    out = Terminal() if terminal else io.StringIO()
    stdin = Terminal(typed) if terminal else io.StringIO("")
    if here is not None:
        assert monkeypatch is not None
        monkeypatch.setattr(admin_tables, "_here", here)
    nothing: Any = None
    code = admin_tables.run_snapshot(nothing, nothing, tables=tables, chunk_rows=5000, restart=False,
                                     out=out, yes=yes, stdin=stdin, environ=ENVIRON, euid=lambda: 0 if root else 1000,
                                     runner=runner or Runner(), execvp=execvp or Exec(), foreground=foreground,
                                     config_path=CONFIG, interactive=terminal, verbose=verbose, color=color)
    return code, out.getvalue()


# --------------------------------------------------------------------------- in the background


def test_in_a_terminal_as_root_it_previews_as_dfr_asks_and_starts_the_unit() -> None:
    runner = Runner()
    code, text = resync(runner=runner)
    assert code == ExitCode.OK
    program = admin_tables._program()
    [child] = runner.named("runuser")
    assert child == ["runuser", "-u", "dfr", "--", "env", "DFR_STATE_DIR=/var/lib/dsql-fallback-replicator",
                     "DFR_ENV_FILE=/etc/dsql-fallback-replicator/env", "DFR_WRAPPER=1", "DFR_ACTIVITY=off",
                     "DFR_NO_PROMPT=1", "DFR_BY=ssm-user", *program, CONFIG, "admin", "resync", "--all", "--json"]
    [started] = runner.named("systemd-run")
    assert started == ["systemd-run", "--unit=dsql-fallback-replicator-resync", "--uid=dfr", "--gid=dfr",
                       "--property=EnvironmentFile=-/etc/dsql-fallback-replicator/env",
                       "--setenv=DFR_STATE_DIR=/var/lib/dsql-fallback-replicator", "--setenv=DFR_BY=ssm-user",
                       "--setenv=DFR_NO_PROMPT=1", "--setenv=DFR_RESYNC_UNIT=dsql-fallback-replicator-resync",
                       "--collect", "--quiet", "--", *program, CONFIG, "admin", "resync", "--all", "--yes",
                       "--foreground"]
    # What yes does, in the question, one line (conventions §4); what is happening, in the
    # running: line, the unit's name with --verbose only (CRIT-05); waiting is a command.
    assert text.splitlines() == [
        "resync would replace app.orders with DSQL's rows (about 1,000,004 rows);",
        "replication keeps running",
        "  ! overwrites  every column takes DSQL's value, NULLs included, and the",
        "                target rows DSQL lacks are deleted: only when DSQL holds the",
        "                right data",
        "",
        "Type yes to overwrite app.orders on the target (Enter cancels): "
        "running: app.orders is reloading from DSQL in the background",
        "",                                             # one blank line before next: (R-D)
        "next: [host] wait until every table is compared:",
        "    dfr status --wait"]
    assert rendered_problems(text) == []
    assert activity._notes == ["started in the background (dsql-fallback-replicator-resync)"]


def test_started_is_yellow_under_the_preview_s_look_item_and_green_without_one() -> None:
    """The lead running: is a planned state, bold with no hue (conventions §1), under the
    preview's "! overwrites" and with --yes alike: nothing is green before the resync has done
    anything. The plain text is the same; the "!" row yellow on its whole line (decision C of
    2026-12-20)."""
    code, text = resync(runner=Runner(), color=True)
    assert code == ExitCode.OK and "\x1b[33m! overwrites" in text
    assert "\x1b[1mrunning:\x1b[0m app.orders is reloading" in text and "\x1b[32m" not in text
    assert plain(text) == resync(runner=Runner())[1]
    code, text = resync(runner=Runner(), yes=True, typed="", color=True)
    assert code == ExitCode.OK and text.startswith("\x1b[1mrunning:\x1b[0m app.orders is reloading")
    assert "\x1b[32m" not in text


@pytest.mark.parametrize("typed", ["no\n", "y\n", "\n", ""])
def test_without_the_word_nothing_starts(typed: str) -> None:
    runner = Runner()
    code, text = resync(runner=runner, typed=typed)
    assert code == ExitCode.OK and runner.named("systemd-run") == []
    # The cancel says what it got (the 2026-12-18 skeleton), then the same command to run again.
    got = {"no\n": 'got "no"', "y\n": 'got "y"', "\n": "got an empty line", "": "got no answer"}[typed]
    assert text.splitlines()[-4].endswith(f"cancelled: nothing changed ({got}, not yes)")
    assert text.splitlines()[-3:] == ["", "next: [host] to go ahead after all, run it again:",
                                      "    dfr admin resync --all"]
    assert activity._notes == ["declined at the prompt"]


def test_yes_in_a_terminal_starts_the_unit_without_asking() -> None:
    runner = Runner(child=preview_document(("app.orders", "app.users")))
    code, text = resync(runner=runner, yes=True, tables="app.orders,app.users", typed="")
    assert code == ExitCode.OK and "Type yes" not in text
    assert text.splitlines()[:3] == ["running: 2 tables are reloading from DSQL in the background", "",
                                     "next: [host] wait until every table is compared:"]
    assert runner.named("runuser")[0][-4:] == ["resync", "--tables", "app.orders,app.users", "--json"]
    assert runner.named("systemd-run")[0][-6:] == ["admin", "resync", "--tables", "app.orders,app.users", "--yes",
                                                   "--foreground"]


def test_verbose_and_the_chunk_size_go_to_the_unit() -> None:
    runner = Runner()
    argv = admin_tables.unit_argv(CONFIG, Words("app.t", chunk_rows=700, restart=True), verbose=True)
    assert argv[-8:] == ["--tables", "app.t", "--chunk-rows", "700", "--restart", "--verbose", "--yes",
                         "--foreground"]
    code, _ = resync(runner=runner, verbose=True)
    assert code == ExitCode.OK and "--verbose" in runner.named("systemd-run")[0]


def test_an_active_unit_refuses_a_second_resync_with_dfr_status() -> None:
    runner = Runner(unit="active")
    with pytest.raises(ReplicatorError) as refused:
        resync(runner=runner)
    assert "running already in the background" in refused.value.what
    assert [c.text for c in refused.value.commands] == ["dfr status"]
    assert runner.named("runuser") == [] and runner.named("systemd-run") == []


def test_a_preview_that_refuses_ends_there_with_its_code() -> None:
    """Run's mapping (D42) or a resync of its own: the child printed its error; nothing is asked."""
    error = {"ok": False, "exit_code": 1, "error": {"what": "the replicator still replicates app.orders with an older mapping",
                                                     "why": None, "note": None, "commands": [], "kind": "runtime"}}
    runner = Runner(child=error, child_code=1)
    code, text = resync(runner=runner)
    assert code == 1 and text == "" and runner.named("systemd-run") == []


def test_the_child_s_preview_is_its_report_with_exit_2_or_0() -> None:
    """The child's --json preview exits 2 now, nothing changed (the benchmark review of 2026-12-09,
    rank 10): its document is still the report the question follows; so is one that exited 0."""
    for code in (PREVIEWED, ExitCode.OK):
        runner = Runner(child_code=code)
        done, text = resync(runner=runner)
        assert done == ExitCode.OK and len(runner.named("systemd-run")) == 1, code
        assert "Type yes to overwrite app.orders" in text and "dry run" not in text


def test_an_exit_2_document_that_is_no_preview_ends_there() -> None:
    """A report with exit 2 that is not the dry run's (a refusal as a report): shown, nothing
    asked, its code."""
    refusal = render_json(Report(command="admin resync", config=CONFIG, checks=[],
                                 verdict="resync refused: no table to reload", exit_code=2))
    runner = Runner(child=refusal, child_code=PREVIEWED)
    code, text = resync(runner=runner)
    assert code == PREVIEWED and text.startswith("resync refused: no table to reload")
    assert "Type yes" not in text and runner.named("systemd-run") == []


def test_a_preview_that_gives_no_report_is_an_error_not_silence() -> None:
    runner = Runner(child_code=0)
    runner.child = None
    real = runner.__call__

    def empty(argv: list[str], **kwargs: Any) -> Any:
        done = real(argv, **kwargs)
        return SimpleNamespace(returncode=0, stdout="", stderr=None) if argv[0] == "runuser" else done

    with pytest.raises(ReplicatorError) as failed:
        resync(runner=empty)  # type: ignore[arg-type]
    assert "gave no report" in failed.value.what and [c.text for c in failed.value.commands] == ["dfr logs --errors"]
    assert runner.named("systemd-run") == []


def test_the_started_line_wraps_at_80() -> None:
    runner = Runner(child=preview_document(("app.order_lines",)))
    code, text = resync(runner=runner, yes=True, typed="")
    assert code == ExitCode.OK and all(len(line) <= 80 for line in text.splitlines())
    assert text.splitlines()[:3] == ["running: app.order_lines is reloading from DSQL in the background", "",
                                     "next: [host] wait until every table is compared:"]
    code, text = resync(runner=Runner(child=preview_document(("app.order_lines",))), yes=True, typed="", verbose=True)
    # With --verbose the unit's name, a row of its own.
    assert text.splitlines()[:2] == ["running: app.order_lines is reloading from DSQL in the background",
                                     "  unit  dsql-fallback-replicator-resync"]


def test_a_unit_that_did_not_start_says_where_to_look() -> None:
    runner = Runner(after="failed")
    with pytest.raises(ReplicatorError) as failed:
        resync(runner=runner)
    assert failed.value.what == "the background resync did not start"
    assert [c.text for c in failed.value.commands] == ["dfr logs --errors"]


# --------------------------------------------------------------------------- in this process


def recorded(calls: list[dict[str, Any]], code: int = 0) -> Any:
    def here(cfg: Any, services: Any, words: Words, **kwargs: Any) -> int:
        calls.append({"words": words, **kwargs})
        return code
    return here


def test_without_a_terminal_as_root_it_runs_again_as_dfr(monkeypatch: pytest.MonkeyPatch) -> None:
    """A resync never runs as root; a script waits for the foreground resync's exit code."""
    execvp = Exec()
    calls: list[dict[str, Any]] = []
    resync(terminal=False, yes=True, execvp=execvp, here=recorded(calls), monkeypatch=monkeypatch,
           tables="app.orders")
    assert calls == []
    assert execvp.argv == ["runuser", "-u", "dfr", "--", "env", "DFR_STATE_DIR=/var/lib/dsql-fallback-replicator",
                           "DFR_ENV_FILE=/etc/dsql-fallback-replicator/env", "DFR_WRAPPER=1", "DFR_BY=ssm-user",
                           *admin_tables._program(), CONFIG, "admin", "resync", "--tables", "app.orders", "--yes",
                           "--foreground"]
    # The preview too: as dfr, without --yes.
    resync(terminal=False, execvp=execvp, here=recorded(calls), monkeypatch=monkeypatch)
    assert execvp.argv is not None and "--yes" not in execvp.argv and execvp.argv[-2:] == ["--all", "--foreground"]


def test_without_systemd_a_terminal_resync_runs_here_as_dfr(monkeypatch: pytest.MonkeyPatch) -> None:
    execvp = Exec()
    calls: list[dict[str, Any]] = []
    runner = Runner(unit=None)
    resync(runner=runner, execvp=execvp, here=recorded(calls), monkeypatch=monkeypatch)
    assert execvp.argv is not None and execvp.argv[-1] == "--foreground" and runner.named("systemd-run") == []
    # As dfr (after that, or on a workstation), in this process, in the terminal.
    code, _ = resync(runner=runner, root=False, here=recorded(calls), monkeypatch=monkeypatch)
    assert code == 0 and len(calls) == 1 and calls[0]["terminal"] is True


def test_foreground_runs_here_whatever_the_terminal(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[dict[str, Any]] = []
    runner = Runner()
    resync(runner=runner, root=False, foreground=True, here=recorded(calls), monkeypatch=monkeypatch)
    assert len(calls) == 1 and runner.named("systemd-run") == [] and runner.named("runuser") == []
    # As root with --foreground: as dfr first, still in the foreground.
    execvp = Exec()
    resync(runner=runner, foreground=True, execvp=execvp, here=recorded(calls), monkeypatch=monkeypatch)
    assert execvp.argv is not None and execvp.argv[0] == "runuser" and runner.named("systemd-run") == []


# --------------------------------------------------------------------------- _here: preview, question, one at a time


class Session:
    def __init__(self) -> None:
        # The resync takes its lock and writes its row on it (meta/operation): one server's session.
        self.db = Server().session()
        self.dsql_catalog = snapshot("dsql", "aurora-dsql", ORDERS)
        self.mappings = MAPPINGS
        self.closed = False

    def close(self) -> None:
        self.closed = True


def here_env(monkeypatch: pytest.MonkeyPatch, *, running: bool = False) -> dict[str, Any]:
    seen: dict[str, Any] = {"session": Session(), "resynced": 0}
    monkeypatch.setattr(admin_tables, "open_session", lambda cfg, services, writes: seen["session"])
    run = ResyncRun("r0", "ops", admin_tables.datetime(2026, 12, 3, 8, 0, tzinfo=admin_tables.timezone.utc),
                    ("app.orders",), {}, None, None, None)

    def state(db: Any, *, now: Any, unit_active: Any, own_session: Any = None) -> ResyncState:
        seen["unit_active"] = unit_active
        seen["own_session"] = own_session
        return ResyncState(run if running else None, running, (), None, ())

    monkeypatch.setattr(admin_tables.resync_run, "state", state)
    monkeypatch.setattr(admin_tables, "await_run_mapping", lambda *a, **k: seen.setdefault("mapping", True))
    plan = Plan([TablePlan(ORDERS, MAPPINGS.tables["app.orders"], None, dsql_count=4, target_count=4)], "r1", False,
                True, "ssm-user")
    monkeypatch.setattr(admin_tables, "plan_tables", lambda *a, **k: plan)

    def resynced(*args: Any, **kwargs: Any) -> int:
        seen["resynced"] += 1
        seen["unit"] = kwargs["unit"]
        seen["look"] = kwargs["look"]
        return ExitCode.OK

    monkeypatch.setattr(admin_tables, "_resync", resynced)
    return seen


def here(*, yes: bool = False, terminal: bool = False, typed: str = "", as_json: bool = False,
         environ: Optional[dict[str, str]] = None, runner: Optional[Runner] = None,
         piped: bool = False) -> tuple[int, str]:
    """``_here``: in a terminal (both ends), without one, or ``piped``: standard input a terminal,
    standard output not (``| tee``)."""
    out = Terminal() if terminal else io.StringIO()
    stdin = Terminal(typed) if terminal or piped else io.StringIO(typed)
    nothing: Any = None
    code = admin_tables._here(nothing, nothing, Words("app.orders"), out=out, stdin=stdin, yes=yes,
                              as_json=as_json, verbose=False, terminal=terminal, clock=lambda: 0.0,
                              environ=environ or {}, runner=runner or Runner(unit=None), sleep=lambda s: None,
                              now=lambda: admin_tables.datetime(2026, 12, 3, 9, 0, tzinfo=admin_tables.timezone.utc))
    return code, out.getvalue()


def test_without_a_terminal_the_preview_is_a_dry_run_that_exits_2(monkeypatch: pytest.MonkeyPatch) -> None:
    seen = here_env(monkeypatch)
    code, text = here()
    assert code == PREVIEWED and seen["resynced"] == 0 and seen["mapping"] and seen["session"].closed
    # Line 1 the dry run and why, the preview's verdict under it (the 2026-12-18 skeleton).
    assert text.splitlines() == [
        "dry run: nothing changed (no terminal to ask in)",
        "resync would replace app.orders with DSQL's rows (about 4 rows);",
        "replication keeps running",
        "  ! overwrites  every column takes DSQL's value, NULLs included, and the",
        "                target rows DSQL lacks are deleted: only when DSQL holds the",
        "                right data",
        "",
        "next: [host] overwrite app.orders on the target:",        # the offer alone (G06)
        "    dfr admin resync --tables app.orders --yes"]
    assert rendered_problems(text) == []
    # With --yes: the resync, here.
    assert here(yes=True)[0] == ExitCode.OK and seen["resynced"] == 1 and seen["unit"] is None


def test_a_pipe_on_a_terminal_s_output_says_why_and_names_the_command_that_asks(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """``dfr admin resync --tables app.orders | tee``: D35 keeps asking only with both ends a
    terminal; the preview says why, then the command without --yes (the benchmark review of
    2026-12-09, rank 10); the confirmed one is the full rendering's (one next:)."""
    seen = here_env(monkeypatch)
    code, text = here(piped=True)
    assert code == PREVIEWED and seen["resynced"] == 0
    assert text.splitlines()[:3] == [
        "dry run: nothing changed (stdout is a pipe, not a terminal)",
        "resync would replace app.orders with DSQL's rows (about 4 rows);", "replication keeps running"]
    assert text.split("\n\n", 1)[1] == (
        "next: [host] run it without the pipe to be asked:\n"
        "    dfr admin resync --tables app.orders\n")
    assert rendered_problems(text) == []


def test_in_a_terminal_here_it_asks_first(monkeypatch: pytest.MonkeyPatch) -> None:
    seen = here_env(monkeypatch)
    code, text = here(terminal=True, typed="yes\n")
    assert code == ExitCode.OK and seen["resynced"] == 1
    # Its preview showed "! overwrites": the result's ok word takes the look hue (V2-02); --yes
    # shows no preview.
    assert seen["look"] is True
    assert "Type yes to overwrite app.orders on the target (Enter cancels): " in text and "next:" not in text
    code, text = here(terminal=True, typed="Yes\n")
    assert code == ExitCode.OK and seen["resynced"] == 1
    assert text.endswith('cancelled: nothing changed (got "Yes", not yes)\n\n'
                         "next: [host] to go ahead after all, run it again:\n"
                         "    dfr admin resync --tables app.orders\n")
    here(yes=True)
    assert seen["resynced"] == 2 and seen["look"] is False


def test_the_json_preview_is_the_childs_document(monkeypatch: pytest.MonkeyPatch) -> None:
    here_env(monkeypatch)
    code, text = here(as_json=True)
    document = json.loads(text)
    assert code == PREVIEWED and document["command"] == "admin resync" and document["data"]["dry_run"] is True
    assert document["exit_code"] == PREVIEWED and document["ok"] is False
    assert document["data"]["estimates"] == {"app.orders": 4}
    # The preview's next: carries its confirmation on purpose (S4), and the document keeps the mark.
    assert document["next"]["commands"] == [{"text": "dfr admin resync --tables app.orders --yes", "where": "host",
                                             "confirmed": True}]


def test_a_running_resync_refuses_a_second_one(monkeypatch: pytest.MonkeyPatch) -> None:
    seen = here_env(monkeypatch, running=True)
    with pytest.raises(ReplicatorError) as refused:
        here(yes=True)
    assert refused.value.what == "a resync is running already (started 2026-12-03 08:00 UTC by ops)"
    assert [c.text for c in refused.value.commands] == ["dfr status"] and seen["resynced"] == 0
    assert seen["session"].closed


def test_the_units_state_decides_running_except_inside_the_unit(monkeypatch: pytest.MonkeyPatch) -> None:
    seen = here_env(monkeypatch)
    here(yes=True, runner=Runner(unit="active"))
    assert seen["unit_active"] is True and seen["unit"] is None
    here(yes=True, runner=Runner(unit="inactive"))
    assert seen["unit_active"] is False
    here(yes=True, runner=Runner(unit=None))
    assert seen["unit_active"] is None
    # The background unit itself: its own unit is active, and it is this process, so an earlier
    # resync recorded with the unit (killed, no end) is not running; the new record names the unit.
    here(yes=True, runner=Runner(unit="active"), environ={admin_tables.UNIT_ENV: admin_tables.RESYNC_UNIT})
    assert seen["unit_active"] is False and seen["unit"] == "dsql-fallback-replicator-resync"


def test_inside_the_unit_a_killed_background_resync_does_not_refuse_the_new_one() -> None:
    """A background resync killed a minute ago (systemctl stop) left a record with no end; the
    parent saw the unit inactive and started it again: the unit must not refuse itself."""
    from datetime import datetime, timedelta, timezone

    from dsql_fallback_replicator.meta import resync_run

    now = datetime(2026, 12, 3, 9, 0, tzinfo=timezone.utc)
    killed = ResyncRun("r0", "ops", now - timedelta(minutes=1), ("app.orders",), {}, admin_tables.RESYNC_UNIT,
                       None, None)
    foreground = ResyncRun("r0", "ops", now - timedelta(minutes=1), ("app.orders",), {}, None, None, None)

    class Db:
        def rollback(self) -> None:
            pass

    for run, refused in ((killed, False), (foreground, True)):
        original = resync_run.current, resync_run.snapshot_progress.all_progress
        resync_run.current = lambda db, run=run: run  # type: ignore[assignment]
        resync_run.snapshot_progress.all_progress = lambda db: []  # type: ignore[assignment]
        try:
            if refused:
                with pytest.raises(ReplicatorError):
                    admin_tables._refuse_if_running(Db(), now=now, unit_active=False)  # type: ignore[arg-type]
            else:
                admin_tables._refuse_if_running(Db(), now=now, unit_active=False)  # type: ignore[arg-type]
        finally:
            resync_run.current, resync_run.snapshot_progress.all_progress = original


def test_a_unit_gone_at_once_is_not_called_started() -> None:
    """--collect removes a unit that ended at once, and one that did not start reads the same."""
    runner = Runner(after="inactive")
    runner_show = runner.__call__

    def gone(argv: list[str], **kwargs: Any) -> Any:
        done = runner_show(argv, **kwargs)
        if argv[0] == "systemctl" and runner.started:
            return SimpleNamespace(returncode=0, stdout="LoadState=not-found\nActiveState=inactive\n", stderr="")
        return done

    with pytest.raises(ReplicatorError) as failed:
        resync(runner=gone)  # type: ignore[arg-type]
    assert failed.value.what == "the background resync is not running: it ended already, or it did not start"
    assert [c.text for c in failed.value.commands] == ["dfr status --verbose", "dfr logs --errors"]


# --------------------------------------------------------------------------- the resync lock (D4, D5 of batch B)


def test_the_resync_holds_its_lock_from_before_its_question(monkeypatch: pytest.MonkeyPatch) -> None:
    seen = here_env(monkeypatch)
    db = seen["session"].db
    held: list[Any] = []
    monkeypatch.setattr(admin_tables, "_resync", lambda *a, **k: held.append(
        (k["holder"].session, dict(db.server.locks), json.loads(db.server.rows["in_progress:resync"]))) or 0)
    code, _ = here(terminal=True, typed="yes\n", environ={"SUDO_USER": "ssm-user"})
    assert code == ExitCode.OK
    [(session, locks, row)] = held
    assert session == db.id and locks == {"resync": db.id}
    assert row["phase"] == "at its question" and row["by"] == "ssm-user" and row["kind"] == "resync"
    # Its own session's lock is not another resync running (D3): the state is told whose it is.
    assert seen["own_session"] == db.id
    # Given back at the end, its row taken away.
    assert db.server.locks == {} and db.server.rows == {}


def test_a_preview_takes_no_lock(monkeypatch: pytest.MonkeyPatch) -> None:
    seen = here_env(monkeypatch)
    assert here()[0] == PREVIEWED
    db = seen["session"].db
    assert not [sql for sql in db.sql if "pg_try_advisory_lock" in sql] and seen["own_session"] is None


@pytest.mark.parametrize("kind,why", [
    ("rollback", "a resync now would change tables the rollback is about to freeze"),
    ("teardown", "the teardown drops _dfr_meta, where the resync records its progress")])
def test_a_rollback_or_a_teardown_in_progress_refuses_the_resync(monkeypatch: pytest.MonkeyPatch, kind: str,
                                                                 why: str) -> None:
    from dsql_fallback_replicator.meta import operation

    seen = here_env(monkeypatch)
    server = seen["session"].db.server
    other = server.session()
    assert operation.begin(other, kind, command=kind, by="bob", phase="at its questions") is not None
    for options in ({"yes": True}, {"terminal": True, "typed": "yes\n"}, {}):        # the preview too
        with pytest.raises(ReplicatorError) as refused:
            here(**options)  # type: ignore[arg-type]
        error = refused.value
        assert error.exit_code == 1 and error.why == why
        assert error.what.startswith(f"resync refused: dfr {kind} by bob is in progress (since ")
        assert error.what.endswith("at its questions); nothing changed")
        assert [c.text for c in error.commands] == ["dfr status"]
        assert seen["resynced"] == 0 and server.locks == {kind: other.id}


def test_another_resync_s_lock_refuses_this_one_with_where_it_runs(monkeypatch: pytest.MonkeyPatch) -> None:
    from dsql_fallback_replicator.meta import operation

    seen = here_env(monkeypatch)
    server = seen["session"].db.server
    started = admin_tables.datetime(2026, 12, 3, 8, 55, tzinfo=admin_tables.timezone.utc)   # 5 min before now()
    assert operation.begin(server.session(), "resync", command="admin resync --all", by="bob", phase="reloading",
                           pid=4242, host="ip-10-0-1-5", now=started) is not None
    with pytest.raises(ReplicatorError) as refused:
        here(yes=True)
    assert refused.value.what == ("a resync is running already (started 08:55 UTC by bob, reloading, pid 4242 on "
                                  "ip-10-0-1-5)")
    assert seen["resynced"] == 0


def test_a_rollback_begun_during_the_question_refuses_the_reload(monkeypatch: pytest.MonkeyPatch) -> None:
    """Right before the run is recorded (D4): nothing written yet, nothing reloaded."""
    from dsql_fallback_replicator.meta import operation

    server = Server()
    db = server.session()
    assert operation.begin(server.session(), "rollback", command="rollback", by="bob",
                           phase="at its questions") is not None
    monkeypatch.setattr(admin_tables.resync_run, "begin", lambda *a, **k: pytest.fail("recorded"))
    nothing: Any = None
    with pytest.raises(ReplicatorError) as refused:
        admin_tables._resync(SimpleNamespace(cfg=nothing, db=db), nothing, nothing, nothing, out=io.StringIO(),
                             as_json=False, verbose=False, terminal=True, clock=lambda: 0.0, sleep=lambda s: None,
                             by="ssm-user", config="", unit=None)
    assert refused.value.what.startswith("resync refused: dfr rollback by bob is in progress")
    assert not [sql for sql in db.sql if sql.startswith("INSERT")]
