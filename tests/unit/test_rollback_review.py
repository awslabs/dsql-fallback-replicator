# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The rollback screens the 2026-12-07 output review changed, each with the finding it answers:
the live line while the checks run (F6), a reason that is still the placeholder (F3), the
refusal's two ways on (F3), the done screen's two groups (F20) and the commands to review the
records left (F12), who froze it (F24), and what to do after a finished rollback while run's
unit still starts at boot (F16)."""

from __future__ import annotations

import io
import itertools
import json
import sys
import time
from types import SimpleNamespace
from typing import Any

import pytest

from dsql_fallback_replicator import activity
from dsql_fallback_replicator.cli import cutback_cmd
from dsql_fallback_replicator.cli.cutback_cmd import CutbackOptions, run_cutback
from dsql_fallback_replicator.cli.live_line import CLEAR, MARK, LiveLine, took
from dsql_fallback_replicator.cli.output import cells, copy_marker
from dsql_fallback_replicator.errors import ConfigError

from .test_cutback_output import (FakeDb, Scenario, at, completed, config, cutback, dsql_down, flat, install,
                                  logged, problems, services, FROZEN_AT)


class Tty(io.StringIO):
    """A terminal's stderr: what the live line paints."""

    def isatty(self) -> bool:
        return True


def run(monkeypatch: pytest.MonkeyPatch, s: Scenario, mode: str = "dry-run", *, err: io.StringIO,
        as_json: bool = False, **options: Any) -> tuple[int, str]:
    """``run_cutback`` as ``cutback`` runs it, with ``err`` as its stderr."""
    install(monkeypatch, s)
    monkeypatch.setenv("DFR_BY", "ssm-user")
    db = FakeDb(True)
    found = services()
    found.open_target = lambda cfg, admin=False: db
    out = io.StringIO()
    ticks = itertools.chain([0.0], itertools.repeat(4.0))
    code = run_cutback(config(), found, config_label="/etc/dsql-fallback-replicator/config.yaml", out=out,
                       as_json=as_json, options=CutbackOptions(mode=mode, **options),  # type: ignore[arg-type]
                       clock=lambda: next(ticks), stdin=io.StringIO(), err=err)
    return code, out.getvalue()


# --------------------------------------------------------------------------- the live line (F6)


def test_the_live_line_is_painted_on_a_terminal_and_erased() -> None:
    err = Tty()
    clock = iter([0.0, 0.0, 5.0, 75.0, 80.0])      # made, entered, two paints, cleared
    with LiveLine(err, ticks=lambda: next(clock), every=3600.0) as live:
        live.say("checking replication")
        live.say("scanning 3 foreign keys for orphan rows")
    assert err.getvalue() == (f"{CLEAR}  {MARK} checking replication, 5s"
                              f"{CLEAR}  {MARK} scanning 3 foreign keys for orphan rows, 1m 15s{CLEAR}")
    assert live.elapsed == 80.0


def test_without_a_terminal_the_live_line_prints_nothing() -> None:
    err = io.StringIO()
    with LiveLine(err, "saving the final status") as live:
        live.say("saving the final trust report")
    assert err.getvalue() == "" and live.elapsed >= 0


def test_the_live_line_paints_the_terminal_and_never_the_activity_log(monkeypatch: pytest.MonkeyPatch) -> None:
    """activity_log_verbose wraps stderr in a Tee that says isatty() of its terminal: each repaint
    went into the log, one line a second (the review of the K6 patch). The terminal still gets it."""
    out, err = Tty(), Tty()
    monkeypatch.setattr(sys, "stdout", out)
    monkeypatch.setattr(sys, "stderr", err)
    capture = activity.Capture()
    capture.start()
    try:
        assert isinstance(sys.stderr, activity.Tee)
        with LiveLine(sys.stderr, "x", every=0.01):
            time.sleep(0.05)
    finally:
        kept = activity.output_lines(capture.stop())
    assert MARK not in kept and CLEAR not in kept
    assert f"{CLEAR}  {MARK} x, " in err.getvalue() and err.getvalue().endswith(CLEAR)


def test_a_long_live_line_is_cut_to_the_screen_and_a_short_step_says_no_time() -> None:
    line = LiveLine(Tty(), "x" * 200, ticks=lambda: 0.0).text()
    # Measured in terminal cells (batch B's review, B-UX-10): "…" takes 2 on an ambiguous-wide one;
    # with room for its time at its widest in its minute (the retest guide check of 2026-12-21).
    assert cells(line.replace(", 0s", ", 59s")) == 76 and line.endswith("…, 0s")
    assert (took(9.9), took(10.0), took(102.0)) == ("", " (10s)", " (1m 42s)")


def test_the_rollback_checks_say_each_phase_on_a_terminal_and_the_screen_is_unchanged(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """Minutes of silence in an incident looked like a hung terminal: each phase on stderr's live
    line, erased before the screen, which is the one a pipe gets (G10-04). The phases before the
    word only read: they say they are safe to Ctrl-C; the two after it never do, and count
    themselves on the one line (decision A of 2026-12-20: n fixed when the apply starts, one clock);
    a frozen target only finishes, one step, no count."""
    err = Tty()
    code, text = run(monkeypatch, Scenario(), err=err)
    _, piped = cutback(monkeypatch, Scenario())
    assert code == 0 and text == piped
    painted = err.getvalue()
    for phase in ("checking replication", "reading the sequences and triggers"):
        assert f"{CLEAR}  {MARK} {phase}, 0s · safe to Ctrl-C" in painted, phase
    for gone in ("reading the replication state", "planning", "trust report", "foreign keys"):  # none to scan
        assert gone not in painted, gone
    assert " done)" not in painted              # the checks before the word are not counted
    assert painted.endswith(CLEAR)
    err = Tty()
    run(monkeypatch, Scenario(), "apply", err=err)
    after = err.getvalue().split("reading the sequences and triggers, 0s · safe to Ctrl-C", 1)[1]
    for phase in ("checking replication once more, before the freeze (0 of 2 done)",
                  "freezing replication, then the sequences and triggers (1 of 2 done)"):
        assert f"{CLEAR}  {MARK} {phase}, 0s{CLEAR}" in after, phase
    assert "safe to Ctrl-C" not in after
    err = Tty()
    run(monkeypatch, Scenario(frozen=True), "apply", err=err)
    assert f"{CLEAR}  {MARK} freezing replication, then the sequences and triggers, 0s{CLEAR}" in err.getvalue()
    assert " done)" not in err.getvalue() and "once more" not in err.getvalue()
    # Minutes into a lock wait the long words give way to their short form, the count and the
    # time whole.
    now = [0.0]
    steps = cutback_cmd.Steps(2, done=1, ticks=lambda: now[0])
    live = LiveLine(Tty(), ("freezing replication, then the sequences and triggers",
                            "freezing, then the sequences and triggers"), ticks=lambda: now[0], steps=steps)
    now[0] = 760.0
    assert live.text() == "  ◌ freezing, then the sequences and triggers (1 of 2 done), 12m 40s"


def test_rollback_verify_s_live_line_gives_the_compare_s_time_and_its_estimate(monkeypatch: pytest.MonkeyPatch) -> None:
    """G10-04 (F10): ``comparing every table with DSQL, 2m 10s of about 7m · safe to Ctrl-C`` when
    the target's statistics give an estimate (6m 12s, rounded up to whole minutes: the retest guide
    check of 2026-12-21), within 76 cells; the time is the compare's; past the estimate (6m 12s,
    not the 7m it says), the time alone. Without a terminal the statistics are not read."""
    from dsql_fallback_replicator.cli import verify_cmd
    from dsql_fallback_replicator.mapping.model import Classification

    from .test_cutback_output import mapping

    monkeypatch.setattr(verify_cmd, "estimate", lambda db, tables, **kw: (2_100_000, 372.0))

    def compared(cfg: Any, services: Any, *, tables: Any, out: Any, **kwargs: Any) -> int:
        out.write(json.dumps({"tables": [{"table": k, "ok": True} for k in sorted(Scenario().entries)]}))
        return 0

    monkeypatch.setattr(verify_cmd, "run_verify", compared)
    err = Tty()
    code, _ = run(monkeypatch, Scenario(), err=err, verify=True)
    assert code == 0
    painted = err.getvalue()
    assert f"{CLEAR}  {MARK} comparing every table with DSQL, 0s of about 7m · safe to Ctrl-C" in painted
    # The phase after it says itself again, without the compare's estimate.
    after = painted.split("of about 7m · safe to Ctrl-C", 1)[1]
    assert f"{CLEAR}  {MARK} reading the sequences and triggers, " in after and "of about" not in after
    now = [0.0]
    live = LiveLine(Tty(), ticks=lambda: now[0], enabled=True)
    mappings = SimpleNamespace(tables={"app.orders": mapping("app.orders", Classification.OK)})
    cutback_cmd._comparing(config(), FakeDb(True), mappings, live)
    now[0] = 130.0
    assert live.text() == "  ◌ comparing every table with DSQL, 2m 10s of about 7m · safe to Ctrl-C"
    assert cells(live.text()) <= 76
    now[0] = 400.0
    assert live.text() == "  ◌ comparing every table with DSQL, 6m 40s · safe to Ctrl-C"
    monkeypatch.setattr(verify_cmd, "estimate", lambda db, tables, **kw: pytest.fail("read without a terminal"))
    quiet = LiveLine(io.StringIO(), enabled=False)
    cutback_cmd._comparing(config(), FakeDb(True), mappings, quiet)
    assert quiet.form is None and quiet.what == "comparing every table with DSQL"


def test_json_and_a_pipe_get_no_live_line(monkeypatch: pytest.MonkeyPatch) -> None:
    err = Tty()
    run(monkeypatch, Scenario(), err=err, as_json=True)
    assert err.getvalue() == ""
    piped = io.StringIO()
    run(monkeypatch, Scenario(), err=piped)
    assert piped.getvalue() == ""


# --------------------------------------------------------------------------- the reason and the refusal (F3)


def test_a_reason_still_the_placeholder_is_refused_before_anything_is_read(monkeypatch: pytest.MonkeyPatch) -> None:
    s = Scenario()
    with pytest.raises(ConfigError) as refused:
        cutback(monkeypatch, s, "apply", force=True, reason=cutback_cmd.REASON_PLACEHOLDER)
    assert str(refused.value) == "rollback --apply --reason still holds the placeholder <why you roll back>"
    assert refused.value.action == "say why in its place, for the record kept with it"
    assert (s.freezes, s.recorded, s.applies) == (0, [], [])
    assert cutback(monkeypatch, Scenario(), "apply", force=True, reason="DSQL incident INC-1")[0] == 0


def test_a_refusal_offers_to_check_again_first_then_to_accept_on_purpose(monkeypatch: pytest.MonkeyPatch) -> None:
    """The one confirmed --force command was the only way on: checking again is first, the
    forced one after ``Or,`` with what it accepts (``ledger`` says it the same way). This
    refusal is a script's (no terminal, --json, --yes: --apply asked nothing): its forced line
    carries --yes and is confirmed, so it rolls back without asking wherever it runs, as the
    --json document's ``confirmed: true`` always said (A-S1 of batch A's review). In a terminal's
    flow it is a person's line, which asks: test_rollback_terminal. On the screen (G10): the ✗
    rows and one next:, the first row's step; the forced line is in the full rendering (the log)."""
    code, text = cutback(monkeypatch, problems(), "apply", reason="DSQL incident INC-1")
    assert code == 1
    assert text.startswith("refused: 15 checks fail, and --force was not given\n"
                           "  ✗ 1 table is not verified yet (verification is running)\n")
    assert len([line for line in text.splitlines() if line.startswith("  ✗ ")]) == 15
    assert text.endswith("next: [host] wait until every table is compared:\n    dfr status --wait\n")
    assert "Or," not in text and "More:" not in text and "--force" not in text.split("\n", 1)[1]
    _, full = cutback(monkeypatch, problems(), "apply", reason="DSQL incident INC-1", verbose=True)
    assert ("\n\nOr, accept all 16 on purpose, confirmed:\n"
            '    dfr rollback --apply --yes --force --reason "DSQL incident INC-1"\n\n') in full
    _, raw = cutback(monkeypatch, problems(), "apply", reason="DSQL incident INC-1", as_json=True)
    document = json.loads(raw)
    # The document names both ways on, the forced one last: it had lost the second (S1).
    assert document["next"]["note"] == "fix the items above, then check again; or accept all 16 on purpose"
    assert [(c["text"], c.get("confirmed", False)) for c in document["next"]["commands"]] == [
        ("dfr rollback --dry-run", False),
        ('dfr rollback --apply --yes --force --reason "DSQL incident INC-1"', True)]
    _, one = cutback(monkeypatch, Scenario(dlq=(1, 1)), "apply", verbose=True)
    assert "Or, accept it on purpose, confirmed:\n" \
           '    dfr rollback --apply --yes --force --reason "<why you roll back>"\n' in one


def test_the_json_refusal_s_next_keeps_base_s_keys_and_confirmed_mark(monkeypatch: pytest.MonkeyPatch) -> None:
    """A-S1 of batch A's review: the --json document of a refused --apply had lost the forced
    command's ``confirmed`` key (3c86c1e gave ``{text, where, confirmed: true}``). Its keys and
    mark are back, the text with the --yes a script's line now needs (--apply asks in a
    terminal): the base's command with ``--yes`` after ``--apply``."""
    writing = Scenario(quiet=(4.0, 4.0))        # the application still writes: a check --force accepts
    _, raw = cutback(monkeypatch, writing, "apply", as_json=True, reason="DSQL incident INC-1")
    following = json.loads(raw)["next"]
    base = {"text": 'dfr rollback --apply --force --reason "DSQL incident INC-1"', "where": "host", "confirmed": True}
    assert sorted(following) == ["commands", "note"] and len(following["commands"]) == 2
    forced = following["commands"][1]
    assert sorted(forced) == sorted(base) and forced["where"] == base["where"] and forced["confirmed"] is True
    assert forced["text"] == base["text"].replace("--apply", "--apply --yes")

# --------------------------------------------------------------------------- the done screen (F12, F20, F24)


def test_the_done_screen_puts_what_needs_action_first_and_the_accepted_checks_below(
        monkeypatch: pytest.MonkeyPatch) -> None:
    code, screen = cutback(monkeypatch, problems(), "apply", force=True)
    assert code == 0
    # The screen (G10-06, G10-08): what force accepted, then what needs action, in words.
    rows = [line for line in screen.splitlines() if line.startswith("  ")]
    assert rows[0] == "  ✗ accepted with force: 15 failing checks"
    assert all(row.startswith("  ! before ") for row in rows[1:-1]) and "→" not in screen
    _, text = cutback(monkeypatch, problems(), "apply", force=True, verbose=True)
    # The full rendering (the log) keeps the two groups and the commands.
    head, accepted = text.split("accepted with --force (recorded with the rollback):\n", 1)
    # Before the application writes: the target, the records to review, the settings, the triggers.
    for label in ("! target", "! holds", "! dead letters", "! transactions", "! settings", "! triggers"):
        assert f"  {label} " in head, label
    # Each records kind with the screen that shows its records (F12): one block to copy (R-A).
    assert "→ review them before the application writes:\n" \
           f"{copy_marker(3, indent=2)}\n" \
           "    dfr status --verbose\n    dfr admin dlq\n    dfr admin transactions\n" \
           f"{copy_marker(None, indent=2)}\n" in head
    # The accepted checks with nothing left to do: one per item, no remedy, no suffix (F20).
    rest = accepted.split("\ndone:\n", 1)[0]
    assert not [line for line in rest.splitlines() if line.lstrip().startswith("→")]
    assert "(accepted with --force)" not in rest
    accepted, noted = rest.split("noted, nothing to do:\n", 1)
    assert [line.split()[1] for line in accepted.splitlines() if line.startswith("  ! ")] == [
        "tables", "columns", "tables", "orphans", "orphans", "orphans", "verified", "verified", "sequences"]
    # A warning with nothing to do stood among the to-dos; it is below them, on its own (S8).
    assert [line.split()[1] for line in noted.splitlines() if line.startswith("  ! ")] == ["orphans"]
    assert "DSQL has the same orphan" in noted and "DSQL has the same orphan" not in head
    # --json lists every item shown, the accepted ones too, each with its "(accepted with --force)"
    # that the screen's heading says for them (S2); the noted one without it.
    _, raw = cutback(monkeypatch, problems(), "apply", force=True, as_json=True)
    items = json.loads(raw)["items"]
    shown = flat(text)
    for item in items:
        # The target item names the writer endpoint first in the full rendering (F2).
        said = logged(item["text"].replace(" (accepted with --force)", ""))
        assert flat(said) in shown, item
    assert len([i for i in items if i["label"] in ("tables", "columns", "verified")]) == 5
    marked = [i["label"] for i in items if i["text"].endswith("(accepted with --force)")]
    assert marked == ["holds", "dead letters", "transactions", "tables", "columns", "tables", "orphans",
                      "orphans", "orphans", "verified", "verified", "sequences"]
    # The screen's "settings" fits the label column (F23); the document keeps the label scripts
    # read, in its checks, blockers and items alike (the review of the K6 patch, S13).
    document = json.loads(raw)
    for key in ("checks", "blockers", "items"):
        labels = {entry["label"] for entry in document[key]}
        assert "global settings" in labels and "settings" not in labels, key


def test_who_froze_it_is_said_once_without_the_pid(monkeypatch: pytest.MonkeyPatch) -> None:
    """It was "frozen  replication frozen at 01:32:52 UTC by dba on i-0abc (pid 1)" (F24)."""
    _, text = cutback(monkeypatch, dsql_down(), "apply", force=True, verbose=True)
    [frozen] = [line for line in text.splitlines() if line.startswith("  frozen ")]
    assert frozen == f"  frozen          at {at(FROZEN_AT)} by dba on i-0abc"
    assert "pid" not in text


# --------------------------------------------------------------------------- after a finished rollback (F16)


@pytest.mark.parametrize(("enabled", "commands"), [
    ("enabled", ["dfr stop --disable", "dfr teardown"]), ("disabled", ["dfr teardown"]), (None, ["dfr teardown"])])
def test_a_finished_rollback_names_the_teardown_and_the_stop_while_replication_starts_at_boot(
        monkeypatch: pytest.MonkeyPatch, enabled: Any, commands: list[str]) -> None:
    unit = None if enabled is None else SimpleNamespace(load="loaded", enabled=enabled)
    monkeypatch.setattr(cutback_cmd.systemd, "read_unit", lambda name: unit)
    for mode in ("dry-run", "apply"):
        _, raw = cutback(monkeypatch, completed(), mode, as_json=True)
        document = json.loads(raw)
        assert [c["text"] for c in document["next"]["commands"]] == commands, mode
        take = "keep replication off at boot and take it down" if enabled == "enabled" else "take it down"
        assert document["next"]["note"] == (
            "nothing to do now; to replicate into it again, see (runbook, Returning to DSQL after a rollback); "
            f"once the fallback is no longer needed, {take} (it shows what it removes, then asks)")
