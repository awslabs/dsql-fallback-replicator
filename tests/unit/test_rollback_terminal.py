# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``dfr rollback`` in a terminal is the whole rollback (D36, D35): the checks, an offer to verify
the tables that need it, ``force`` for checks that may be accepted, the reason, then the word
``rollback``. Anything but the word stops it, with the dry run's exit code, and records nothing
(it is the rollback, not its rehearsal). A check --force does not accept ends it after the checks.
On a frozen target whose rollback did not finish it shows what is left and asks ``Type rollback to
finish the rollback`` (§7.4). Without a terminal, or with --json, it is the dry run, which records
its row and asks nothing (S44); ``--verify`` asks ``verify`` first (S38); the flags skip every
question, for scripts."""

from __future__ import annotations

import io
import itertools
import json
from dataclasses import replace
from typing import Any, Optional

import pytest

from dsql_fallback_replicator import activity
from dsql_fallback_replicator.cli import cutback_cmd, verify_cmd
from dsql_fallback_replicator.cli.cutback_cmd import CutbackOptions, run_cutback
from dsql_fallback_replicator.cli.prompt import GO, Gate
from dsql_fallback_replicator.errors import ReplicatorError
from dsql_fallback_replicator.meta import cutback_log, operation

from .lock_fakes import Server
from .runnable_checks import rendered_problems
from .test_cutback_output import FakeDb, Scenario, completed, config, cutback, install, matched, services, trigger

@pytest.fixture(autouse=True)
def _no_activity_notes_left() -> Any:
    """A declined question notes it for the command's activity line; main() starts each command
    with none, and so does each test here."""
    yield
    activity._notes.clear()


VERIFY = "Type verify to verify app.orders now, or press Enter to go on without it: "
FORCE = "Type force to roll back although 1 check fails (it is recorded with the\nrollback), or press Enter to stop: "
REASON = "Why do you roll back? (recorded with the rollback): "
# The target named (qw11 of the 2026-12-09 CLI benchmark): its id, Region and account, kept whole;
# the way out whole on its line (report._WAY_OUT; UX-12 of batch A's review).
ROLLBACK = ("Type rollback to freeze replication and hand db\n(ap-northeast-2, account 111122223333) to the "
            "application,\nor press Enter to stop: ")


class Terminal(io.StringIO):
    def isatty(self) -> bool:
        return True


def terminal(monkeypatch: pytest.MonkeyPatch, s: Scenario, answers: str, *, verified: Optional[list[str]] = None,
             gate: Optional[Gate] = None, **options: Any) -> tuple[int, str]:
    """``dfr rollback`` (and ``options``) with a terminal on both sides, typing ``answers``;
    ``gate``: the CLI's for ``--verify`` (``ask``: its question on the same terminal)."""
    install(monkeypatch, s)
    monkeypatch.setenv("DFR_BY", "ssm-user")
    monkeypatch.delenv("DFR_NO_PROMPT", raising=False)

    def run_verify(cfg: Any, services: Any, *, tables: str, out: Any, **kwargs: Any) -> int:
        assert kwargs == {"chunk_rows": None, "rps": None, "as_of_replicated": False, "extra": True}
        if verified is not None:
            verified.append(tables)
        for table in tables.split(","):
            s.entries[table] = matched(0)
        out.write(f"verify: {tables} match\n")
        return 0

    monkeypatch.setattr(verify_cmd, "run_verify", run_verify)
    db = FakeDb(True)
    found = services()
    found.open_target = lambda cfg, admin=False: db
    out = Terminal()
    stdin = Terminal(answers)
    ticks = itertools.count(0.0, 4.0)         # each look at the clock 4 s after the one before
    code = run_cutback(config(), found, config_label="/etc/dsql-fallback-replicator/config.yaml", out=out,
                       options=CutbackOptions(**options), clock=lambda: next(ticks), stdin=stdin,
                       gate=GO if gate is None else replace(gate, stdin=stdin, out=out))
    return code, out.getvalue()


def unverified() -> Scenario:
    """app.orders has never matched DSQL: the one check that fails."""
    return Scenario(entries={k: matched(1) for k in ("app.customers", "app.items", "app.payments")})


def writing() -> Scenario:
    """The application still writes to DSQL: a check --force accepts."""
    return Scenario(quiet=(4.0, 4.0))


def test_a_clean_target_asks_the_reason_then_the_word(monkeypatch: pytest.MonkeyPatch) -> None:
    s = Scenario()
    code, text = terminal(monkeypatch, s, "DSQL incident INC-1\nrollback\n")
    assert code == 0 and s.freezes == 1
    head, tail = text.split(REASON + ROLLBACK, 1)
    assert head.startswith("rollback would proceed (checks took 4s)\n")
    assert "dry run" not in head and "next:" not in head and "More:" not in head
    assert tail.startswith("rollback complete: the target is the application's database now\n")
    assert s.applies[-1][2]["reason"] == "DSQL incident INC-1" and s.applies[-1][2]["by"] == "ssm-user"


@pytest.mark.parametrize("answer", ["y", "yes", "", "Rollback"])
def test_anything_but_the_word_changes_nothing(monkeypatch: pytest.MonkeyPatch, answer: str) -> None:
    s = Scenario()
    code, text = terminal(monkeypatch, s, f"DSQL incident INC-1\n{answer}\n")
    assert code == 0 and s.freezes == 0 and len(s.applies) == 0
    assert text.endswith(ROLLBACK + "nothing changed: rollback was not typed\n")
    # Declined, it is the rollback, not its rehearsal: not even a dry_run row (§3.8).
    assert s.recorded == []


def test_no_reason_changes_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    """The reason is asked again after an empty line, three times; end of input stops at once."""
    for answers in ("\n\n\n", ""):
        s = Scenario()
        code, text = terminal(monkeypatch, s, answers)
        assert code == 0 and s.freezes == 0
        assert text.endswith("nothing changed: no reason was given\n")
    _, text = terminal(monkeypatch, Scenario(), "\n\n\n")
    assert text.count(REASON) == 3


def test_verify_is_offered_and_run_then_the_checks_again(monkeypatch: pytest.MonkeyPatch) -> None:
    s = unverified()
    verified: list[str] = []
    code, text = terminal(monkeypatch, s, "verify\nDSQL incident INC-1\nrollback\n", verified=verified)
    assert code == 0 and verified == ["app.orders"] and s.freezes == 1
    first, after = text.split(VERIFY, 1)
    assert first.startswith("rollback would refuse: 1 check fails (checks took 4s)\n")
    assert "1 table has never been verified against DSQL: app.orders" in first
    assert after.startswith("verify: app.orders match\nrollback would proceed (checks took 4s)\n")
    assert FORCE not in text                                 # nothing left to accept
    assert after.index(REASON) < after.index(ROLLBACK) < after.index("rollback complete")


def test_verify_declined_goes_on_to_force(monkeypatch: pytest.MonkeyPatch) -> None:
    s = unverified()
    verified: list[str] = []
    code, text = terminal(monkeypatch, s, "\nforce\nDSQL incident INC-1\nrollback\n", verified=verified)
    assert code == 0 and verified == [] and s.freezes == 1
    assert text.index(VERIFY) < text.index(FORCE) < text.index(REASON)
    assert text.split(ROLLBACK, 1)[1].startswith("rollback complete (--force: 1 check accepted):\n")
    assert s.applies[-1][2]["forced"]


@pytest.mark.parametrize("error", [ReplicatorError("cannot connect to Aurora DSQL"),
                                   OSError("cannot connect to Aurora DSQL")])
def test_a_failed_verify_says_so_and_goes_on(monkeypatch: pytest.MonkeyPatch, error: Exception) -> None:
    """DSQL down is the likely day of a rollback: a verification that cannot run, whatever it
    raises, says so, and the questions go on on the checks above, not printed again (the
    2026-12-07 output review, finding F19)."""
    def down(*args: Any, **kwargs: Any) -> int:
        raise error

    s = unverified()
    code, text = terminal_with(monkeypatch, s, "verify\n\n", down)
    assert code == 1 and s.freezes == 0
    assert "could not verify: cannot connect to Aurora DSQL; the checks above stand\n" + FORCE in text
    assert text.count("rollback would refuse") == 1 and text.count("plan:") == 1
    assert text.endswith(FORCE + "nothing changed: force was not typed\n")


def test_a_verify_that_fails_late_runs_the_checks_again(monkeypatch: pytest.MonkeyPatch) -> None:
    """A verification that ran minutes before it failed left the checks above that old, and the
    rollback recorded them as they were (the review of the K6 patch, S5): from
    RECHECK_AFTER_SECONDS on it says how old they are and they run again, as after a
    verification that ran; the questions go on on what they find now."""
    from dsql_fallback_replicator.cli import cutback_cmd

    now = [0.0]

    def clock() -> float:
        now[0] += 4.0
        return now[0]

    def late(*args: Any, **kwargs: Any) -> int:
        now[0] += cutback_cmd.RECHECK_AFTER_SECONDS + 116.0
        raise ReplicatorError("cannot connect to Aurora DSQL")

    s = unverified()
    code, text = terminal_with(monkeypatch, s, "verify\n\n", late, clock=clock)
    assert code == 1 and s.freezes == 0
    assert ("could not verify: cannot connect to Aurora DSQL; the checks above are 3m\n"
            "old: they run again\n") in text
    assert text.count("rollback would refuse") == 2
    assert text.endswith(FORCE + "nothing changed: force was not typed\n")


def terminal_with(monkeypatch: pytest.MonkeyPatch, s: Scenario, answers: str, run_verify: Any, *,
                  gate: Optional[Gate] = None, clock: Optional[Any] = None, **options: Any) -> tuple[int, str]:
    install(monkeypatch, s)
    monkeypatch.delenv("DFR_NO_PROMPT", raising=False)
    monkeypatch.setattr(verify_cmd, "run_verify", run_verify)
    db = FakeDb(True)
    found = services()
    found.open_target = lambda cfg, admin=False: db
    out = Terminal()
    stdin = Terminal(answers)
    ticks = itertools.count(0.0, 4.0)         # each look at the clock 4 s after the one before
    code = run_cutback(config(), found, config_label="/etc/dsql-fallback-replicator/config.yaml", out=out,
                       options=CutbackOptions(**options), clock=clock or (lambda: next(ticks)), stdin=stdin,
                       gate=GO if gate is None else replace(gate, stdin=stdin, out=out))
    return code, out.getvalue()


def test_rollback_verify_does_not_offer_to_verify_again(monkeypatch: pytest.MonkeyPatch) -> None:
    """``dfr rollback --verify`` has just verified every table: the trust report reads those
    matches, and the next question is the reason."""
    s = unverified()
    calls: list[Any] = []

    def run_verify(cfg: Any, services: Any, *, tables: Any, out: Any, **kwargs: Any) -> int:
        calls.append(tables)
        s.entries["app.orders"] = matched(0)
        out.write(json.dumps({"tables": [{"table": k, "ok": True} for k in sorted(s.entries)]}))
        return 0

    code, text = terminal_with(monkeypatch, s, "DSQL incident INC-1\nrollback\n", run_verify, verify=True)
    assert code == 0 and calls == [None] and s.freezes == 1
    assert "Type verify" not in text and text.startswith("rollback would proceed (checks took 4s)\n")
    assert "trust report: 4 tables verified" in text


# A force declined while every failure passes by waiting (D12 of batch B): the wait, offered.
WAIT_OFFER = ("\nnext: wait for it, then the same questions (nothing is accepted for you):\n"
              "    dfr rollback --wait 5m\n")


@pytest.mark.parametrize("answer", ["", "y", "yes"])
def test_force_not_typed_stops_with_the_dry_runs_code(monkeypatch: pytest.MonkeyPatch, answer: str) -> None:
    s = writing()
    code, text = terminal(monkeypatch, s, f"{answer}\n")
    assert code == 1 and s.freezes == 0
    # The writes pass by waiting: rollback --wait is offered, which accepts nothing either.
    assert text.endswith(FORCE + "nothing changed: force was not typed\n" + WAIT_OFFER)
    assert REASON not in text
    assert rendered_problems(text) == []


def test_the_wait_is_offered_only_when_every_failure_passes_by_waiting(monkeypatch: pytest.MonkeyPatch) -> None:
    """A table never verified does not pass by waiting: no --wait in next:, as before."""
    s = unverified()
    code, text = terminal(monkeypatch, s, "\n\n")
    assert code == 1 and s.freezes == 0
    assert text.endswith(FORCE + "nothing changed: force was not typed\n") and "--wait" not in text


class Holder:
    """``cutback_cmd._hold``'s holder, recorded: the phases written, and whether it ended."""

    def __init__(self) -> None:
        self.phases: list[str] = []
        self.ended = 0

    def phase(self, text: str) -> None:
        self.phases.append(text)

    def end(self) -> None:
        self.ended += 1


def holding(monkeypatch: pytest.MonkeyPatch) -> list[Holder]:
    taken: list[Holder] = []

    def hold(db: Any) -> Holder:
        taken.append(Holder())
        return taken[-1]

    monkeypatch.setattr(cutback_cmd, "_hold", hold)
    return taken


def test_the_rollback_says_its_phases_and_gives_its_lock_back(monkeypatch: pytest.MonkeyPatch) -> None:
    """Rank 2 (2) of the 2026-12-09 CLI benchmark: the lock and its row from the checks on (D5),
    at its questions, then rolling back after the word; given back however it ends."""
    taken = holding(monkeypatch)
    code, _ = terminal(monkeypatch, Scenario(), "DSQL incident INC-1\nrollback\n")
    assert code == 0 and [(h.phases, h.ended) for h in taken] == [(["at its questions", "rolling back"], 1)]
    taken.clear()
    code, _ = terminal(monkeypatch, Scenario(), "DSQL incident INC-1\nno\n")
    assert code == 0 and [(h.phases, h.ended) for h in taken] == [(["at its questions"], 1)]


def test_the_lock_is_given_back_on_ctrl_c_and_on_an_error(monkeypatch: pytest.MonkeyPatch) -> None:
    taken = holding(monkeypatch)

    def interrupted(*args: Any, **kwargs: Any) -> Any:
        raise KeyboardInterrupt

    monkeypatch.setattr(cutback_cmd.prompt, "ask_line", interrupted)
    with pytest.raises(KeyboardInterrupt):
        terminal(monkeypatch, Scenario(), "")
    assert [h.ended for h in taken] == [1]
    taken.clear()

    def broken(*args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("connection lost")

    monkeypatch.setattr(cutback_cmd.prompt, "ask_line", broken)
    with pytest.raises(RuntimeError):
        terminal(monkeypatch, Scenario(), "")
    assert [h.ended for h in taken] == [1]


def test_the_dry_run_takes_no_lock(monkeypatch: pytest.MonkeyPatch) -> None:
    """D5: the dry run reads only (the rollback alone without a terminal is one)."""
    taken = holding(monkeypatch)
    code, _ = cutback(monkeypatch, Scenario(), "rollback")
    assert code == 0 and taken == []
    code, _ = cutback(monkeypatch, Scenario(), "dry-run")
    assert code == 0 and taken == []
    # --apply without a terminal holds it, and says it rolls back.
    code, _ = cutback(monkeypatch, Scenario(), "apply", reason="DSQL incident")
    assert code == 0 and [(h.phases, h.ended) for h in taken] == [(["rolling back"], 1)]



class LockedDb(FakeDb):
    """The harness's target, its locks and ``status_cache`` rows those of a ``lock_fakes`` server:
    another session of it is another dfr's rollback or teardown."""

    LOCKS = ("GET_LOCK", "RELEASE_LOCK", "CONNECTION_ID", "IS_USED_LOCK", "status_cache")

    def __init__(self, session: Any) -> None:
        super().__init__(True)
        self.session = session

    def fetchone(self, sql: str, params: Any = None) -> Any:
        if any(word in sql for word in self.LOCKS):
            return self.session.fetchone(sql, params)
        return super().fetchone(sql, params)

    def fetchall(self, sql: str, params: Any = None) -> list[Any]:
        if any(word in sql for word in self.LOCKS):
            return self.session.fetchall(sql, params)
        return super().fetchall(sql, params)

    def execute(self, sql: str, params: Any = None) -> None:
        if "status_cache" in sql:
            self.session.execute(sql, params)

    def close(self) -> None:
        self.session.close()


def locked(monkeypatch: pytest.MonkeyPatch, s: Scenario, server: Server, answers: str, mode: str = "rollback",
           **options: Any) -> tuple[int, str, LockedDb]:
    """``dfr rollback`` in a terminal (``mode``) on ``server``'s target."""
    install(monkeypatch, s)
    monkeypatch.setenv("DFR_BY", "ssm-user")
    monkeypatch.delenv("DFR_NO_PROMPT", raising=False)
    db = LockedDb(server.session())
    found = services()
    found.open_target = lambda cfg, admin=False: db
    out = Terminal()
    ticks = itertools.count(0.0, 4.0)
    code = run_cutback(config(), found, config_label="/etc/dsql-fallback-replicator/config.yaml", out=out,
                       options=CutbackOptions(mode=mode, **options), clock=lambda: next(ticks),  # type: ignore[arg-type]
                       stdin=Terminal(answers), gate=GO)
    return code, out.getvalue(), db


def test_the_lock_and_its_row_hold_from_the_checks_to_the_end(monkeypatch: pytest.MonkeyPatch,
                                                              tmp_path: Any) -> None:
    """D4, D5 on a server's locks: taken before the checks, the row says who and where it is,
    both gone at the end; the activity log has the started line (rank 2 (3))."""
    log = tmp_path / "activity.log"
    activity.configure(str(log), False)
    activity.words = ["rollback"]
    server = Server(mysql=True)
    seen: list[Any] = []
    real = cutback_cmd._look

    def look(*args: Any, **kwargs: Any) -> Any:
        seen.append((dict(server.locks), json.loads(server.rows["in_progress:rollback"])))
        return real(*args, **kwargs)

    monkeypatch.setattr(cutback_cmd, "_look", look)
    try:
        s = Scenario()
        code, _, db = locked(monkeypatch, s, server, "DSQL incident INC-1\nrollback\n")
        assert code == 0 and s.freezes == 1
        [(locks, row)] = seen
        assert locks == {"rollback": db.session.id}
        assert row["by"] == "ssm-user" and row["phase"] == "at its checks" and row["command"] == "rollback"
        assert server.locks == {} and server.rows == {}
        [line] = log.read_text().splitlines()
        entry = activity.parse_line(line)
        assert entry is not None and entry.command == "rollback" and entry.result == "started"
    finally:
        activity.configure(activity.DEFAULT_PATH, False)


def test_another_rollback_in_progress_refuses_this_one_before_its_checks(monkeypatch: pytest.MonkeyPatch) -> None:
    server = Server(mysql=True)
    other = server.session()
    assert operation.begin(other, "rollback", command="rollback", by="bob", phase="at its questions", pid=4242,
                           host="ip-10-0-1-5", now=cutback_cmd._now()) is not None
    s = Scenario()
    with pytest.raises(ReplicatorError) as caught:
        locked(monkeypatch, s, server, "DSQL incident INC-1\nrollback\n")
    error = caught.value
    assert error.exit_code == 1 and error.what.startswith("rollback refused: dfr rollback by bob is in progress (")
    assert error.what.endswith(", at its questions); nothing changed")
    assert error.why == "one rollback at a time: bob's holds the rollback lock (pid 4242 on ip-10-0-1-5)"
    assert s.collects == 0 and s.freezes == 0 and server.locks == {"rollback": other.id}
    # --apply too (D5); the dry run takes no lock and runs beside it.
    with pytest.raises(ReplicatorError):
        locked(monkeypatch, Scenario(), server, "", mode="apply", reason="DSQL incident", yes=True)
    code, _ = cutback(monkeypatch, Scenario(), "dry-run")
    assert code == 0


def test_a_teardown_in_progress_refuses_the_rollback(monkeypatch: pytest.MonkeyPatch) -> None:
    server = Server(mysql=True)
    other = server.session()
    assert operation.begin(other, "teardown", command="teardown", by="carol", phase="stopping run") is not None
    s = Scenario()
    with pytest.raises(ReplicatorError) as caught:
        locked(monkeypatch, s, server, "DSQL incident INC-1\nrollback\n")
    assert caught.value.what.startswith("rollback refused: dfr teardown by carol is in progress (")
    assert caught.value.why == "the teardown drops _dfr_meta, where the rollback records its freeze"
    # Its own lock given back at once, the teardown's row untouched.
    assert s.collects == 0 and server.locks == {"teardown": other.id} and list(server.rows) == ["in_progress:teardown"]


def test_a_stale_row_blocks_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    """A rollback killed at its questions left its row; its lock went with its connection."""
    server = Server(mysql=True)
    dead = server.session()
    assert operation.begin(dead, "rollback", command="rollback", by="bob", phase="at its questions") is not None
    dead.die()
    s = Scenario()
    code, _, _ = locked(monkeypatch, s, server, "DSQL incident INC-1\nrollback\n")
    assert code == 0 and s.freezes == 1 and server.rows == {} and server.locks == {}


def test_finishing_a_frozen_rollback_says_its_phases(monkeypatch: pytest.MonkeyPatch) -> None:
    taken = holding(monkeypatch)
    s = Scenario(frozen=True, saved=[trigger("orders_bi")])
    code, _ = terminal(monkeypatch, s, "rollback\n")
    assert code == 0 and [(h.phases, h.ended) for h in taken] == [(["at its questions", "finishing"], 1)]


def test_force_typed_accepts_the_checks_and_records_it(monkeypatch: pytest.MonkeyPatch) -> None:
    s = writing()
    code, text = terminal(monkeypatch, s, "force\nDSQL incident INC-1\nrollback\n")
    assert code == 0 and s.freezes == 1
    done = " ".join(text.split(ROLLBACK, 1)[1].split())
    assert "accepted with --force (recorded with the rollback): ! writes the application still writes" in done
    assert "(changes committed in DSQL after the freeze stay there)" in done
    # Declined after force: the dry run's code, 1.
    s = writing()
    code, text = terminal(monkeypatch, s, "force\nDSQL incident INC-1\nno\n")
    assert code == 1 and s.freezes == 0 and text.endswith("nothing changed: rollback was not typed\n")


def test_a_check_force_does_not_accept_ends_it_after_the_checks(monkeypatch: pytest.MonkeyPatch) -> None:
    s = Scenario(target="other")
    code, text = terminal(monkeypatch, s, "force\nDSQL incident INC-1\nrollback\n")
    assert code == 2 and s.freezes == 0
    assert "Type" not in text and REASON not in text
    # Its refusal, said as one, with what to do and the command to roll back again; no plan
    # that will not run (finding F19).
    assert text.startswith("rollback refused: target.host is not the cluster the first init recorded;\n"
                           "nothing changed (checks took 4s)\n")
    assert "plan:" not in text
    assert text.endswith("next: point target.host at the clone, then roll back again:\n    dfr rollback\n"
                         "\nMore: dfr rollback --verbose (6 checks passed)\n")


def test_without_a_terminal_it_is_the_dry_run_and_records_it(monkeypatch: pytest.MonkeyPatch) -> None:
    """A pipe, or DFR_NO_PROMPT=1 in a terminal: no question; the dry run, recorded (S44); 0 when
    --apply would proceed, 1 when a check fails; no command with its confirmation (S4)."""
    s = Scenario()
    assert cutback(monkeypatch, s, "rollback")[0] == 0 and s.dry_runs == 1
    s = unverified()
    code, text = cutback(monkeypatch, s, "rollback")
    assert code == 1 and "Type" not in text and s.dry_runs == 1
    assert text.startswith("dry run recorded: rollback would refuse: 1 check fails")
    # The application's writes are a look in the rehearsal (D41): exit 0.
    assert cutback(monkeypatch, writing(), "rollback")[0] == 0
    monkeypatch.setenv("DFR_NO_PROMPT", "1")
    s = Scenario()
    install(monkeypatch, s)
    db = FakeDb(True)
    found = services()
    found.open_target = lambda cfg, admin=False: db
    out = Terminal()
    code = run_cutback(config(), found, config_label="c.yaml", out=out, options=CutbackOptions(),
                       stdin=Terminal("DSQL\nrollback\n"))
    assert code == 0 and s.freezes == 0 and "Type" not in out.getvalue() and s.dry_runs == 1
    assert "--apply" not in out.getvalue() and rendered_problems(out.getvalue(), strict_width=True) == []


def test_the_dry_run_asks_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    """In a terminal too: --dry-run records its row (S44)."""
    s = Scenario()
    code, text = terminal(monkeypatch, s, "", mode="dry-run")
    assert code == 0 and "Type" not in text and REASON not in text
    assert s.freezes == 0 and s.dry_runs == 1


def test_apply_without_a_terminal_asks_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    """A script without a terminal: --apply rolls back at once, as before rank 9."""
    s = Scenario()
    code, text = cutback(monkeypatch, s, "apply", reason="DSQL incident INC-1")
    assert code == 0 and "Type" not in text and s.freezes == 1 and s.dry_runs == 0
    assert text.startswith("rollback complete: the target is the application's database now\n")


@pytest.mark.parametrize("verify", [False, True])
def test_apply_with_yes_asks_nothing(monkeypatch: pytest.MonkeyPatch, verify: bool) -> None:
    """--apply --yes in a terminal (a script that has one): no screen first, no word; with
    --verify, --yes answers its question too (the CLI's gate goes on)."""
    s = Scenario()
    calls: list[Any] = []
    code, text = terminal_with(monkeypatch, s, "", recording_verify(s, calls), mode="apply",
                               reason="DSQL incident INC-1", yes=True, verify=verify)
    assert code == 0 and "Type" not in text and s.freezes == 1 and s.dry_runs == 0
    assert calls == ([None] if verify else [])
    assert text.startswith("rollback complete: the target is the application's database now\n")


def test_apply_in_a_terminal_shows_the_screen_and_asks_only_rollback(monkeypatch: pytest.MonkeyPatch) -> None:
    """rank 9 of the 2026-12-09 CLI benchmark: the checks, the trust report and the plan of
    rollback alone, then the word; --reason gives the reason, so nothing else is asked."""
    s = Scenario()
    asked: list[str] = []
    real = cutback_cmd.prompt.ask_word

    def ask_word(question: str, words: Any, **kwargs: Any) -> Any:
        asked.extend(words)
        return real(question, words, **kwargs)

    monkeypatch.setattr(cutback_cmd.prompt, "ask_word", ask_word)
    code, text = terminal(monkeypatch, s, "rollback\n", mode="apply", reason="DSQL incident INC-1")
    assert code == 0 and s.freezes == 1 and asked == ["rollback"]
    head, tail = text.split(ROLLBACK, 1)
    assert head.startswith("rollback would proceed (checks took 4s)\n")
    assert "\nplan:\n" in head and "dry run" not in head and "next:" not in head and REASON not in text
    assert tail.startswith("rollback complete: the target is the application's database now\n")
    assert s.applies[-1][2]["reason"] == "DSQL incident INC-1" and s.applies[-1][2]["mode"] == "apply"
    assert rendered_problems(text.replace(ROLLBACK, ROLLBACK + "rollback\n"), strict_width=True) == []


def test_apply_in_a_terminal_with_a_failing_check_and_no_force_is_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    """No force question: the flag form stays explicit. The refusal --apply gives without a
    terminal, exit 1, its forced Or line a person's command here (it asks in a terminal); a
    script's refusal names it with --yes, confirmed (A-S1 of batch A's review). In a terminal,
    when every failure passes by waiting, next: is the wait (batch B's review, B-C3; it asks the
    same questions after it), where a script gets the dry run; otherwise the same screen (one
    wording for one state)."""
    s = writing()
    code, text = terminal(monkeypatch, s, "force\nrollback\n", mode="apply", reason="DSQL incident INC-1")
    assert code == 1 and s.freezes == 0 and "Type" not in text
    assert text.startswith("rollback refused: 1 check fails; nothing changed\n")
    wait = ("next: wait for it, then the same questions (nothing is accepted for you):\n"
            "    dfr rollback --wait 5m\n")
    assert wait in text
    assert "Or, accept it on purpose:\n" \
           '    dfr rollback --apply --force --reason "DSQL incident INC-1"\n' in text
    assert ", confirmed" not in text
    assert rendered_problems(text, strict_width=True) == []
    _, script = cutback(monkeypatch, writing(), "apply", reason="DSQL incident INC-1")
    assert script == text.replace(wait, "next: fix the items above, then check again:\n    dfr rollback --dry-run\n").replace(
        "Or, accept it on purpose:\n    dfr rollback --apply --force",
        "Or, accept it on purpose, confirmed:\n    dfr rollback --apply --yes --force")
    assert rendered_problems(script, strict_width=True) == []


def test_apply_in_a_terminal_offers_no_wait_for_a_failure_waiting_does_not_heal(monkeypatch: pytest.MonkeyPatch) -> None:
    """B-C3's offer is only for failures that pass by waiting: a dead letter keeps the dry run."""
    s = Scenario(dlq=(1, 1))
    code, text = terminal(monkeypatch, s, "", mode="apply", reason="DSQL incident INC-1")
    assert code == 1 and s.freezes == 0 and "--wait" not in text
    assert "next: fix the items above, then check again:\n    dfr rollback --dry-run\n" in text
    assert rendered_problems(text, strict_width=True) == []


# --apply --force in a terminal: the word's question says the failing check is accepted (UX-2 of
# batch A's review), since the force question of rollback alone is not asked.
FORCED = ("Type rollback to freeze replication and hand db\n(ap-northeast-2, account 111122223333) to the "
          "application although\n1 check fails (accepted with --force, recorded with the rollback),\n"
          "or press Enter to stop: ")


def test_apply_force_in_a_terminal_asks_rollback_not_force(monkeypatch: pytest.MonkeyPatch) -> None:
    s = writing()
    code, text = terminal(monkeypatch, s, "rollback\n", mode="apply", force=True, reason="DSQL incident INC-1")
    assert code == 0 and s.freezes == 1 and FORCE not in text and REASON not in text
    assert text.startswith("rollback would refuse: 1 check fails (checks took 4s)\n")
    assert ROLLBACK not in text
    assert text.split(FORCED, 1)[1].startswith("rollback complete (--force: 1 check accepted):\n")
    assert s.applies[-1][2]["forced"]
    assert rendered_problems(text.replace(FORCED, FORCED + "rollback\n"), strict_width=True) == []
    # Without a failing check, --force changes nothing in the question.
    s = Scenario()
    code, text = terminal(monkeypatch, s, "rollback\n", mode="apply", force=True, reason="DSQL incident INC-1")
    assert code == 0 and ROLLBACK in text and "accepted with --force" not in text


class _Piped(io.StringIO):
    """A standard output that is no terminal (``| tee rollback.log``)."""


@pytest.mark.parametrize("options", [{}, {"force": True}, {"verify": True}])
def test_apply_typed_at_a_terminal_with_its_output_in_a_pipe_is_refused(monkeypatch: pytest.MonkeyPatch,
                                                                         options: dict[str, Any]) -> None:
    """A-S4 and UX-5 of batch A's review: ``dfr rollback --apply --reason ... | tee rollback.log``
    froze replication at once, with no screen and no word (--apply asks only when stdin and stdout
    are terminals). Refused before anything is checked or recorded, exit 2, naming the pipe: run
    it without the pipe to be asked, or with --yes for a script; --yes is not (--json is, in its
    own words: the tests after this one)."""
    s = Scenario()
    out = _Piped()
    code, text = cutback(monkeypatch, s, "apply", stdin=Terminal(""), out=out, reason="DSQL incident INC-1",
                         **options)
    assert code == 2 and s.freezes == 0 and s.dry_runs == 0 and s.applies == []
    typed = (["--force"] if options.get("force") else [])
    tail = " --verify" if options.get("verify") else ""
    command = f'dfr rollback --apply {" ".join(typed) + " " if typed else ""}--reason "DSQL incident INC-1"{tail}'
    assert text == (
        "rollback refused: stdout is not a terminal (a pipe?), and --apply asks\n"
        "before it freezes replication; nothing changed\n"
        "\n"
        "next: run it without the pipe to be asked (it shows the checks, then asks\n"
        "the word rollback):\n"
        f"    {command}\n"
        "\n"
        "next: or roll back without a question, for a script, confirmed:\n"
        f"    {command} --yes\n")
    assert activity._notes == ["previewed (no terminal)"]
    activity._notes.clear()
    assert rendered_problems(text, strict_width=True) == []
    # --yes asks nothing, as for a script.
    s = Scenario()
    code, text = cutback(monkeypatch, s, "apply", stdin=Terminal(""), out=_Piped(), reason="DSQL incident INC-1",
                         yes=True)
    assert code == 0 and s.freezes == 1


def _refused_json(text: str, tail: str = "") -> None:
    """The refusal of ``--apply --json`` at a terminal: the pipe's report as a document, in its own
    words; next the person's line without --json, then the script's with ``--yes --json``."""
    document = json.loads(text)
    assert document["verdict"] == cutback_cmd.APPLY_JSON == (
        "rollback refused: --json cannot ask, and --apply asks before it freezes replication; nothing changed")
    assert document["exit_code"] == 2 and document["ok"] is False and document["items"] == []
    assert document["next"]["note"] == ("run it without --json to be asked (it shows the checks, then asks the "
                                        "word rollback); or roll back without a question, for a script, confirmed")
    command = f'dfr rollback --apply --reason "DSQL incident INC-1"{tail}'
    assert [(c["text"], c.get("confirmed", False)) for c in document["next"]["commands"]] == [
        (command, False), (f"{command} --yes --json", True)]
    # Its record says what happened: refused, not previewed (the review of re-test batch 1, UX-6).
    assert activity._notes == ["refused: --json cannot ask"] == [cutback_cmd.APPLY_JSON_RECORD]
    activity._notes.clear()


@pytest.mark.parametrize("out", [Terminal, _Piped], ids=["terminal", "pipe"])
def test_apply_json_typed_at_a_terminal_is_refused_as_the_pipe_is(monkeypatch: pytest.MonkeyPatch,
                                                                    out: type[io.StringIO]) -> None:
    """Re-test batch 1, P-26 (with D-01): ``dfr rollback --apply --reason ... --json`` typed at a
    terminal froze replication at once, with no screen and no word, since a document cannot ask.
    Refused as the pipe is: before the lock and the checks, exit 2, nothing read or recorded."""
    monkeypatch.delenv("DFR_NO_PROMPT", raising=False)
    s = Scenario()
    code, text = cutback(monkeypatch, s, "apply", as_json=True, stdin=Terminal(""), out=out(),
                         reason="DSQL incident INC-1")
    assert code == 2 and s.freezes == 0 and s.dry_runs == 0 and s.applies == [] and s.recorded == []
    _refused_json(text)


def test_apply_verify_json_at_a_terminal_is_refused_before_verify_s_question(monkeypatch: pytest.MonkeyPatch,
                                                                              ) -> None:
    """``--apply --verify --json`` previewed verify's question (exit 2): refused the same way now,
    before it, verify neither asked nor run."""
    monkeypatch.delenv("DFR_NO_PROMPT", raising=False)
    s = Scenario()
    calls: list[Any] = []
    monkeypatch.setattr(verify_cmd, "run_verify", recording_verify(s, calls))
    stdin, out = Terminal("verify\n"), Terminal()
    code, text = cutback(monkeypatch, s, "apply", as_json=True, stdin=stdin, out=out, verify=True,
                         reason="DSQL incident INC-1", gate=Gate("ask", stdin=stdin, out=out))
    assert code == 2 and calls == [] and s.freezes == 0 and s.applies == [] and s.recorded == []
    assert "Type verify" not in text and stdin.read() == "verify\n"
    _refused_json(text, " --verify")


def test_apply_json_on_a_frozen_target_at_a_terminal_does_not_finish_it(monkeypatch: pytest.MonkeyPatch) -> None:
    """A rollback that froze the target and did not finish was finished at once with --json, where
    the terminal asks the word: refused, the steps left as they are."""
    monkeypatch.delenv("DFR_NO_PROMPT", raising=False)
    s = Scenario(frozen=True, saved=[trigger("orders_bi")])
    s.applies = [[cutback_cmd.datetime.now(cutback_cmd.timezone.utc), None, {"reason": "DSQL incident INC-1"}]]
    code, text = cutback(monkeypatch, s, "apply", as_json=True, stdin=Terminal(""), out=Terminal(),
                         reason="DSQL incident INC-1")
    assert code == 2 and len(s.applies) == 1 and s.applies[-1][1] is None and s.recorded == []
    _refused_json(text)


def test_apply_json_rolls_back_with_yes_or_without_a_terminal(monkeypatch: pytest.MonkeyPatch) -> None:
    """The script's forms stay: ``--yes --json`` at a terminal, and ``--json`` without one (SSM Run
    Command) or under DFR_NO_PROMPT=1, roll back at once, as before."""
    monkeypatch.delenv("DFR_NO_PROMPT", raising=False)
    s = Scenario()
    code, text = cutback(monkeypatch, s, "apply", as_json=True, stdin=Terminal(""), out=Terminal(),
                         reason="DSQL incident INC-1", yes=True)
    assert code == 0 and s.freezes == 1 and json.loads(text)["mode"] == "apply"
    s = Scenario()
    code, text = cutback(monkeypatch, s, "apply", as_json=True, reason="DSQL incident INC-1")
    assert code == 0 and s.freezes == 1 and json.loads(text)["mode"] == "apply"
    monkeypatch.setenv("DFR_NO_PROMPT", "1")
    s = Scenario()
    code, _ = cutback(monkeypatch, s, "apply", as_json=True, stdin=Terminal(""), out=Terminal(),
                      reason="DSQL incident INC-1")
    assert code == 0 and s.freezes == 1


@pytest.mark.parametrize("answer", ["", "yes", "Rollback"])
def test_a_word_not_typed_at_apply_changes_nothing(monkeypatch: pytest.MonkeyPatch, answer: str,
                                                    ) -> None:
    s = Scenario()
    code, text = terminal(monkeypatch, s, f"{answer}\n", mode="apply", reason="DSQL incident INC-1")
    assert code == 0 and s.freezes == 0 and s.applies == [] and s.recorded == []
    assert text.endswith(ROLLBACK + "nothing changed: rollback was not typed\n")
    assert activity._notes == ["declined at the prompt"]
    # With a check that --force accepts: the dry run's code, 1.
    activity._notes.clear()
    s = writing()
    code, _ = terminal(monkeypatch, s, f"{answer}\n", mode="apply", force=True, reason="DSQL incident INC-1")
    assert code == 1 and s.freezes == 0


def test_apply_on_a_frozen_target_in_a_terminal_asks_to_finish(monkeypatch: pytest.MonkeyPatch) -> None:
    """A rollback that froze the target and did not finish: what is left and the finishing word,
    with --reason as the reason; without a terminal --apply finishes it at once, as before."""
    s = Scenario(frozen=True, saved=[trigger("orders_bi")])
    s.applies = [[cutback_cmd.datetime.now(cutback_cmd.timezone.utc), None, {"reason": "DSQL incident INC-1"}]]
    code, text = terminal(monkeypatch, s, "rollback\n", mode="apply", reason="finish INC-1")
    assert code == 0 and FINISH in text and s.applies[-1][1] is not None
    assert s.applies[-1][2]["reason"] == "finish INC-1"
    s = Scenario(frozen=True, saved=[trigger("orders_bi")])
    s.applies = [[cutback_cmd.datetime.now(cutback_cmd.timezone.utc), None, {"reason": "DSQL incident INC-1"}]]
    code, text = terminal(monkeypatch, s, "\n", mode="apply", reason="finish INC-1")
    assert code == 0 and len(s.applies) == 1 and s.applies[-1][1] is None
    assert text.endswith(FINISH + "nothing changed: rollback was not typed\n")


def test_the_dry_run_in_a_terminal_takes_the_writes_as_a_look(monkeypatch: pytest.MonkeyPatch) -> None:
    """The terminal's rollback refuses on writes still arriving (it asks force); --dry-run in the
    same terminal passes with a look, asks nothing and records its row (D41, S44)."""
    s = writing()
    code, text = terminal(monkeypatch, s, "", mode="dry-run")
    assert code == 0 and s.dry_runs == 1 and "Type" not in text
    assert text.startswith("dry run recorded: rollback would proceed (checks took 4s);\nnothing changed on the target\n")
    assert "  ! writes  the application changed DSQL" in text


def test_json_in_a_terminal_asks_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    s = Scenario()
    install(monkeypatch, s)
    db = FakeDb(True)
    found = services()
    found.open_target = lambda cfg, admin=False: db
    out = Terminal()
    monkeypatch.delenv("DFR_NO_PROMPT", raising=False)
    code = run_cutback(config(), found, config_label="c.yaml", out=out, options=CutbackOptions(), as_json=True,
                       stdin=Terminal("DSQL\nrollback\n"))
    assert code == 0 and s.freezes == 0 and s.dry_runs == 1
    document = json.loads(out.getvalue())
    assert document["next"]["commands"] == [] and document["mode"] == "dry-run" and document["recorded"] is True
    assert "drill" not in out.getvalue()


# --------------------------------------------------------------------------- a frozen target (§7.4)

FINISH = ("Type rollback to finish the rollback of db\n(ap-northeast-2, account 111122223333), or press Enter to "
          "stop: ")


def test_a_frozen_target_with_steps_left_offers_to_finish_them(monkeypatch: pytest.MonkeyPatch) -> None:
    """What is left, then the word; typed, the steps left are done as --apply does them, with the
    reason the unfinished rollback recorded, and nothing is frozen twice."""
    s = Scenario(frozen=True, saved=[trigger("orders_bi")])
    s.applies = [[cutback_cmd.datetime.now(cutback_cmd.timezone.utc), None, {"reason": "DSQL incident INC-1"}]]
    code, text = terminal(monkeypatch, s, "rollback\n")
    head, tail = text.split(FINISH, 1)
    assert head.startswith("rollback not finished: replication is frozen; 2 steps are left\n")
    assert "left to do:\n  · restore trigger app.orders_bi on app.orders" in head
    assert "dry run" not in head and "next:" not in head and REASON not in text
    assert code == 0 and len(s.applies) == 2 and s.applies[-1][1] is not None
    assert s.applies[-1][2]["reason"] == "DSQL incident INC-1" and s.recorded == []
    assert tail.startswith("rollback complete: the target is the application's database now\n")


@pytest.mark.parametrize("answer", ["", "yes", "finish"])
def test_a_frozen_target_not_finished_without_the_word(monkeypatch: pytest.MonkeyPatch, answer: str) -> None:
    s = Scenario(frozen=True, saved=[trigger("orders_bi")])
    code, text = terminal(monkeypatch, s, f"{answer}\n")
    assert code == 0 and len(s.applies) == 1 and s.recorded == []
    assert text.endswith(FINISH + "nothing changed: rollback was not typed\n")


def test_a_finished_rollback_in_a_terminal_asks_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    s = completed()
    code, text = terminal(monkeypatch, s, "rollback\n")
    assert code == 0 and "Type" not in text and len(s.applies) == 1 and s.recorded == []
    assert text.startswith("rollback completed at ")


# --------------------------------------------------------------------------- --verify asks verify (S38)

VERIFY_FIRST = "Type verify to verify the tables and record the result: "


def recording_verify(s: Scenario, calls: list[Any]) -> Any:
    def run_verify(cfg: Any, services: Any, *, tables: Any, out: Any, **kwargs: Any) -> int:
        calls.append(tables)
        out.write(json.dumps({"tables": [{"table": k, "ok": True} for k in sorted(s.entries)]}))
        return 0
    return run_verify


@pytest.mark.parametrize("mode", ["rollback", "dry-run"])
def test_rollback_verify_asks_verify_first(monkeypatch: pytest.MonkeyPatch, mode: str) -> None:
    """What it compares and that it records each table's result, then the word; typed, it
    compares and the rollback (or the dry run) goes on."""
    s = Scenario()
    calls: list[Any] = []
    answers = "verify\nDSQL incident INC-1\nrollback\n" if mode == "rollback" else "verify\n"
    code, text = terminal_with(monkeypatch, s, answers, recording_verify(s, calls), gate=Gate("ask"), verify=True,
                               mode=mode)
    head, tail = text.split(VERIFY_FIRST, 1)
    assert head == ("rollback --verify: compare 4 tables with DSQL before the checks, at most 5\n"
                    "DSQL queries per second\n"
                    "would change: only the record of each table's result on the target (status\n"
                    "  and the rollback trust a match); no table's rows\n"
                    "\n")
    assert code == 0 and calls == [None]
    if mode == "rollback":
        assert s.freezes == 1 and s.recorded == []
    else:
        assert s.freezes == 0 and s.dry_runs == 1 and tail.startswith("dry run recorded: ")


@pytest.mark.parametrize("answer", ["", "yes", "Verify"])
def test_rollback_verify_declined_checks_nothing_and_records_nothing(monkeypatch: pytest.MonkeyPatch,
                                                                     answer: str) -> None:
    s = Scenario()
    calls: list[Any] = []
    for mode in ("rollback", "dry-run"):
        code, text = terminal_with(monkeypatch, s, f"{answer}\n", recording_verify(s, calls), gate=Gate("ask"),
                                   verify=True, mode=mode)
        assert code == 0 and text.endswith(VERIFY_FIRST + "nothing changed: verify was not typed\n")
        assert calls == [] and s.collects == 0 and s.recorded == [] and s.freezes == 0


@pytest.mark.parametrize("as_json", [False, True])
def test_rollback_verify_without_a_terminal_is_previewed(monkeypatch: pytest.MonkeyPatch, as_json: bool) -> None:
    """No terminal and no --yes (or --json, whose document asks nothing): the preview, the
    confirmed command, exit 2; nothing verified, checked or recorded (S5)."""
    s = Scenario()
    calls: list[Any] = []
    monkeypatch.setattr(verify_cmd, "run_verify", recording_verify(s, calls))
    code, text = cutback(monkeypatch, s, "rollback", as_json=as_json, verify=True, gate=Gate("preview"))
    assert code == 2 and calls == [] and s.collects == 0 and s.recorded == [] and s.freezes == 0
    if as_json:
        document = json.loads(text)
        assert document["exit_code"] == 2 and document["data"] == {"previewed": True}
        assert [c["text"] for c in document["next"]["commands"]] == ["dfr rollback --verify --yes"]
        assert document["next"]["commands"][0]["confirmed"] is True
        return
    assert text.startswith("dry run: nothing changed; rollback --verify: compare 4 tables with DSQL\n")
    assert text.endswith("next: verify the tables and record the result, confirmed:\n"
                         "    dfr rollback --verify --yes\n")
    assert rendered_problems(text, strict_width=True) == []


def test_rollback_verify_with_yes_asks_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    s = Scenario()
    calls: list[Any] = []
    monkeypatch.setattr(verify_cmd, "run_verify", recording_verify(s, calls))
    code, text = cutback(monkeypatch, s, "dry-run", verify=True, gate=GO)
    assert code == 0 and calls == [None] and "Type" not in text and s.dry_runs == 1


def test_rollback_verify_on_a_frozen_target_asks_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    """A frozen target is not verified (nothing replicates into it): nothing to ask."""
    s = Scenario(frozen=True)
    code, text = cutback(monkeypatch, s, "dry-run", verify=True, gate=Gate("preview"))
    assert code == 0 and "Type" not in text and s.recorded == []
    assert text.startswith("rollback not finished: replication is frozen; 1 step is left")


def test_the_dry_run_row_holds_the_document(monkeypatch: pytest.MonkeyPatch) -> None:
    """The audit row is the report as the drill's was: the checks, the trust report, the time."""
    s = writing()
    cutback(monkeypatch, s, "dry-run")
    [(kind, document)] = s.recorded
    assert kind == cutback_log.DRY_RUN and document["mode"] == "dry-run" and document["duration_seconds"] == 4.0
    assert {"checks", "trust", "sequences", "triggers", "lag", "writes", "by"} <= set(document)
    [writes] = [c for c in document["checks"] if c["label"] == "writes"]
    assert (writes["state"], writes["on_apply"]) == ("warn", "fail")


def test_stale_tables_are_offered_too(monkeypatch: pytest.MonkeyPatch) -> None:
    """A match older than VERIFY_STALE_HOURS passes the check, and is offered all the same."""
    stale = cutback_cmd.VERIFY_STALE_HOURS + 1
    s = Scenario(entries={**Scenario().entries, "app.orders": matched(stale)})
    verified: list[str] = []
    code, text = terminal(monkeypatch, s, "verify\nDSQL incident INC-1\nrollback\n", verified=verified)
    assert code == 0 and verified == ["app.orders"]
    assert text.startswith("rollback would proceed (checks took 4s)\n") and VERIFY in text


# --------------------------------------------------------------------------- the target named (qw11)


def _named_config(host: str, arn: str = "arn:aws:kinesis:ap-northeast-2:111122223333:stream/dfr") -> Any:
    from dsql_fallback_replicator.config.model import ReplicatorConfig

    return ReplicatorConfig.model_validate({
        "source": {"cluster_id": "abc", "kinesis_stream_arn": arn},
        "target": {"engine": "aurora-mysql", "host": host, "database": "app",
                   "credentials": {"secret_arn": "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:dfr"}}})


def test_the_rollback_and_unfreeze_questions_name_the_target() -> None:
    """qw11 of the 2026-12-09 CLI benchmark: the questions that hand the target over, or lift its
    freeze, name it by its id, Region and account, from the configuration (no call): the Region of
    an RDS endpoint name, else the Kinesis stream's; the stream's account."""
    from dsql_fallback_replicator.cli.admin_meta import named_target

    clone = "app-fallback.cluster-c1a2b3c4d5e6.us-west-2.rds.amazonaws.com"
    assert named_target(_named_config(clone)) == "app-fallback (us-west-2, account 111122223333)"
    instance = "app-fallback.c1a2b3c4d5e6.ap-northeast-2.rds.amazonaws.com"
    assert named_target(_named_config(instance)) == "app-fallback (ap-northeast-2, account 111122223333)"
    # Another name (an address, a DNS alias) is no RDS id: named whole and alone, never with the
    # stream's place, which would read as the host's (UX-12 of batch A's review).
    other = "arn:aws:kinesis:eu-west-1:444455556666:stream/dfr"
    assert named_target(config()) == "db (ap-northeast-2, account 111122223333)"
    assert named_target(_named_config("10.0.0.5", other)) == "10.0.0.5"
    assert named_target(_named_config("db.internal", other)) == "db.internal"
    assert cutback_cmd.ROLLBACK_QUESTION.format(target="x").startswith("Type rollback to freeze replication and "
                                                                       "hand x to the application")
    assert cutback_cmd.FINISH_QUESTION.format(target="x").startswith("Type rollback to finish the rollback of x")


def test_a_63_character_cluster_id_wraps_whole_within_76_columns() -> None:
    """The longest RDS identifier: every question line within 76 columns, the id never split and
    the place ``(Region, account N)`` kept whole on its line."""
    from dsql_fallback_replicator.cli.admin_meta import named_target
    from dsql_fallback_replicator.cli.report import question_lines

    cluster = "a" + "b1-" * 20 + "cd"
    assert len(cluster) == 63
    target = named_target(_named_config(f"{cluster}.cluster-c1a2b3c4d5e6.ap-northeast-2.rds.amazonaws.com"))
    for question in (cutback_cmd.ROLLBACK_QUESTION.format(target=target),
                     cutback_cmd.FINISH_QUESTION.format(target=target), f"Type yes to lift the freeze on {target}"):
        lines = question_lines(question).rstrip().split("\n")
        assert all(len(line) <= 76 for line in lines), lines
        assert any(cluster in line for line in lines), lines
        assert any("(ap-northeast-2, account 111122223333)" in line for line in lines), lines
