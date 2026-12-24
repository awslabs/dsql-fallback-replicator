# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``dfr rollback`` in a terminal is the whole rollback (D36, D35; G10-05 to G10-08, decision 3 of
2026-12-18): the checks, a preview of what changes where with the ✗ rows force would accept, the
reason, then one confirm word: ``rollback`` when the checks pass, ``force`` while a ✗ check fails.
Anything but the word cancels it, with the dry run's exit code, records nothing (it is the
rollback, not its rehearsal) and offers to run it again. A check --force does not accept ends it
after the checks. On a frozen target whose rollback did not finish it shows what is left and asks
``Type rollback to finish the rollback`` (§7.4). Without a terminal, or with --json, it is the dry
run, which records its row and asks nothing (S44); ``--verify`` compares without asking in a
terminal (decision 2); the flags skip every question, for scripts."""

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


# One line each (G10-05, G10-06): the target is named in the preview's header and its first row.
FORCE = "Type force to roll back although the ✗ checks fail (Enter cancels): "
REASON = "Why do you roll back? (recorded with the rollback): "
ROLLBACK = "Type rollback to hand the database over (Enter cancels): "
# The preview's header (qw11 of the 2026-12-09 CLI benchmark: the Region and account) and row 1.
HEADER = ("would change in ap-northeast-2, account 111122223333 (cannot be undone):\n"
          "  database     db becomes the application's\n"
          "  replication  frozen; what DSQL commits after that stays in DSQL\n")
DONE = "done: db is the application's database now\n"


def again(command: str = "dfr rollback") -> str:
    """A cancel's next: (G10-07, canonical 5): whatever the checks say, run it again."""
    return f"\nnext: [host] to go ahead after all, run it again:\n    {command}\n"


def cancelled(got: str, word: str) -> str:
    """``cancelled: nothing changed (got an empty line, not rollback)``: ``got`` quoted unless empty."""
    said = '"' + got + '"' if got else "an empty line"
    return f"cancelled: nothing changed (got {said}, not {word})\n"


class Terminal(io.StringIO):
    def isatty(self) -> bool:
        return True


def terminal(monkeypatch: pytest.MonkeyPatch, s: Scenario, answers: str, *, verified: Optional[list[str]] = None,
             gate: Optional[Gate] = None, err: Optional[io.StringIO] = None, **options: Any) -> tuple[int, str]:
    """``dfr rollback`` (and ``options``) with a terminal on both sides, typing ``answers``;
    ``gate``: the CLI's for ``--verify`` (``ask``: its question on the same terminal); ``err``: its
    stderr (a ``Terminal`` gets the live line)."""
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
                       gate=GO if gate is None else replace(gate, stdin=stdin, out=out), err=err)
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
    # G10-06: what changes where, one blank line, then the reason and the word.
    assert head == HEADER + "\n"
    assert "dry run" not in head and "next:" not in head and "More:" not in head
    assert tail.startswith(DONE)
    assert s.applies[-1][2]["reason"] == "DSQL incident INC-1" and s.applies[-1][2]["by"] == "ssm-user"


def test_after_the_word_the_live_line_counts_the_recheck_and_the_freeze(monkeypatch: pytest.MonkeyPatch) -> None:
    """Decision A of 2026-12-20: after ``Type rollback`` the run walks through two steps on its one
    live line, ``(0 of 2 done)`` while it checks once more, ``(1 of 2 done)`` while it freezes;
    the checks before the question are not counted. Erased before the screen."""
    err = Terminal()
    s = Scenario()
    code, _ = terminal(monkeypatch, s, "DSQL incident INC-1\nrollback\n", err=err)
    assert code == 0 and s.freezes == 1
    painted = err.getvalue()
    before, after = painted.split("checking replication once more", 1)
    assert " done)" not in before
    assert "  ◌ checking replication once more, before the freeze (0 of 2 done), 0s\r\x1b[K" in painted
    assert "  ◌ freezing replication, then the sequences and triggers (1 of 2 done), 0s\r\x1b[K" in after
    assert painted.endswith("\r\x1b[K")


@pytest.mark.parametrize("answer", ["y", "yes", "", "Rollback"])
def test_anything_but_the_word_changes_nothing(monkeypatch: pytest.MonkeyPatch, answer: str) -> None:
    s = Scenario()
    code, text = terminal(monkeypatch, s, f"DSQL incident INC-1\n{answer}\n")
    assert code == 0 and s.freezes == 0 and len(s.applies) == 0
    assert text.endswith(ROLLBACK + cancelled(answer, "rollback") + again())
    # Declined, it is the rollback, not its rehearsal: not even a dry_run row (§3.8).
    assert s.recorded == []


def test_no_reason_changes_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    """G10-07: the reason is asked once more after an empty line (a stray Enter after a paste), then
    it cancels; end of input stops at once."""
    for answers, got in (("\n\n", "an empty line"), ("", "no answer")):
        s = Scenario()
        code, text = terminal(monkeypatch, s, answers)
        assert code == 0 and s.freezes == 0 and s.recorded == []
        assert text.endswith(f"cancelled: nothing changed (got {got}, not a reason)\n" + again())
        assert ROLLBACK not in text
    _, text = terminal(monkeypatch, Scenario(), "\n\n\n")
    assert text.count(REASON) == 2


def test_no_verify_is_offered_a_table_not_verified_is_a_row_force_accepts(monkeypatch: pytest.MonkeyPatch) -> None:
    """G10-05 (the conventions' decision 6 a): no verify question. A table not verified is a ✗
    row right above the questions, and the one word is force, which accepts it (recorded)."""
    s = unverified()
    verified: list[str] = []
    code, text = terminal(monkeypatch, s, "DSQL incident INC-1\nforce\n", verified=verified)
    assert code == 0 and verified == [] and s.freezes == 1 and "Type verify" not in text
    head, tail = text.split(REASON + FORCE, 1)
    assert head == HEADER + "\n  ✗ 1 table is not verified yet (verification is running)\n\n"
    assert tail.startswith(DONE + "  ✗ accepted with force: 1 table not verified\n")
    assert s.applies[-1][2]["forced"] and ROLLBACK not in text


@pytest.mark.parametrize("error", [ReplicatorError("cannot connect to Aurora DSQL"),
                                   OSError("cannot connect to Aurora DSQL")])
def test_a_failed_verify_is_a_row_and_force_is_asked(monkeypatch: pytest.MonkeyPatch, error: Exception) -> None:
    """DSQL down is the likely day of a rollback: ``rollback --verify`` whose verification cannot
    run, whatever it raises, says so as a ✗ row (the cause in the log), and the word is force (the
    2026-12-07 output review, finding F19)."""
    def down(*args: Any, **kwargs: Any) -> int:
        raise error

    s = unverified()
    code, text = terminal_with(monkeypatch, s, "DSQL incident INC-1\n\n", down, verify=True)
    assert code == 1 and s.freezes == 0
    assert HEADER + "\n  ✗ the tables could not be verified\n\n" + REASON + FORCE in text
    assert text.endswith(FORCE + cancelled("", "force") + again())
    # The cause stays in the item (--json, the log).
    _, raw = cutback(monkeypatch, unverified(), "dry-run", as_json=True, verify=True, gate=GO)
    [failed] = [c for c in json.loads(raw)["checks"] if c["label"] == "verify"]
    assert failed["state"] == "fail" and failed["detail"] == "could not verify: cannot connect to Aurora DSQL"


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
    matches, and the first question is the reason (no verify question, decision 2)."""
    s = unverified()
    calls: list[Any] = []

    def run_verify(cfg: Any, services: Any, *, tables: Any, out: Any, **kwargs: Any) -> int:
        calls.append(tables)
        s.entries["app.orders"] = matched(0)
        out.write(json.dumps({"tables": [{"table": k, "ok": True} for k in sorted(s.entries)]}))
        return 0

    code, text = terminal_with(monkeypatch, s, "DSQL incident INC-1\nrollback\n", run_verify, verify=True)
    assert code == 0 and calls == [None] and s.freezes == 1
    assert "Type verify" not in text and text.startswith(HEADER + "\n" + REASON + ROLLBACK)


@pytest.mark.parametrize(("tables", "step"), [
    (["app.orders"], ["next: [host] verify it again:", "    dfr verify --tables app.orders"]),
    (["ecommerce.categories", "ecommerce.inventory", "ecommerce.order_items", "ecommerce.orders",
      "ecommerce.product_media", "ecommerce.products", "ecommerce.users"],
     ["next: [host] verify every table again:", "    dfr verify"]),
], ids=["one", "seven"])
def test_tables_verify_could_not_compare_are_verified_again_on_one_line(monkeypatch: pytest.MonkeyPatch,
                                                                        tables: list[str], step: list[str]) -> None:
    """F1: the --tables list of the tables that could not be verified stays when it fits on its
    line; else next: verifies every table, one command. --json keeps the list, and the item's text
    as it was (five names, then ``… 2 more``: conventions §7, --json is unchanged); the full
    rendering names every table (the 2026-12-20 retest: no ``… 2 more`` there)."""
    def lost(cfg: Any, services: Any, *, tables: Any, out: Any, **kwargs: Any) -> int:
        out.write(json.dumps({"tables": [{"table": k, "ok": False, "complete": False, "error": "lost"}
                                         for k in names]}))
        return 3

    names = tables
    monkeypatch.setattr(verify_cmd, "run_verify", lost)
    code, text = cutback(monkeypatch, Scenario(), "dry-run", verify=True, gate=GO)
    lines = text.splitlines()
    assert code == 1 and f"  ✗ {len(tables)} {'table' if len(tables) == 1 else 'tables'} could not be verified" in lines
    assert lines[-2:] == step and "-- copy from here" not in text
    assert rendered_problems(text, strict_width=True) == []
    _, raw = cutback(monkeypatch, Scenario(), "dry-run", verify=True, gate=GO, as_json=True)
    document = json.loads(raw)
    [failed] = [c for c in document["items"] if c["text"].endswith("could not be verified: " + ", ".join(
        tables[:5]) + (f" … {len(tables) - 5} more" if len(tables) > 5 else ""))]
    assert [c["text"] for c in failed["commands"]] == ["dfr verify --tables " + ",".join(tables)]
    assert failed["text"] in [c["detail"] for c in document["checks"]]     # the document's checks: the same
    _, full = cutback(monkeypatch, Scenario(), "dry-run", verify=True, gate=GO, verbose=True)
    assert "could not be verified: " + ", ".join(tables) in " ".join(full.split()) and " more" not in full, full


@pytest.mark.parametrize("answer", ["", "y", "yes"])
def test_force_not_typed_stops_with_the_dry_runs_code(monkeypatch: pytest.MonkeyPatch, answer: str) -> None:
    """G10-05, G10-07: recent writes are a ✗ row above the questions; force not typed cancels, exit
    1, and next: is to run it again: no wait offer (the cancel came from the answer)."""
    s = writing()
    code, text = terminal(monkeypatch, s, f"DSQL incident INC-1\n{answer}\n")
    assert code == 1 and s.freezes == 0 and s.recorded == []
    assert HEADER + "\n  ✗ the application still writes to DSQL (its last change 16s ago)\n\n" + REASON in text
    assert text.endswith(FORCE + cancelled(answer, "force") + again())
    assert "--wait" not in text
    assert rendered_problems(text) == []


def test_no_wait_is_offered_after_a_cancel(monkeypatch: pytest.MonkeyPatch) -> None:
    """G10-07: whether or not every failure passes by waiting, a cancel's next: is the same."""
    for scenario in (unverified(), writing()):
        code, text = terminal(monkeypatch, scenario, "DSQL incident INC-1\n\n")
        assert code == 1 and scenario.freezes == 0
        assert text.endswith(FORCE + cancelled("", "force") + again()) and "--wait" not in text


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

    monkeypatch.setattr(cutback_cmd.prompt, "ask_for", interrupted)
    with pytest.raises(KeyboardInterrupt):
        terminal(monkeypatch, Scenario(), "")
    assert [h.ended for h in taken] == [1]
    taken.clear()

    def broken(*args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("connection lost")

    monkeypatch.setattr(cutback_cmd.prompt, "ask_for", broken)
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
    assert operation.begin(other, "teardown", command="teardown", by="carol", phase="stopping replication") is not None
    s = Scenario()
    with pytest.raises(ReplicatorError) as caught:
        locked(monkeypatch, s, server, "DSQL incident INC-1\nrollback\n")
    assert caught.value.what.startswith("rollback refused: dfr teardown by carol is in progress (")
    assert caught.value.why == "the teardown drops _dfr_meta, where the rollback records its freeze"
    # Its own lock given back at once, the teardown's row untouched.
    assert s.collects == 0 and server.locks == {"teardown": other.id} and list(server.rows) == ["in_progress:teardown"]


def test_a_ctrl_c_while_it_looks_for_a_teardown_takes_its_row_away(monkeypatch: pytest.MonkeyPatch) -> None:
    """Its row written, the rollback reads whether a teardown holds its lock (round trips that take
    seconds on a slow target): a Ctrl-C or a hangup there gave the lock back with the connection,
    and left the row, which said for 24 h that the rollback ended without finishing."""
    server = Server(mysql=True)
    real = operation.held_by

    def held_by(db: Any, kind: str, **kwargs: Any) -> Any:
        if kind == "teardown":
            assert list(server.rows) == ["in_progress:rollback"]
            raise KeyboardInterrupt
        return real(db, kind, **kwargs)

    monkeypatch.setattr(operation, "held_by", held_by)
    s = Scenario()
    with pytest.raises(KeyboardInterrupt):
        locked(monkeypatch, s, server, "DSQL incident INC-1\nrollback\n")
    assert s.collects == 0
    assert server.locks == {} and server.rows == {}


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
    """The new test of G10-05: recent writes under a real rollback are a ✗ row in the preview, and
    force accepts them; the done screen says so (G10-08), the record keeps it forced."""
    s = writing()
    code, text = terminal(monkeypatch, s, "DSQL incident INC-1\nforce\n")
    assert code == 0 and s.freezes == 1 and s.applies[-1][2]["forced"]
    assert "  ✗ the application still writes to DSQL (its last change 16s ago)\n\n" + REASON + FORCE in text
    assert text.split(FORCE, 1)[1].startswith(DONE + "  ✗ accepted with force: the application's last writes to "
                                              "DSQL\n")
    _, raw = cutback(monkeypatch, writing(), "apply", force=True, reason="DSQL incident INC-1", as_json=True)
    assert "(changes committed in DSQL after the freeze stay there)" in raw
    # Not typed: the dry run's code, 1.
    s = writing()
    code, text = terminal(monkeypatch, s, "DSQL incident INC-1\nno\n")
    assert code == 1 and s.freezes == 0 and text.endswith(cancelled("no", "force") + again())


def test_a_check_force_does_not_accept_ends_it_after_the_checks(monkeypatch: pytest.MonkeyPatch) -> None:
    s = Scenario(target="other")
    code, text = terminal(monkeypatch, s, "force\nDSQL incident INC-1\nrollback\n")
    assert code == 2 and s.freezes == 0
    assert "Type" not in text and REASON not in text
    # Its refusal, said as one, with what to do and the command to roll back again; no preview
    # of what will not run (finding F19).
    assert text == ("refused: target.host is not the cluster the first init recorded\n"
                    "\n"
                    "next: [host] point target.host at the clone, then roll back again:\n"
                    "    dfr rollback\n")


def test_without_a_terminal_it_is_the_dry_run_and_records_it(monkeypatch: pytest.MonkeyPatch) -> None:
    """A pipe, or DFR_NO_PROMPT=1 in a terminal: no question; the dry run, recorded (S44); 0 when
    --apply would proceed, 1 when a check fails; no command with its confirmation (S4)."""
    s = Scenario()
    assert cutback(monkeypatch, s, "rollback")[0] == 0 and s.dry_runs == 1
    s = unverified()
    code, text = cutback(monkeypatch, s, "rollback")
    assert code == 1 and "Type" not in text and s.dry_runs == 1
    assert text.startswith("dry run: a rollback now would be refused (1 of 4 tables not proven equal)\n")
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
    assert text.startswith(DONE)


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
    assert text.startswith(DONE)


def test_apply_in_a_terminal_shows_the_screen_and_asks_only_rollback(monkeypatch: pytest.MonkeyPatch) -> None:
    """rank 9 of the 2026-12-09 CLI benchmark: the checks, the trust report and the plan of
    rollback alone, then the word; --reason gives the reason, so nothing else is asked."""
    s = Scenario()
    asked: list[list[str]] = []
    real = cutback_cmd.prompt.ask_for

    def ask_for(question: str, words: Any, **kwargs: Any) -> Any:
        asked.append(list(words))
        return real(question, words, **kwargs)

    monkeypatch.setattr(cutback_cmd.prompt, "ask_for", ask_for)
    code, text = terminal(monkeypatch, s, "rollback\n", mode="apply", reason="DSQL incident INC-1")
    assert code == 0 and s.freezes == 1 and asked == [["rollback"]]
    head, tail = text.split(ROLLBACK, 1)
    assert head == HEADER + "\n"
    assert "dry run" not in head and "next:" not in head and REASON not in text
    assert tail.startswith(DONE)
    assert s.applies[-1][2]["reason"] == "DSQL incident INC-1" and s.applies[-1][2]["mode"] == "apply"
    assert rendered_problems(text.replace(ROLLBACK, ROLLBACK + "rollback\n"), strict_width=True) == []


def test_apply_in_a_terminal_with_a_failing_check_and_no_force_is_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    """No force question: the flag form stays explicit. The refusal --apply gives without a
    terminal, exit 1, the same screen in both (one wording for one state): the ✗ row and its step
    (A-S1 of batch A's review). The forced command, a person's here and a script's with --yes,
    confirmed, is in the full rendering (the log): force is typed at the real rollback."""
    s = writing()
    code, text = terminal(monkeypatch, s, "force\nrollback\n", mode="apply", reason="DSQL incident INC-1")
    assert code == 1 and s.freezes == 0 and "Type" not in text
    assert text == ("refused: 1 check fails, and --force was not given\n"
                    "  ✗ the application still writes to DSQL (its last change 16s ago)\n"
                    "\n"
                    "next: [host] stop the application's writes to DSQL, then check again:\n"
                    "    dfr rollback\n")
    assert "--wait" not in text and "Or," not in text
    assert rendered_problems(text, strict_width=True) == []
    _, script = cutback(monkeypatch, writing(), "apply", reason="DSQL incident INC-1")
    assert script == text
    _, full = cutback(monkeypatch, writing(), "apply", reason="DSQL incident INC-1", verbose=True)
    assert "Or, accept it on purpose, confirmed:\n" \
           '    dfr rollback --apply --yes --force --reason "DSQL incident INC-1"\n' in full


def test_apply_in_a_terminal_offers_no_wait_for_a_failure_waiting_does_not_heal(monkeypatch: pytest.MonkeyPatch) -> None:
    """B-C3's offer is only for failures that pass by waiting: a dead letter keeps the dry run."""
    s = Scenario(dlq=(1, 1))
    code, text = terminal(monkeypatch, s, "", mode="apply", reason="DSQL incident INC-1")
    assert code == 1 and s.freezes == 0 and "--wait" not in text
    assert text.endswith("  ✗ 1 record was not applied (dead letters)\n\nnext: [host] see it:\n    dfr admin dlq\n")
    assert rendered_problems(text, strict_width=True) == []


def test_apply_force_in_a_terminal_asks_the_same_force_word(monkeypatch: pytest.MonkeyPatch) -> None:
    """G10-05: --apply --force in a terminal asks the same force word as the rollback alone, under
    the same preview with the ✗ row it accepts (UX-2 of batch A's review); --reason is the reason."""
    s = writing()
    code, text = terminal(monkeypatch, s, "force\n", mode="apply", force=True, reason="DSQL incident INC-1")
    assert code == 0 and s.freezes == 1 and REASON not in text and ROLLBACK not in text
    assert text.startswith(HEADER + "\n  ✗ the application still writes to DSQL (its last change 16s ago)\n\n"
                           + FORCE)
    assert text.split(FORCE, 1)[1].startswith(DONE + "  ✗ accepted with force: the application's last writes to "
                                              "DSQL\n")
    assert s.applies[-1][2]["forced"]
    assert rendered_problems(text.replace(FORCE, FORCE + "force\n"), strict_width=True) == []
    s = writing()
    code, text = terminal(monkeypatch, s, "rollback\n", mode="apply", force=True, reason="DSQL incident INC-1")
    assert code == 1 and s.freezes == 0
    assert text.endswith(cancelled("rollback", "force") + again('dfr rollback --apply --force --reason '
                                                                 '"DSQL incident INC-1"'))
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
    it without the pipe to be asked (the script's --yes form in the log); --yes is not refused
    (--json is, in its own words: the tests after this one)."""
    s = Scenario()
    out = _Piped()
    code, text = cutback(monkeypatch, s, "apply", stdin=Terminal(""), out=out, reason="DSQL incident INC-1",
                         **options)
    assert code == 2 and s.freezes == 0 and s.dry_runs == 0 and s.applies == []
    typed = (["--force"] if options.get("force") else [])
    tail = " --verify" if options.get("verify") else ""
    command = f'dfr rollback --apply {" ".join(typed) + " " if typed else ""}--reason "DSQL incident INC-1"{tail}'
    assert text == (
        "refused: --apply asks first, and stdout is a pipe\n"
        "\n"
        "next: [host] run it without the pipe to be asked:\n"
        f"    {command}\n")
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
    assert text.endswith(ROLLBACK + cancelled(answer, "rollback") + again('dfr rollback --apply --reason '
                                                                          '"DSQL incident INC-1"'))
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
    assert text.endswith(FINISH + cancelled("", "rollback") + again())


def test_the_dry_run_in_a_terminal_takes_the_writes_as_a_look(monkeypatch: pytest.MonkeyPatch) -> None:
    """The terminal's rollback refuses on writes still arriving (it asks force); --dry-run in the
    same terminal passes with a look, asks nothing and records its row (D41, S44)."""
    s = writing()
    code, text = terminal(monkeypatch, s, "", mode="dry-run")
    assert code == 0 and s.dry_runs == 1 and "Type" not in text
    # G10-03: the look is in the log; next: says the day and the condition.
    assert text == ("dry run: a rollback would go ahead (every table matches DSQL)\n"
                    "\n"
                    "next: [host] only on a rollback day, once the application stops writing:\n"
                    "    dfr rollback\n")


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

FINISH = "Type rollback to finish the rollback (Enter cancels): "
# What is left, where (the header names the Region and account, row 1 the database).
FINISHING = ("would finish the rollback in ap-northeast-2, account 111122223333:\n"
             "  database  db becomes the application's\n")


def test_a_frozen_target_with_steps_left_offers_to_finish_them(monkeypatch: pytest.MonkeyPatch) -> None:
    """What is left, then the word; typed, the steps left are done as --apply does them, with the
    reason the unfinished rollback recorded, and nothing is frozen twice."""
    s = Scenario(frozen=True, saved=[trigger("orders_bi")])
    s.applies = [[cutback_cmd.datetime.now(cutback_cmd.timezone.utc), None, {"reason": "DSQL incident INC-1"}]]
    code, text = terminal(monkeypatch, s, "rollback\n")
    head, tail = text.split(FINISH, 1)
    assert head == (FINISHING + "  trigger   app.orders_bi created again\n"
                    "  record    the rollback as finished\n"
                    "\n"
                    "  ! 1 trigger would run as dfr_admin@%, not as its definer\n"
                    "\n")
    assert "dry run" not in head and "next:" not in head and REASON not in text
    assert code == 0 and len(s.applies) == 2 and s.applies[-1][1] is not None
    assert s.applies[-1][2]["reason"] == "DSQL incident INC-1" and s.recorded == []
    assert tail.startswith(DONE)


@pytest.mark.parametrize("answer", ["", "yes", "finish"])
def test_a_frozen_target_not_finished_without_the_word(monkeypatch: pytest.MonkeyPatch, answer: str) -> None:
    s = Scenario(frozen=True, saved=[trigger("orders_bi")])
    code, text = terminal(monkeypatch, s, f"{answer}\n")
    assert code == 0 and len(s.applies) == 1 and s.recorded == []
    assert text.endswith(FINISH + cancelled(answer, "rollback") + again())


def test_a_finished_rollback_in_a_terminal_asks_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    s = completed()
    code, text = terminal(monkeypatch, s, "rollback\n")
    assert code == 0 and "Type" not in text and len(s.applies) == 1 and s.recorded == []
    assert text.startswith("nothing to do: the rollback finished at ")


# --------------------------------------------------------------------------- --verify (decision 2)

VERIFY_FIRST = "Type verify"


def recording_verify(s: Scenario, calls: list[Any]) -> Any:
    def run_verify(cfg: Any, services: Any, *, tables: Any, out: Any, **kwargs: Any) -> int:
        calls.append(tables)
        out.write(json.dumps({"tables": [{"table": k, "ok": True} for k in sorted(s.entries)]}))
        return 0
    return run_verify


@pytest.mark.parametrize("mode", ["rollback", "dry-run"])
def test_rollback_verify_in_a_terminal_compares_without_asking(monkeypatch: pytest.MonkeyPatch, mode: str) -> None:
    """Decision 2 (S38's question removed): in a terminal, rollback --verify compares at once (it
    records only each table's result), then the rollback's preview and its questions, or the dry
    run, go on."""
    s = Scenario()
    calls: list[Any] = []
    answers = "DSQL incident INC-1\nrollback\n" if mode == "rollback" else ""
    code, text = terminal_with(monkeypatch, s, answers, recording_verify(s, calls), gate=Gate("ask"), verify=True,
                               mode=mode)
    assert code == 0 and calls == [None] and VERIFY_FIRST not in text
    if mode == "rollback":
        assert s.freezes == 1 and s.recorded == [] and text.startswith(HEADER + "\n" + REASON + ROLLBACK)
    else:
        assert s.freezes == 0 and s.dry_runs == 1 and text.startswith("dry run: a rollback would go ahead")


@pytest.mark.parametrize("answer", ["", "yes", "Rollback"])
def test_rollback_verify_cancelled_freezes_nothing_and_records_nothing(monkeypatch: pytest.MonkeyPatch,
                                                                       answer: str) -> None:
    """The comparison records only its results (run_verify's); a cancel at the word records no
    rollback row, and freezes nothing."""
    s = Scenario()
    calls: list[Any] = []
    code, text = terminal_with(monkeypatch, s, f"DSQL incident INC-1\n{answer}\n", recording_verify(s, calls),
                               gate=Gate("ask"), verify=True)
    assert code == 0 and text.endswith(ROLLBACK + cancelled(answer, "rollback") + again())
    assert calls == [None] and s.recorded == [] and s.freezes == 0


@pytest.mark.parametrize("as_json", [False, True])
def test_rollback_verify_without_a_terminal_runs_the_dry_run(monkeypatch: pytest.MonkeyPatch, as_json: bool) -> None:
    """No terminal and no --yes (or --json): --verify asks nothing (decision 2 of 2026-12-18, and
    the applied default that a command that no longer asks just runs): it compares, then the dry
    run's screen or document; nothing frozen or recorded but the dry run's row (exit 0)."""
    s = Scenario()
    calls: list[Any] = []
    monkeypatch.setattr(verify_cmd, "run_verify", recording_verify(s, calls))
    code, text = cutback(monkeypatch, s, "rollback", as_json=as_json, verify=True, gate=Gate("preview"))
    assert code == 0 and calls == [None] and s.dry_runs == 1 and s.freezes == 0
    assert "Type verify" not in text and "no terminal to ask in" not in text
    if as_json:
        document = json.loads(text)
        assert document["exit_code"] == 0 and document["mode"] == "dry-run"
        assert "previewed" not in document.get("data", {}) and document["verify"] is not None
        return
    assert text.startswith("dry run: a rollback would go ahead")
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
    assert text.startswith("dry run: the rollback is not finished: replication is frozen, 1 step is left\n")


def test_the_dry_run_row_holds_the_document(monkeypatch: pytest.MonkeyPatch) -> None:
    """The audit row is the report as the drill's was: the checks, the trust report, the time."""
    s = writing()
    cutback(monkeypatch, s, "dry-run")
    [(kind, document)] = s.recorded
    assert kind == cutback_log.DRY_RUN and document["mode"] == "dry-run" and document["duration_seconds"] == 4.0
    assert {"checks", "trust", "sequences", "triggers", "lag", "writes", "by"} <= set(document)
    [writes] = [c for c in document["checks"] if c["label"] == "writes"]
    assert (writes["state"], writes["on_apply"]) == ("warn", "fail")


def test_a_stale_match_is_a_row_before_the_questions(monkeypatch: pytest.MonkeyPatch) -> None:
    """G10-05: a match older than VERIFY_STALE_HOURS passes the check, and is a ! row to see before
    the word; nothing is verified for it. The dry run's next: is its comparison."""
    stale = cutback_cmd.VERIFY_STALE_HOURS + 1
    s = Scenario(entries={**Scenario().entries, "app.orders": matched(stale)})
    verified: list[str] = []
    code, text = terminal(monkeypatch, s, "DSQL incident INC-1\nrollback\n", verified=verified)
    assert code == 0 and verified == [] and s.freezes == 1
    assert text.startswith(HEADER + "\n  ! 1 table last matched DSQL over 24h ago\n\n" + REASON + ROLLBACK)
    code, text = cutback(monkeypatch, Scenario(entries={**Scenario().entries, "app.orders": matched(stale)}))
    assert code == 0 and text == ("dry run: a rollback would go ahead (every table matches DSQL)\n"
                                  "  ! 1 table last matched DSQL over 24h ago\n"
                                  "\n"
                                  "next: [host] compare it with DSQL again:\n"
                                  "    dfr verify --tables app.orders\n")
    # Every table stale (verification stalled for a day): the --tables list would leave the
    # screen's 76 cells, so next: compares every table, one command, no copy block (F1). The
    # JSON's item keeps the list.
    from dsql_fallback_replicator.mapping.model import Classification

    from .test_cutback_output import mapping

    ecommerce = ["ecommerce.categories", "ecommerce.inventory", "ecommerce.order_items", "ecommerce.orders",
                 "ecommerce.product_media", "ecommerce.products", "ecommerce.users"]
    every = Scenario(tables=[mapping(k, Classification.OK) for k in ecommerce],
                     entries={k: matched(stale) for k in ecommerce})
    code, text = cutback(monkeypatch, every)
    assert code == 0 and text.splitlines()[1:] == ["  ! 7 tables last matched DSQL over 24h ago",
                                                   "",
                                                   "next: [host] compare every table with DSQL again:",
                                                   "    dfr verify"]
    assert "-- copy from here" not in text and rendered_problems(text, strict_width=True) == []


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
    # The rollback's questions are one line each (G10-05): the preview's header and its database
    # row name the target (test_a_clean_target_asks_the_reason_then_the_word).
    for question in (cutback_cmd.ROLLBACK_QUESTION, cutback_cmd.FORCE_QUESTION, cutback_cmd.FINISH_QUESTION,
                     cutback_cmd.REASON_QUESTION):
        assert "{" not in question and len(question) + 2 <= cutback_cmd.prompt.QUESTION_MAX, question


def _long_config(host: str) -> Any:
    from dsql_fallback_replicator.config.model import ReplicatorConfig

    return ReplicatorConfig.model_validate({
        "source": {"cluster_id": "abc", "cdc_stream_id": "str-1",
                   "kinesis_stream_arn": "arn:aws:kinesis:ap-northeast-2:111122223333:stream/dfr"},
        "target": {"engine": "aurora-mysql", "host": host, "database": "app",
                   "credentials": {"secret_arn": "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:dfr"}}})


def test_a_63_character_cluster_id_stands_whole_within_76_columns(monkeypatch: pytest.MonkeyPatch) -> None:
    """The longest RDS identifier: every line of the rollback's screens within 76 columns but the
    id alone at column 15 and the endpoint under next: (one word each, STYLE's one-word
    exemption), the id never split: too long for its row, it stands alone on the next line at
    column 15 (G10-05); the place ``Region, account N`` whole
    in the header; the done line then says "the target" (the endpoint names it). The unfreeze
    question still names it whole within 76 columns."""
    from dsql_fallback_replicator.cli.admin_meta import named_target
    from dsql_fallback_replicator.cli.report import question_lines

    cluster = "a" + "b1-" * 20 + "cd"
    assert len(cluster) == 63
    host = f"{cluster}.cluster-c1a2b3c4d5e6.ap-northeast-2.rds.amazonaws.com"
    monkeypatch.setattr(__import__(__name__, fromlist=["config"]), "config", lambda *a, **k: _long_config(host))
    code, text = terminal(monkeypatch, Scenario(), "DSQL incident INC-1\nrollback\n")
    assert code == 0
    lines = text.replace(REASON, REASON + "\n").replace(ROLLBACK, ROLLBACK + "\n").splitlines()
    assert lines[:5] == ["would change in ap-northeast-2, account 111122223333 (cannot be undone):",
                         "  database", f"               {cluster}", "               becomes the application's",
                         "  replication  frozen; what DSQL commits after that stays in DSQL"]
    assert "done: the target is the application's database now" in lines and lines[-1] == f"    {host}"
    assert all(len(line) <= 76 for line in lines[:-1] if line.strip() != cluster), lines
    target = named_target(_named_config(host))
    question = question_lines(f"Type yes to lift the freeze on {target}").rstrip().split("\n")
    assert all(len(line) <= 76 for line in question) and any(cluster in line for line in question), question
