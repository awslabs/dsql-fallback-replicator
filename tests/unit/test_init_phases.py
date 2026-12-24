# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""init's two phases (design S14, S33, §3.5, §7.1): the would-change list and its digest, the
check phase that writes nothing, the question in a terminal, the preview without one, the apply
order and what an apply phase that stops says. init runs for real through ``test_init_frozen``'s
harness; ``tests/integration/test_init_phases.py`` runs it against the databases."""

from __future__ import annotations

import io
import json
from dataclasses import dataclass, field
from datetime import timedelta
from pathlib import Path
from typing import Any

import mysql.connector
import pytest

from dsql_fallback_replicator import activity, host_state
from dsql_fallback_replicator.cli import check_cmd, init_cmd, start_cmd
from dsql_fallback_replicator.cli.init_cmd import (BASELINE_KEY, CHANGED_SINCE_SHOWN, IN_DSQL, Change, change_lines,
                                                   changes_digest, would_change_section)
from dsql_fallback_replicator.cli.output import cells, when
from dsql_fallback_replicator.cli.prompt import Gate
from dsql_fallback_replicator.meta import schema
from dsql_fallback_replicator.meta.init_record import InitRecord
from dsql_fallback_replicator.runnable import HOST_CONFIG
from dsql_fallback_replicator.supervisor import canary

from .runnable_checks import rendered_problems
from .test_init_frozen import NOW, PASSED, Target, harness, lines
from .test_init_report import HANDS_ON, clean

HOST = "db.cluster-x.ap-northeast-2.rds.amazonaws.com"
WRITES = ("INSERT", "UPDATE", "DELETE", "DROP", "CREATE", "ALTER", "GRANT", "REPLACE")


@dataclass
class Written:
    """What init writes besides the target's statements: status_cache keys, catalogs, the canary."""

    log: list[tuple[str, Any]] = field(default_factory=list)
    canary_ready: bool = True
    canary_schema: bool = True          # the canary's schema is in DSQL (re-test Q-52)

    @property
    def patches(self) -> tuple[tuple[Any, str, Any], ...]:
        return ((init_cmd, "put_status", lambda db, key, value: self.log.append(("status", key))),
                (init_cmd, "save_catalog", lambda db, catalog: self.log.append(("catalog", catalog.side))),
                (init_cmd.canary, "ensure_table", lambda db, s: self.log.append(("canary", s)) or True),
                (init_cmd.canary, "table_ready", lambda db, s: self.canary_ready),
                (init_cmd.canary, "schema_exists", lambda db, s: self.canary_schema))


@pytest.fixture
def written() -> Written:
    return Written()


@pytest.fixture
def init(monkeypatch: pytest.MonkeyPatch, written: Written) -> Any:
    run = harness(monkeypatch)

    def init(target: Target, *args: Any, patches: tuple[Any, ...] = (), **kwargs: Any) -> tuple[int, str]:
        return run(target, *args, patches=(*written.patches, *patches), **kwargs)

    return init


class Terminal(io.StringIO):
    def isatty(self) -> bool:
        return True


def ask(word: str) -> tuple[Gate, Terminal]:
    screen = Terminal()
    return Gate("ask", Terminal(word + "\n"), screen), screen


def target_writes(target: Target) -> list[str]:
    return [s for s in target.sql if s.lstrip().split(" ", 1)[0].upper() in WRITES]


# --------------------------------------------------------------------------- the list and its digest


def test_the_digest_is_of_where_what_and_names_in_any_order() -> None:
    a = Change("DSQL", "create the canary table dfr._dfr_canary")
    b = Change(HOST, "save and drop 2 MySQL triggers", ("app.orders.t1", "app.orders.t2"))
    digest = changes_digest([a, b])
    assert len(digest) == 16 and int(digest, 16) >= 0
    assert changes_digest([b, a]) == digest
    assert changes_digest([a, Change(b.where, b.what, b.names, verbose=True)]) == digest     # not of verbose
    assert changes_digest([a, Change(b.where, b.what, ("app.orders.t1", "app.orders.t3"))]) != digest
    assert changes_digest([]) != digest
    assert Change.from_json(json.loads(json.dumps(b.as_json()))) == b


def test_the_list_groups_by_where_and_lists_five_names_by_default() -> None:
    names = tuple(f"app.orders.trigger_number_{n}" for n in range(7))
    changes = [Change("DSQL", "create the canary table dfr._dfr_canary"),
               Change(HOST, "create _dfr_meta (schema version 2)"),
               Change(HOST, "cache the catalogs", verbose=True),
               Change(HOST, "save and drop 7 MySQL triggers (a rollback creates them again)", names)]
    text = change_lines(changes)
    assert text[:4] == ["  in DSQL", "    create the canary table dfr._dfr_canary", f"  on {HOST}",
                        "    create _dfr_meta (schema version 2)"]
    assert "    cache the catalogs" not in text and "    cache the catalogs" in change_lines(changes, verbose=True)
    joined = " ".join(" ".join(text).split())
    assert "trigger_number_4 and 2 more (--verbose lists them)" in joined and "trigger_number_5" not in joined
    assert "trigger_number_6" in " ".join(change_lines(changes, verbose=True))
    assert all(len(line) <= 76 for line in text + change_lines(changes, verbose=True))
    assert would_change_section([]) == ("init would change:", ["  nothing"])
    # Only --verbose shows them: the default screen does not say "nothing" (init still writes them).
    assert would_change_section([changes[2]]) == ("init would change:",
                                                  ["  init's own records only (--verbose lists them)"])


def test_the_target_heading_is_the_clone_on_one_line_in_init_check_and_start() -> None:
    """The re-test's P-6: the heading named the target by its 74-character endpoint, ``on`` alone
    above it (check, start) or 79 columns (init). With clone_of it is the clone and its original,
    one line in each of the three lists; a host without a name wraps, never past 76."""
    cfg = clean(target={"host": HANDS_ON, "clone_of": "app-original-auroramysql"})
    place = cfg.target.place()
    changes = [Change(IN_DSQL, "create the canary table dfr._dfr_canary"),
               Change(place, "create _dfr_meta (schema version 2)")]
    heading = "  on the clone dfr-example-fallback of app-original-auroramysql"
    for shown in (change_lines(changes), check_cmd.would_change_lines([c.as_json() for c in changes]),
                  start_cmd.change_lines([c.as_json() for c in changes], host=None, verbose=False)):
        assert shown[2] == heading, shown
        assert all(cells(line) <= 76 for line in shown), shown
    assert change_lines([Change(HANDS_ON, "create _dfr_meta")])[:2] == ["  on", f"    {HANDS_ON}"]


def test_the_canary_and_the_schema_say_what_they_would_change() -> None:
    class Db:
        def __init__(self, *answers: Any) -> None:
            self.answers, self.sql, self.rolled = list(answers), [], 0

        def fetchone(self, sql: str, params: Any = ()) -> Any:
            self.sql.append(sql)
            return self.answers.pop(0)

        def rollback(self) -> None:
            self.rolled += 1

    for answers, ready in [((None,), False), (((1,), None), False), (((1,), (1,)), True)]:
        db = Db(*answers)
        assert canary.table_ready(db, "dfr") is ready  # type: ignore[arg-type]
        assert db.rolled == 1 and all(s.startswith("SELECT") for s in db.sql)
    # The schema the list names when it is missing (re-test Q-52): read only, then a rollback.
    for answer, there in [((1,), True), (None, False)]:
        db = Db(answer)
        assert canary.schema_exists(db, "dfr") is there  # type: ignore[arg-type]
        assert db.rolled == 1 and db.sql == ["SELECT 1 FROM information_schema.schemata WHERE schema_name = %s"]
    latest = schema.latest_version()
    assert schema.change_text(0) == f"create _dfr_meta (schema version {latest})"
    # One way (qw13 of the 2026-12-09 CLI benchmark): there is no downgrade.
    assert schema.change_text(latest - 1) == \
        f"migrate _dfr_meta from {latest - 1} to {latest}, one way: an older version cannot read it after"
    assert schema.change_text(latest - 1).startswith(schema.MIGRATE_PREFIX)
    assert not schema.change_text(0).startswith(schema.MIGRATE_PREFIX)
    assert schema.change_text(latest) is None


# --------------------------------------------------------------------------- the check phase


def test_the_preview_without_a_terminal_writes_nothing_and_names_the_confirmed_command(
        init: Any, written: Written) -> None:
    target = Target(consumed=False)
    out = io.StringIO()
    code, _ = init(target, clean(), label=HOST_CONFIG, gate=Gate("preview", out=out))
    text = out.getvalue()
    assert code == 2
    assert target_writes(target) == [] and target.outcomes == [] and written.log == [] and target.dropped == []
    # The 2026-12-18 redesign: line 1 says why nothing changed; the verdict follows it.
    assert text.splitlines()[:2] == ["dry run: nothing changed (no terminal to ask in)",
                                     "init would pass; dfr start would start replication"]
    assert "init would change:" in text and "      app.orders_audit" in text.splitlines()
    assert "Has the migration from Aurora to DSQL finished? The target is" in text
    # F18 (the 2026-12-07 output review): the changes are the ones shown above; no More: line.
    # A dry run's next: gives the question's offer alone (no ", confirmed": line 1 says it is a dry run).
    assert text.splitlines()[-3:] == ["", "next: [host] confirm the migration has finished and make the changes above:",
                                      "    dfr init --confirm-migration-complete --yes"]
    assert "More:" not in text                              # no lone "confirmed:" (V2-03) either
    assert rendered_problems(text, strict_width=True) == []


def test_with_json_in_a_terminal_it_previews_and_asks_nothing(init: Any, written: Written) -> None:
    gate, screen = ask("yes")
    target = Target(consumed=False)
    code, text = init(target, clean(), label=HOST_CONFIG, gate=gate, as_json=True, forward_cdc_stopped=True)
    document = json.loads(text)
    assert code == 2 and screen.getvalue() == "" and written.log == [] and target.dropped == []
    assert document["data"]["previewed"] is True and document["data"]["phase"] == "check"
    assert [c["text"] for c in document["next"]["commands"]] == ["dfr init --confirm-migration-complete --yes"]
    assert document["next"]["commands"][0]["confirmed"] is True
    assert "record that init passed" in {c["what"] for c in document["data"]["would_change"]}


# --------------------------------------------------------------------------- the question


def test_enter_at_the_question_changes_nothing(init: Any, written: Written) -> None:
    gate, screen = ask("")
    target = Target(consumed=False)
    code, text = init(target, clean(), label=HOST_CONFIG, gate=gate)
    assert code == 0 and text == "" and written.log == [] and target.outcomes == [] and target.dropped == []
    shown = " ".join(screen.getvalue().split())
    assert "save and drop 1 MySQL trigger (a rollback creates it again)" in shown
    assert ("Type yes to confirm the migration has finished and make the changes above, or press Enter to "
            "stop:") in shown
    assert screen.getvalue().endswith("cancelled: nothing changed (got an empty line, not yes)\n")


def test_in_a_terminal_a_note_shows_once(init: Any, written: Written, monkeypatch: pytest.MonkeyPatch) -> None:
    """F3 (the 2026-12-07 output review), then rule 55 of the 2026-12-18 redesign: a note with a
    command shows on no screen, neither the preview nor the result; the record holds each screen's
    full rendering, the preview's and the result's."""
    monkeypatch.setattr(activity, "_kept", [])
    gate, screen = ask("yes")
    code, text = init(Target(consumed=False, triggers=()), clean(), label=HOST_CONFIG, gate=gate,
                      forward_cdc_stopped=True)
    assert code == 0, text
    assert "· notices" not in screen.getvalue() and "sns_topic_arn" not in screen.getvalue()
    assert "· notices" not in text and "sns_topic_arn" not in text
    assert activity.kept_text().count("· notices         no SNS topic") == 2
    # Without a terminal the preview is the only screen: the record keeps the note, not the screen.
    out = io.StringIO()
    init(Target(consumed=False, triggers=()), clean(), label=HOST_CONFIG, gate=Gate("preview", out=out),
         forward_cdc_stopped=True)
    assert "· notices" not in out.getvalue()
    assert activity.kept_text().count("· notices         no SNS topic") == 1


def test_yes_applies_what_was_shown_without_counting_again(init: Any, written: Written) -> None:
    gate, _ = ask("yes")
    order: list[str] = []
    target = Target(consumed=False)
    code, text = init(target, clean(), label=HOST_CONFIG, gate=gate, order=order, verbose=True)
    assert code == 0, text
    assert order.count("counted") == 1                          # the counts of the preview, not again
    assert target.dropped == ["DROP TRIGGER IF EXISTS `app`.`orders_audit`"]
    assert ("status", BASELINE_KEY) in written.log and ("catalog", "dsql") in written.log
    assert [outcome["passed"] for outcome in target.outcomes] == [True]
    assert "✓ migration complete (confirmed)" in lines(text)    # the word confirmed it
    assert "✓ baseline row counts match in 1 table" in lines(text)


def test_a_later_init_asks_to_record_it(init: Any) -> None:
    gate, screen = ask("yes")
    code, _ = init(Target(triggers=()), clean(), label=HOST_CONFIG, gate=gate)
    assert code == 0
    assert "Type yes to make the changes above, or press Enter to stop: " in screen.getvalue()   # F18
    assert "  init's own records only (--verbose lists them)" in screen.getvalue().splitlines()
    assert "Has the migration" not in screen.getvalue()


def test_a_failing_check_phase_asks_nothing_and_writes_nothing(init: Any, written: Written) -> None:
    gate, screen = ask("yes")
    target = Target(consumed=False)
    code, text = init(target, clean(), label=HOST_CONFIG, gate=gate, dsql_down=True, forward_cdc_stopped=True)
    assert code == 1 and screen.getvalue() == ""
    assert text.splitlines()[0] == "init failed: 1 item blocks it"
    assert written.log == [] and target.outcomes == [] and target_writes(target) == []


def test_after_a_drop_of_this_target_the_preview_says_so_first(init: Any, tmp_path: Path,
                                                                monkeypatch: pytest.MonkeyPatch) -> None:
    dropped = NOW - timedelta(hours=3)
    host_state.write_drop_marker(tmp_path, host_state.DropMarker(dropped, "dba", True, HOST, 3306, "app"))
    monkeypatch.setenv("DFR_STATE_DIR", str(tmp_path))
    out = io.StringIO()
    init(Target(consumed=False, triggers=()), clean(), label=HOST_CONFIG, gate=Gate("preview", out=out))
    assert " ".join(out.getvalue().split()).startswith(
        "dry run: nothing changed (no terminal to ask in) the replication state of this target was dropped "
        f"at {when(dropped, NOW, ago=False)}: init prepares it from scratch init would pass")
    out = io.StringIO()                         # an init that passed after the drop ends it
    later = Target(consumed=False, triggers=(), record=InitRecord(NOW - timedelta(minutes=5), "0.1.0", None, {}))
    init(later, clean(), label=HOST_CONFIG, gate=Gate("preview", out=out))
    assert "was dropped at" not in out.getvalue()


# --------------------------------------------------------------------------- the apply phase


def test_a_digest_that_differs_writes_nothing(init: Any, written: Written) -> None:
    target = Target(consumed=False)
    code, text = init(target, clean(), label=HOST_CONFIG, forward_cdc_stopped=True, expect="0123456789abcdef",
                      as_json=True)
    document = json.loads(text)
    assert code == 2 and document["data"]["code"] == CHANGED_SINCE_SHOWN
    assert document["verdict"] == "what init would change changed since it was shown; nothing was written"
    assert document["sections"][0]["title"] == "init would change now:"
    assert [c["text"] for c in document["next"]["commands"]] == ["dfr init --confirm-migration-complete"]
    assert written.log == [] and target.outcomes == [] and target.dropped == []
    # With the digest the preview showed, it goes on.
    _, shown = init(Target(consumed=False), clean(), label=HOST_CONFIG, forward_cdc_stopped=True, as_json=True,
                    gate=Gate("preview"))
    digest = json.loads(shown)["data"]["digest"]
    target = Target(consumed=False)
    code, text = init(target, clean(), label=HOST_CONFIG, forward_cdc_stopped=True, expect=digest)
    assert code == 0 and target.dropped, text


def test_start_s_child_names_dfr_start(init: Any) -> None:
    """--again start (S41): the remedies say dfr start, which takes no --strict."""
    code, text = init(Target(consumed=False), clean(), label=HOST_CONFIG, accept_baseline_mismatch=True,
                      strict=True, again="start")
    assert code == 1                                              # the migration: start asks it itself
    assert "    dfr start --accept-row-count-mismatch" in text.splitlines()


def test_the_apply_order_and_what_a_stop_says(init: Any, written: Written,
                                             monkeypatch: pytest.MonkeyPatch) -> None:
    """The writes in S14's order: the canary first, the records, the trigger drop last but the
    outcome. A step that fails stops it: what was written before it, and the earlier pass withdrawn."""
    def refused(db: Any, found: Any) -> Any:
        raise mysql.connector.ProgrammingError(msg="TRIGGER command denied", errno=1142)

    written.canary_ready = False
    target = Target(consumed=False, record=PASSED)
    code, text = init(target, clean(), label=HOST_CONFIG, forward_cdc_stopped=True, patches=(
        (init_cmd.triggers, "save_and_drop", refused),
        (init_cmd.init_record, "read", lambda db: None if target.outcomes else target.record)))
    assert code == 1, text
    screen = text.splitlines()
    assert screen[0] == "init stopped: triggers"
    assert "cannot save and drop the triggers: 1142: TRIGGER command denied" in " ".join(text.split()), text
    at = screen.index("written before it stopped:")
    assert screen[at + 1:at + 4] == ["  created the canary table dfr._dfr_canary in DSQL",
                                     "  cached the catalogs", "  recorded the row counts"]
    assert f"the pass of {when(PASSED.passed_at, NOW, ago=False)} is withdrawn: replication does not start until" in \
        " ".join(screen)
    assert [o["passed"] for o in target.outcomes] == [False]
    assert written.log == [("canary", "dfr"), ("catalog", "dsql"), ("catalog", "target"), ("status", BASELINE_KEY)]
    assert rendered_problems(text, strict_width=True) == []


def test_the_list_names_the_canary_schema_init_creates(init: Any, written: Written,
                                                      monkeypatch: pytest.MonkeyPatch) -> None:
    """Re-test Q-52: the list a yes confirms said "create the canary table dfr._dfr_canary" when init
    also created the schema dfr in DSQL (CREATE SCHEMA). It names the schema now, and so does the
    line of what was written; the digest covers it."""
    def refused(db: Any, found: Any) -> Any:
        raise mysql.connector.ProgrammingError(msg="TRIGGER command denied", errno=1142)

    written.canary_ready, written.canary_schema = False, False
    out = io.StringIO()
    init(Target(consumed=False), clean(), label=HOST_CONFIG, gate=Gate("preview", out=out), forward_cdc_stopped=True)
    shown = out.getvalue().splitlines()
    assert shown[shown.index("  in DSQL") + 1] == "    create the schema dfr and its canary table dfr._dfr_canary"
    target = Target(consumed=False, record=PASSED)
    code, text = init(target, clean(), label=HOST_CONFIG, forward_cdc_stopped=True, patches=(
        (init_cmd.triggers, "save_and_drop", refused),
        (init_cmd.init_record, "read", lambda db: None if target.outcomes else target.record)))
    assert code == 1, text
    screen = text.splitlines()
    at = screen.index("written before it stopped:")
    assert screen[at + 1] == "  created the schema dfr and its canary table dfr._dfr_canary in DSQL"
    assert rendered_problems(text, strict_width=True) == []


def test_a_ctrl_c_in_the_apply_phase_withdraws_the_earlier_pass_too(init: Any) -> None:
    """A Ctrl-C (or a hangup, a KeyboardInterrupt too) between the writes left the earlier pass on
    record, although a failure at the same write withdraws it."""
    def cut(db: Any, found: Any) -> Any:
        raise KeyboardInterrupt

    target = Target(consumed=False, record=PASSED)
    with pytest.raises(KeyboardInterrupt):
        init(target, clean(), label=HOST_CONFIG, forward_cdc_stopped=True,
             patches=((init_cmd.triggers, "save_and_drop", cut),))
    assert [o["passed"] for o in target.outcomes] == [False]


def test_a_stop_whose_withdrawal_loses_the_connection_is_still_reported(init: Any) -> None:
    """The withdrawal after a stop is a write too: a connection lost there is not a crash, and the
    report claims no withdrawal."""
    def refused(db: Any, found: Any) -> Any:
        raise mysql.connector.ProgrammingError(msg="TRIGGER command denied", errno=1142)

    def lost(db: Any, **_: Any) -> None:
        raise mysql.connector.OperationalError(msg="Lost connection to MySQL server during query", errno=2013)

    code, text = init(Target(consumed=False, record=PASSED), clean(), label=HOST_CONFIG, forward_cdc_stopped=True,
                      patches=((init_cmd.triggers, "save_and_drop", refused),
                               (init_cmd.init_record, "record_outcome", lost)))
    assert code == 1, text
    assert text.splitlines()[0] == "init stopped: triggers" and "written before it stopped:" in text
    assert "is withdrawn" not in text


def test_dsql_out_of_reach_after_the_start_still_applies_the_target_part(init: Any, written: Written) -> None:
    """D28: an upgrade that migrates _dfr_meta must not need DSQL; the record stays (passed False)."""
    target = Target(triggers=())
    code, _ = init(target, clean(), label=HOST_CONFIG, dsql_down=True)
    assert code == 3
    assert [(o["passed"], o["started"]) for o in target.outcomes] == [(False, True)]
    assert all(kind != "canary" for kind, _ in written.log)


def test_without_counts_nothing_is_counted(monkeypatch: pytest.MonkeyPatch, written: Written) -> None:
    """``counts=False`` (start's check child, a prepared target): no row is counted, and a note says
    why; given the counts the check phase showed, the apply phase records them as counted."""
    order: list[str] = []
    real = init_cmd.init_report
    monkeypatch.setattr(init_cmd, "init_report", lambda *a, **k: real(*a, **{**k, "counts": False}))
    run = harness(monkeypatch)
    code, text = run(Target(consumed=False, triggers=()), clean(), forward_cdc_stopped=True, order=order,
                     verbose=True, patches=written.patches)
    assert code == 0 and order.count("counted") == 0, text
    assert "· baseline the row counts are not counted here" in " ".join(lines(text))
    assert ("status", BASELINE_KEY) not in written.log
    counted = {"tables": 1, "differ": [], "accepted": False}
    monkeypatch.setattr(init_cmd, "init_report", lambda *a, **k: real(*a, **{**k, "counts": False,
                                                                           "counted": counted}))
    code, text = run(Target(consumed=False, triggers=()), clean(), forward_cdc_stopped=True, order=order,
                     verbose=True, patches=written.patches)
    assert code == 0 and order.count("counted") == 0
    assert "✓ baseline row counts match in 1 table" in lines(text)
    assert ("status", BASELINE_KEY) in written.log


def test_the_check_phase_without_the_migration_confirmed_lists_what_the_confirmed_init_changes(
        monkeypatch: pytest.MonkeyPatch, written: Written) -> None:
    """dfr check and start's check child run the check phase without --confirm-migration-complete
    (start asks it, then gives it to its init child with the digest shown, S33): the migration's
    item must not change the list, the triggers and the outcome included, or every first start
    would stop at changed_since_shown."""
    real = init_cmd.init_report
    monkeypatch.setattr(init_cmd, "init_report", lambda *a, **k: real(*a, **{**k, "phase": "check"}))
    run = harness(monkeypatch)
    _, text = run(Target(consumed=False), clean(), label=HOST_CONFIG, as_json=True, patches=written.patches)
    unconfirmed = json.loads(text)["data"]
    _, text = run(Target(consumed=False), clean(), label=HOST_CONFIG, as_json=True, forward_cdc_stopped=True,
                  patches=written.patches)
    confirmed = json.loads(text)["data"]
    assert unconfirmed["blocked"] is True and confirmed["blocked"] is False
    assert unconfirmed["would_change"] == confirmed["would_change"]
    assert unconfirmed["digest"] == confirmed["digest"]
    # schema.trigger, as the teardown and admin state drop name them (re-test P-27).
    assert any(c["names"] == ["app.orders_audit"] for c in unconfirmed["would_change"])
    assert "record that init passed" in {c["what"] for c in unconfirmed["would_change"]}
    assert written.log == [] and "DROP TRIGGER" not in " ".join(text.split())
    monkeypatch.setattr(init_cmd, "init_report", real)
    target = Target(consumed=False)
    code, text = run(target, clean(), label=HOST_CONFIG, forward_cdc_stopped=True, expect=unconfirmed["digest"],
                     patches=written.patches)
    assert code == 0 and target.dropped, text
    assert [outcome["passed"] for outcome in target.outcomes] == [True]
