# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Scheduling of continuous verification rounds (D70): a round paused because replication fell
behind, or stopped by an error, goes on with the tables it has not compared yet.

Reloads and resets (H25, H26, D44): the tables not verified since their reload come first, a
table a resync reloads waits for the reload, a re-check that leaves nothing to record compares
the table again at once, and the state names the table being compared with its rows.

Tables set aside for their re-check (D94, the retest of 2026-12-23) wait through a pause, are
compared again when their mapping changed, and a re-check that fails counts only against the
table that fails (D72)."""

from __future__ import annotations

import logging
import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Optional

import pytest

from dsql_fallback_replicator.apply.encoding import EncodePolicy
from dsql_fallback_replicator.config.model import MappingConfig
from dsql_fallback_replicator.mapping.derive import derive_mappings
from dsql_fallback_replicator.meta import checkpoint
from dsql_fallback_replicator.meta.trust import VERIFY_CURRENT, TableTrust
from dsql_fallback_replicator.source.retention import ShardProgress
from dsql_fallback_replicator.supervisor import verify as verify_mod
from dsql_fallback_replicator.supervisor.catalog_refresh import CatalogState
from dsql_fallback_replicator.supervisor.verify import ContinuousVerifier, VerifySettings
from dsql_fallback_replicator.target.catalog import CatalogSnapshot
from dsql_fallback_replicator.target.dialect import POSTGRESQL

from .catalog_builders import col, table

KEYS = ["app.a", "app.b", "app.c", "app.d"]


def catalogs(keys: list[str], *, wider: tuple[str, ...] = ()) -> CatalogState:
    """The tables of ``keys``; those of ``wider`` with one more column (a mapping that changed)."""
    infos = {k: table(k, [col("id", "int8", nullable=False), *([col("note", "text")] if k in wider else [])],
                      pk=("id",)) for k in keys}
    now = datetime.now(timezone.utc)
    dsql = CatalogSnapshot(side="dsql", engine="dsql", tables=infos, taken_at=now, server={})
    target = CatalogSnapshot(side="target", engine="aurora-postgresql", tables=infos, taken_at=now, server={})
    return CatalogState(dsql, target, derive_mappings(dsql, target, MappingConfig(), "aurora-postgresql"))


class _Report:
    ok, lag_unknown, complete = True, False, True
    differences, missing, different, extra = 0, 0, 0, 0
    rows_checked = 0
    reverse_skipped: Optional[str] = None
    samples: list[str] = []
    columns: dict[str, int] = {}

    def __init__(self, key: str) -> None:
        self.table = key


class _Conn:
    raw = None
    dialect = POSTGRESQL
    answers = True          # False: SELECT 1 fails too, as when DSQL is down
    aborted = False         # a statement failed (_fails): as on PostgreSQL, the next fail until rollback()

    def close(self) -> None:
        pass

    def rollback(self) -> None:
        self.aborted = False

    def commit(self) -> None:
        pass

    def execute(self, sql: str, params: Any = ()) -> int:      # session settings
        _statement(self)
        return 0

    def fetchone(self, sql: str, params: Any = ()) -> tuple[int]:
        if not _Conn.answers:
            raise OSError("connection lost")
        _statement(self)
        return (1,)


def _statement(db: Any) -> None:
    """A statement sent on ``db``: refused while its transaction is aborted (PostgreSQL)."""
    if db.aborted:
        raise RuntimeError("current transaction is aborted, commands ignored until end of transaction block")


def _fails(db: Any, error: str) -> None:
    """A statement on ``db`` that fails: PostgreSQL aborts the transaction (``_statement``)."""
    _statement(db)
    db.aborted = True
    raise RuntimeError(error)


class _Records(logging.Handler):
    def __init__(self) -> None:
        super().__init__()
        self.events: list[tuple[str, dict[str, Any]]] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.events.append((record.getMessage(), dict(getattr(record, "fields", {}) or {})))


class Harness:
    def __init__(self, monkeypatch: pytest.MonkeyPatch, on_table: Callable[["Harness", str], None]) -> None:
        self.calls: list[str] = []
        self.report_for: Callable[[str], Any] = _Report      # the report each table's comparison returns
        self.behind = False
        self.state = catalogs(KEYS)
        self.records = _Records()
        self.kept: list[int] = []                            # keep_suspects of each comparison
        self.trust: dict[str, TableTrust] = {}               # each table's trust state; none: verified
        self.chunks: list[int] = []                          # rows_checked after each chunk of a pass
        self.chunk_seconds: dict[str, float] = {}            # how long each chunk of a table's pass takes
        self.current: list[Any] = []                         # state()["current"] after each chunk
        harness = self
        real = verify_mod.TableVerifier

        class FakeTableVerifier:
            def apply_recheck(self, marks: Any, held: Any = ()) -> bool:
                return bool(real.apply_recheck(self, marks, held))     # type: ignore[arg-type]

            def __init__(self, *, info: Any, mapping: Any, keep_suspects: int = 0, now: Any = None,
                         on_chunk: Any = None, between: Any = None, **_: Any) -> None:
                self.key = info.key
                self.mapping = mapping
                self.on_chunk = on_chunk
                self.between = between or (lambda: None)
                harness.kept.append(keep_suspects)
                self.suspects: list[verify_mod.Suspect] = []
                self.last_found_at: Optional[datetime] = None

            def run(self, chunk_rows: int) -> Any:
                harness.calls.append(self.key)
                on_table(harness, self.key)     # not a closure over `h`: the thread starts before `as h`
                self.report = harness.report_for(self.key)
                for i, rows in enumerate(harness.chunks):
                    if i:
                        self.between()          # between two chunks, as TableVerifier.run
                    time.sleep(harness.chunk_seconds.get(self.key, 0.0))
                    self.report.rows_checked = rows
                    self.on_chunk(self.report)
                    harness.current.append(harness.verifier.state()["current"])
                if self.report.differences:     # what the pass keeps for the re-check
                    self.suspects = [verify_mod.Suspect("missing", "1", None, 1, (), 0)]
                    self.last_found_at = datetime.now(timezone.utc)
                return self.report

        monkeypatch.setattr(verify_mod, "TableVerifier", FakeTableVerifier)
        monkeypatch.setattr(verify_mod, "record", lambda db, report: None)
        monkeypatch.setattr(verify_mod.dsql_rows, "install_loaders", lambda raw: None)
        monkeypatch.setattr(verify_mod.target_rows, "install_loaders", lambda db: None)
        log = logging.getLogger("dsql_fallback_replicator.test_continuous_verify")
        log.handlers[:] = [self.records]
        log.setLevel(logging.INFO)
        self.stop = threading.Event()
        self.verifier = ContinuousVerifier(settings=VerifySettings(3600, 100, 1000.0), open_dsql=_Conn,
                                           open_target=_Conn, catalogs=lambda: self.state, engine="aurora-postgresql",
                                           policy=EncodePolicy(), lagging=lambda: self.behind, stop=self.stop,
                                           log=log, canary_enabled=False,
                                           trust_states=lambda db, keys: {k: self.trust[k] for k in keys
                                                                          if k in self.trust})
        self.verifier.IDLE_SECONDS = 0.02      # type: ignore[misc]
        self.verifier.RETRY_SECONDS = 0.1      # type: ignore[misc]

    def messages(self) -> list[str]:
        return [m for m, _ in self.records.events]

    def fields(self, message: str) -> Optional[dict[str, Any]]:
        return next((f for m, f in self.records.events if m == message), None)

    def until(self, check: Callable[[], bool], timeout: float = 5.0) -> bool:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if check():
                return True
            time.sleep(0.01)
        return False

    def __enter__(self) -> "Harness":
        self.verifier.start()
        return self

    def __exit__(self, *exc: Any) -> None:
        self.stop.set()
        self.verifier.join(5)


def test_a_round_paused_by_lag_goes_on_with_the_next_table_once_replication_is_current(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """Found in the Seoul E2E runs: a paused round started again from the first table only after
    interval_seconds (1 h), so large target sets were rarely verified in full."""
    def on_table(h: Harness, key: str) -> None:
        if key == "app.b" and "app.b" not in h.calls[:-1]:
            h.behind = True                                    # replication falls behind after b
            threading.Timer(0.2, lambda: setattr(h, "behind", False)).start()

    with Harness(monkeypatch, on_table) as h:
        assert h.until(lambda: h.verifier.last_round_completed_at is not None), h.calls
        assert h.calls == KEYS                                   # c and d after the pause; a and b not again
        assert h.fields("verification round paused: replication is behind") == {"tables_left": 2, "tables": 4}
        assert h.fields("verification round resumed") == {"tables_left": 2, "tables": 4}
        assert h.messages().count("verification round started") == 1
        assert h.verifier.state()["round_tables_left"] is None
        time.sleep(0.3)
        assert h.calls == KEYS                                   # the next round waits for interval_seconds


def test_after_an_error_the_round_retries_the_table_that_failed(monkeypatch: pytest.MonkeyPatch) -> None:
    failed: list[str] = []

    def on_table(h: Harness, key: str) -> None:
        if key == "app.c" and not failed:
            failed.append(key)
            raise RuntimeError("DSQL connection lost")

    with Harness(monkeypatch, on_table) as h:
        assert h.until(lambda: h.verifier.last_round_completed_at is not None), h.calls
        assert h.calls == ["app.a", "app.b", "app.c", "app.c", "app.d"]
        assert "continuous verification paused" in h.messages()
        assert h.verifier.state()["error"] is None


def test_a_table_unmapped_during_the_pause_is_not_compared(monkeypatch: pytest.MonkeyPatch) -> None:
    def on_table(h: Harness, key: str) -> None:
        if key == "app.b" and "app.b" not in h.calls[:-1]:
            h.behind = True
            h.state = catalogs(["app.a", "app.b", "app.c"])      # app.d was excluded while paused
            threading.Timer(0.2, lambda: setattr(h, "behind", False)).start()

    with Harness(monkeypatch, on_table) as h:
        assert h.until(lambda: h.verifier.last_round_completed_at is not None), h.calls
        assert h.calls == ["app.a", "app.b", "app.c"]
        assert h.fields("verification round resumed") == {"tables_left": 1, "tables": 4}


def test_the_round_state_shows_the_tables_left(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[Any] = []

    def on_table(h: Harness, key: str) -> None:
        seen.append(h.verifier.state()["round_tables_left"])

    with Harness(monkeypatch, on_table) as h:
        assert h.until(lambda: h.verifier.last_round_completed_at is not None)
        assert seen == [4, 3, 2, 1]


def test_a_table_that_keeps_failing_is_skipped_and_reported_until_it_verifies(monkeypatch: pytest.MonkeyPatch) -> None:
    """D72: one table whose comparison always fails must not keep the others from being verified."""
    broken = {"on": True}

    def on_table(h: Harness, key: str) -> None:
        if key == "app.c" and broken["on"]:
            raise RuntimeError("cannot read app.c from DSQL")

    monkeypatch.setattr(_Conn, "answers", True)
    with Harness(monkeypatch, on_table) as h:
        assert h.until(lambda: h.verifier.last_round_completed_at is not None), h.calls
        assert h.calls == ["app.a", "app.b", "app.c", "app.c", "app.c", "app.d"]
        assert h.verifier.state()["failing_tables"] == {"app.c": "cannot read app.c from DSQL"}
        assert h.fields("verification of a table keeps failing; skipped in this round") == {
            "table": "app.c", "attempts": 3, "error": "cannot read app.c from DSQL"}
        broken["on"] = False
        h.verifier._next_round = 0.0           # the next round now instead of in interval_seconds
        assert h.until(lambda: h.calls.count("app.d") == 2)
        assert h.verifier.state()["failing_tables"] == {}


def test_errors_while_a_connection_does_not_answer_never_skip_a_table(monkeypatch: pytest.MonkeyPatch) -> None:
    def on_table(h: Harness, key: str) -> None:
        if key == "app.c":
            raise RuntimeError("SSL connection has been closed unexpectedly")

    monkeypatch.setattr(_Conn, "answers", False)
    with Harness(monkeypatch, on_table) as h:
        assert h.until(lambda: h.calls.count("app.c") >= 5)
        assert "app.d" not in h.calls and h.verifier.state()["failing_tables"] == {}


UNSEARCHED = "verification cannot search a table for extra rows; no last-known-good is recorded for it"


def test_a_table_whose_extra_rows_cannot_be_searched_is_listed_not_counted_as_differing(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """D91: its target key does not map back to one DSQL key, so verify skips its extra-row search.
    That is not a difference: no "found differences" warning, not counted as mismatching. It is
    listed in the state with the reason (status, rollback) until a pass searches it in full, and
    logged when it is first listed, not every round."""
    why = "code: DSQL text key stored in a fixed-length bpchar column"
    unsearchable = {"on": True}

    def report_for(key: str) -> verify_mod.TableReport:
        skipped = why if key == "app.c" and unsearchable["on"] else None
        report = verify_mod.TableReport(key, key, complete=True, as_of_ts_ns=1, reverse_skipped=skipped)
        report.extra_searched = skipped is None         # what run() sets after the extra-row search
        return report

    h = Harness(monkeypatch, lambda h, key: None)
    h.report_for = report_for                           # before the thread starts
    with h:
        assert h.until(lambda: h.verifier.last_round_completed_at is not None), h.calls
        assert "verification found differences" not in h.messages()
        assert h.fields("verification round completed") == {"tables": 4, "mismatching": 0}
        assert h.verifier.state()["extra_rows_not_checked"] == {"app.c": why}
        assert h.fields(UNSEARCHED) == {"table": "app.c", "why": why, "differences": 0}
        h.verifier._next_round = 0.0                    # the next round now instead of in interval_seconds
        assert h.until(lambda: h.calls.count("app.d") == 2)
        assert h.messages().count(UNSEARCHED) == 1      # not again in the second round
        unsearchable["on"] = False                      # e.g. the key column became VARCHAR
        h.verifier._next_round = 0.0
        assert h.until(lambda: h.calls.count("app.d") == 3)
        assert h.verifier.state()["extra_rows_not_checked"] == {}


def _unsearchable_report(key: str, why: Optional[str], *, lag_unknown: bool = False) -> verify_mod.TableReport:
    report = verify_mod.TableReport(key, key, complete=True, as_of_ts_ns=1, reverse_skipped=why,
                                    lag_unknown=lag_unknown)
    report.extra_searched = why is None                 # what run() sets after the extra-row search
    return report


def test_a_table_it_cannot_search_is_listed_even_when_replication_did_not_catch_up(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """With no difference there is nothing lag could explain: not inconclusive, and listed."""
    why = "code: DSQL text key stored in a fixed-length bpchar column"
    h = Harness(monkeypatch, lambda h, key: None)
    h.report_for = lambda key: _unsearchable_report(key, why if key == "app.c" else None, lag_unknown=True)
    with h:
        assert h.until(lambda: h.verifier.last_round_completed_at is not None), h.calls
        assert not any(m.startswith("verification inconclusive") for m in h.messages())
        assert h.verifier.state()["extra_rows_not_checked"] == {"app.c": why}


def test_a_table_no_longer_replicated_leaves_the_list(monkeypatch: pytest.MonkeyPatch) -> None:
    why = "code: DSQL text key stored in a fixed-length bpchar column"
    h = Harness(monkeypatch, lambda h, key: None)
    h.report_for = lambda key: _unsearchable_report(key, why if key == "app.c" else None)
    with h:
        assert h.until(lambda: h.verifier.last_round_completed_at is not None), h.calls
        assert h.verifier.state()["extra_rows_not_checked"] == {"app.c": why}
        h.state = catalogs(["app.a", "app.b", "app.d"])

        def compared_again() -> bool:
            h.verifier._next_round = 0.0        # at each look: the round's own end may set it after one
            return h.calls.count("app.d") >= 2

        assert h.until(compared_again)
        assert h.until(lambda: h.verifier.state()["extra_rows_not_checked"] == {})


def test_the_state_names_20_tables_it_cannot_search_and_counts_them_all(monkeypatch: pytest.MonkeyPatch) -> None:
    """Like failing_tables, the list is capped; rollback needs the count to know it saw them all."""
    verifier = Harness(monkeypatch, lambda h, key: None).verifier
    verifier._unsearched = {f"app.t{i:02}": "why" for i in range(25)}
    state = verifier.state()
    assert len(state["extra_rows_not_checked"]) == 20 and state["extra_rows_not_checked_count"] == 25


def test_a_failure_while_re_checking_retries_the_table(monkeypatch: pytest.MonkeyPatch) -> None:
    """The re-check (D94) is part of the table's comparison: an error while it reads the checkpoint
    pauses the round and compares the table again, like an error in the pass (D70, D72)."""
    reads = {"n": 0}

    def load_progress(db: Any) -> dict[str, ShardProgress]:
        reads["n"] += 1
        if reads["n"] == 1:
            raise RuntimeError("target connection lost")
        return {"s0": ShardProgress("s0", caught_up_at=datetime.now(timezone.utc) + timedelta(hours=1))}

    def report_for(key: str) -> verify_mod.TableReport:
        differs = key == "app.b"
        return verify_mod.TableReport(key, key, missing=int(differs), ranges=[[None, "1"]] if differs else [],
                                      complete=True, as_of_ts_ns=1, extra_searched=True)

    monkeypatch.setattr(checkpoint, "load_progress", load_progress)
    monkeypatch.setattr(verify_mod, "_watermarks", lambda db, table_key, keys: {})     # still no watermark
    monkeypatch.setattr(verify_mod, "_live_holds", lambda db, table_key, keys: set(), raising=False)
    monkeypatch.setattr(_Conn, "answers", True)
    h = Harness(monkeypatch, lambda h, key: None)
    h.report_for = report_for                   # before the thread starts
    h.verifier.RECHECK_DELAY_SECONDS = 0.0      # type: ignore[misc]
    with h:
        assert h.until(lambda: h.verifier.last_round_completed_at is not None), h.calls
        assert h.calls == ["app.a", "app.b", "app.b", "app.c", "app.d"]
        assert h.kept == [ContinuousVerifier.MAX_SUSPECTS] * 5      # every pass keeps differences to re-check
        assert (h.fields("continuous verification paused") or {})["error"] == "target connection lost"
        assert (h.fields("verification found differences") or {})["missing"] == 1     # a lost row stays one
        assert h.fields("verification round completed") == {"tables": 4, "mismatching": 1}


# --------------------------------------------------------------------------- tables set aside for their re-check


FOUND = "verification found differences"
RECHECKS = "verification re-checks differences"


def _waiting(monkeypatch: pytest.MonkeyPatch, *differing: str,
             on_table: Callable[[Harness, str], None] = lambda h, key: None) -> Harness:
    """``differing`` differ by one lost row each; their re-checks are due 0.3 s after their
    passes, so tables compared one after the other wait together, and every shard is past them."""
    def report_for(key: str) -> verify_mod.TableReport:
        differs = key in differing
        return verify_mod.TableReport(key, key, missing=int(differs), ranges=[[None, "1"]] if differs else [],
                                      complete=True, as_of_ts_ns=1, extra_searched=True)

    caught_up = {"s0": ShardProgress("s0", caught_up_at=datetime.now(timezone.utc) + timedelta(hours=1))}
    monkeypatch.setattr(checkpoint, "load_progress", lambda db: caught_up)
    monkeypatch.setattr(verify_mod, "_watermarks", lambda db, table_key, keys: {})     # still no watermark
    monkeypatch.setattr(verify_mod, "_live_holds", lambda db, table_key, keys: set())
    monkeypatch.setattr(_Conn, "answers", True)
    h = Harness(monkeypatch, on_table)
    h.report_for = report_for                   # before the thread starts
    h.verifier.RECHECK_DELAY_SECONDS = 0.3      # type: ignore[misc]
    return h


def found(h: Harness) -> list[str]:
    return [f["table"] for m, f in h.records.events if m == FOUND]


def test_a_failure_while_re_checking_counts_only_against_the_table_that_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    """D72 with tables re-checked together: app.b and app.c wait together, and app.c's watermarks
    can never be read while both connections answer. The group's failure counts against neither:
    both are compared again and re-checked on their own, so app.c alone is skipped and listed
    (verify_failing would send the operator to app.b too), and app.b's difference is recorded."""
    def watermarks(db: Any, table_key: str, keys: Any) -> dict[str, Any]:
        if table_key == "app.c":
            raise RuntimeError("cannot read the watermarks of app.c")
        return {}

    h = _waiting(monkeypatch, "app.b", "app.c")
    monkeypatch.setattr(verify_mod, "_watermarks", watermarks)
    with h:
        assert h.until(lambda: h.verifier.last_round_completed_at is not None), h.calls
        assert h.calls == ["app.a", "app.b", "app.c", "app.d", "app.b", "app.c", "app.c", "app.c"]
        assert h.verifier.state()["failing_tables"] == {"app.c": "cannot read the watermarks of app.c"}
        assert found(h) == ["app.b"]
        assert h.fields("verification round completed") == {"tables": 4, "mismatching": 1}


def test_a_failure_every_waiting_table_meets_still_skips_them_all(monkeypatch: pytest.MonkeyPatch) -> None:
    """An error the whole group meets (the checkpoint cannot be read): re-checked on its own, each
    table fails too and is skipped after MAX_TABLE_ATTEMPTS. The round completes and both are
    listed, as when one table's re-check kept failing."""
    def load_progress(db: Any) -> Any:
        raise RuntimeError("cannot read the checkpoint")

    h = _waiting(monkeypatch, "app.b", "app.c")
    monkeypatch.setattr(checkpoint, "load_progress", load_progress)
    with h:
        assert h.until(lambda: h.verifier.last_round_completed_at is not None), h.calls
        assert h.calls == ["app.a", "app.b", "app.c", "app.d", *["app.b", "app.c"] * 3]
        assert h.verifier.state()["failing_tables"] == {"app.b": "cannot read the checkpoint",
                                                        "app.c": "cannot read the checkpoint"}
        assert found(h) == []


def test_a_lag_pause_keeps_the_differences_waiting(monkeypatch: pytest.MonkeyPatch) -> None:
    """app.b's differences wait through a pause for lag: it is not compared again, its re-check
    comes once the round goes on, and it counts among the tables left meanwhile."""
    left: list[Any] = []

    def on_table(h: Harness, key: str) -> None:
        left.append(h.verifier.state()["round_tables_left"])
        if key == "app.c" and "app.c" not in h.calls[:-1]:
            h.behind = True                                    # replication falls behind after c
            threading.Timer(0.6, lambda: setattr(h, "behind", False)).start()

    with _waiting(monkeypatch, "app.b", on_table=on_table) as h:
        assert h.until(lambda: h.verifier.last_round_completed_at is not None), h.calls
        assert h.calls == KEYS
        assert h.fields("verification round paused: replication is behind") == {"tables_left": 2, "tables": 4}
        assert h.fields("verification round resumed") == {"tables_left": 2, "tables": 4}
        assert left == [4, 3, 3, 1]                            # app.b while it waits; recorded before app.d
        assert found(h) == ["app.b"] and h.messages().count(RECHECKS) == 1


def test_an_error_in_a_later_pass_does_not_compare_a_waiting_table_again(monkeypatch: pytest.MonkeyPatch) -> None:
    failed: list[str] = []

    def on_table(h: Harness, key: str) -> None:
        if key == "app.c" and not failed:
            failed.append(key)
            raise RuntimeError("DSQL connection lost")

    with _waiting(monkeypatch, "app.b", on_table=on_table) as h:
        assert h.until(lambda: h.verifier.last_round_completed_at is not None), h.calls
        assert h.calls == ["app.a", "app.b", "app.c", "app.c", "app.d"]       # D70: app.c again, app.b not
        assert found(h) == ["app.b"] and h.messages().count(RECHECKS) == 1


def test_a_waiting_table_whose_mapping_changed_is_compared_again(monkeypatch: pytest.MonkeyPatch) -> None:
    """A column added to app.b while the round was paused: its pass compared what the old mapping
    writes, so it is compared again before its difference is recorded."""
    def on_table(h: Harness, key: str) -> None:
        if key == "app.c" and "app.c" not in h.calls[:-1]:
            h.behind = True
            h.state = catalogs(KEYS, wider=("app.b",))
            threading.Timer(0.2, lambda: setattr(h, "behind", False)).start()

    with _waiting(monkeypatch, "app.b", on_table=on_table) as h:
        assert h.until(lambda: h.verifier.last_round_completed_at is not None), h.calls
        assert h.calls == ["app.a", "app.b", "app.c", "app.b", "app.d"]
        assert h.messages().count(RECHECKS) == 2 and found(h) == ["app.b"]


def test_a_re_check_that_fails_between_two_chunks_is_not_held_against_the_table_compared(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """The decision of 2026-12-24: app.b's re-check comes between two chunks of app.c's long pass.
    When it fails (app.b's watermarks cannot be read), the pass stops and the round waits as after
    any failure; the error counts against app.b, never app.c, which is compared again and
    completes once app.b is skipped."""
    def watermarks(db: Any, table_key: str, keys: Any) -> dict[str, Any]:
        if table_key == "app.b":
            raise RuntimeError("cannot read the watermarks of app.b")
        return {}

    h = _waiting(monkeypatch, "app.b")
    monkeypatch.setattr(verify_mod, "_watermarks", watermarks)
    h.chunks = [100, 200, 300, 400, 500, 600]
    h.chunk_seconds = {"app.c": 0.15}           # 0.9 s: app.b is due in the middle
    with h:
        assert h.until(lambda: h.verifier.last_round_completed_at is not None, timeout=10.0), h.calls
        assert h.calls == ["app.a", "app.b", "app.c", "app.b", "app.c", "app.b", "app.c", "app.d"]
        assert h.verifier.state()["failing_tables"] == {"app.b": "cannot read the watermarks of app.b"}
        assert "app.c" not in h.verifier._attempts
        assert (h.fields("continuous verification paused") or {})["error"] == "cannot read the watermarks of app.b"


def test_a_record_that_fails_after_a_re_check_compares_only_that_table_again(monkeypatch: pytest.MonkeyPatch) -> None:
    """The review of 2026-12-24: tables re-checked together are recorded one by one. A record that
    fails (a lost connection, a failover) compares that table again, and the others keep their
    results; every table after it in the group would lose its result otherwise."""
    lost = {"app.b": 1}

    def record(db: Any, report: Any) -> None:
        if lost.get(report.table):
            lost[report.table] -= 1
            raise RuntimeError("server closed the connection unexpectedly")

    h = _waiting(monkeypatch, "app.b", "app.c")
    monkeypatch.setattr(verify_mod, "record", record)
    with h:
        assert h.until(lambda: h.verifier.last_round_completed_at is not None), h.calls
        assert h.calls == ["app.a", "app.b", "app.c", "app.d", "app.b"]
        assert found(h) == ["app.c", "app.b"]
        assert h.fields("verification round completed") == {"tables": 4, "mismatching": 2}


@pytest.mark.parametrize("step, calls", [
    ("record", ["app.a", "app.b", "app.c", "app.d", "app.b", "app.b"]),
    ("re-check", ["app.a", "app.b", "app.c", "app.d", "app.b", "app.c", "app.b", "app.b"]),
])
def test_on_postgresql_a_table_that_fails_is_rolled_back_before_the_next(
        monkeypatch: pytest.MonkeyPatch, step: str, calls: list[str]) -> None:
    """The review of 2026-12-24: PostgreSQL aborts the transaction of a statement that fails and
    refuses every statement after it until a rollback. app.b's record, or its own re-check, fails
    every time, before app.c's. The target is rolled back at once, so app.c is recorded and only
    app.b is skipped; app.c failed on the aborted transaction otherwise, and was listed too
    (verify_failing), when recorded after app.b in their group or re-checked alone after it."""
    error = f"cannot {'record' if step == 'record' else 'read the watermarks of'} app.b"

    def record(db: Any, report: Any) -> None:
        if step == "record" and report.table == "app.b":
            _fails(db, error)
        _statement(db)

    def watermarks(db: Any, table_key: str, keys: Any) -> dict[str, Any]:
        if step == "re-check" and table_key == "app.b":
            _fails(db, error)
        _statement(db)
        return {}

    def live_holds(db: Any, table_key: str, keys: Any) -> set[str]:
        _statement(db)
        return set()

    caught_up = {"s0": ShardProgress("s0", caught_up_at=datetime.now(timezone.utc) + timedelta(hours=1))}

    def load_progress(db: Any) -> dict[str, ShardProgress]:
        _statement(db)
        return caught_up

    h = _waiting(monkeypatch, "app.b", "app.c")
    monkeypatch.setattr(verify_mod, "record", record)
    monkeypatch.setattr(verify_mod, "_watermarks", watermarks)
    monkeypatch.setattr(verify_mod, "_live_holds", live_holds)
    monkeypatch.setattr(checkpoint, "load_progress", load_progress)
    h.chunks = [100, 200]
    h.chunk_seconds = {"app.c": 0.1}            # app.c is due 0.2 s after app.b: alone, it waits first
    with h:
        assert h.until(lambda: h.verifier.last_round_completed_at is not None, timeout=10.0), h.calls
        assert h.calls == calls
        assert h.verifier.state()["failing_tables"] == {"app.b": error}
        assert found(h) == ["app.c"]
        assert h.fields("verification round completed") == {"tables": 4, "mismatching": 1}


def test_a_re_check_due_while_replication_is_behind_waits_for_the_table_boundary(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """The review of 2026-12-24: replication falls behind during app.c's pass, while app.b's
    re-check comes due. Between two chunks it would poll the checkpoint inside the pass, for up to
    RECHECK_TIMEOUT_SECONDS, and likely record nothing. It waits for the table boundary instead,
    where the round pauses for the lag with app.b set aside, and is re-checked once it goes on."""
    reads: list[bool] = []                      # replication behind at each checkpoint read

    def on_table(h: Harness, key: str) -> None:
        if key == "app.c":
            h.behind = True                     # for the rest of the pass

    h = _waiting(monkeypatch, "app.b", on_table=on_table)
    caught_up = {"s0": ShardProgress("s0", caught_up_at=datetime.now(timezone.utc) + timedelta(hours=1))}

    def load_progress(db: Any) -> dict[str, ShardProgress]:
        reads.append(h.behind)
        return caught_up

    monkeypatch.setattr(checkpoint, "load_progress", load_progress)
    h.chunks = [100, 200, 300, 400, 500, 600]
    h.chunk_seconds = {"app.c": 0.15}           # 0.9 s: app.b is due in the middle
    with h:
        assert h.until(lambda: "verification round paused: replication is behind" in h.messages()), h.calls
        assert reads == [] and found(h) == []
        h.behind = False
        assert h.until(lambda: h.verifier.last_round_completed_at is not None), h.calls
        assert h.calls == KEYS and reads == [False] and found(h) == ["app.b"]
        assert h.fields("verification round paused: replication is behind") == {"tables_left": 2, "tables": 4}


# --------------------------------------------------------------------------- reloads and resets (H25, H26, D44)


def trusted(key: str, state: str) -> TableTrust:
    return TableTrust(key, state, None, None, None, None, None)  # type: ignore[arg-type]


def test_a_round_compares_first_the_tables_not_verified_since_their_reload_or_the_reset(
        monkeypatch: pytest.MonkeyPatch) -> None:
    h = Harness(monkeypatch, lambda h, key: None)
    h.trust = {"app.a": trusted("app.a", "verified"), "app.b": trusted("app.b", "never"),
               "app.c": trusted("app.c", "not_verified_since_reload"), "app.d": trusted("app.d", "verified")}
    with h:
        assert h.until(lambda: h.verifier.last_round_completed_at is not None), h.calls
        assert h.calls == ["app.b", "app.c", "app.a", "app.d"]


def test_a_table_a_resync_reloads_is_compared_once_its_reload_is_done(monkeypatch: pytest.MonkeyPatch) -> None:
    """H26: categories was compared empty while the resync loaded it, and stayed unverified."""
    def on_table(h: Harness, key: str) -> None:
        if key == "app.d":
            h.trust["app.b"] = trusted("app.b", "not_verified_since_reload")     # the resync finished it

    h = Harness(monkeypatch, on_table)
    h.trust = {"app.b": trusted("app.b", "reloading")}
    with h:
        assert h.until(lambda: h.verifier.last_round_completed_at is not None), h.calls
        assert h.calls == ["app.a", "app.c", "app.d", "app.b"]


def test_a_round_whose_tables_left_are_all_reloading_waits_for_the_resync(monkeypatch: pytest.MonkeyPatch) -> None:
    h = Harness(monkeypatch, lambda h, key: None)
    h.trust = {k: trusted(k, "reloading") for k in ("app.c", "app.d")}
    h.verifier.RELOAD_WAIT_SECONDS = 0.1    # type: ignore[misc]
    with h:
        assert h.until(lambda: "verification round waits for a resync to finish its tables" in h.messages())
        assert h.calls == ["app.a", "app.b"] and h.verifier.last_round_completed_at is None
        assert h.fields("verification round waits for a resync to finish its tables") == {
            "tables_left": 2, "reloading": ["app.c", "app.d"]}
        h.trust = {}                                    # the resync is done
        assert h.until(lambda: h.verifier.last_round_completed_at is not None), h.calls
        assert h.calls == KEYS


def _rechecked(monkeypatch: pytest.MonkeyPatch, mark: tuple[int, bool], state: str) -> Harness:
    """app.b differs by one key; the re-check finds its watermark at ``mark``: at or before the
    pass's read (lag, cleared) or after it (rewritten since)."""
    def report_for(key: str) -> verify_mod.TableReport:
        differs = key == "app.b"
        return verify_mod.TableReport(key, key, missing=int(differs), ranges=[[None, "1"]] if differs else [],
                                      complete=True, as_of_ts_ns=1, extra_searched=True)

    caught_up = {"s0": ShardProgress("s0", caught_up_at=datetime.now(timezone.utc) + timedelta(hours=1))}
    monkeypatch.setattr(checkpoint, "load_progress", lambda db: caught_up)
    monkeypatch.setattr(verify_mod, "_watermarks", lambda db, table_key, keys: {"1": mark})
    monkeypatch.setattr(verify_mod, "_live_holds", lambda db, table_key, keys: set())
    h = Harness(monkeypatch, lambda h, key: None)
    h.report_for = report_for
    h.trust = {"app.b": trusted("app.b", state)}
    h.verifier.RECHECK_DELAY_SECONDS = 0.0      # type: ignore[misc]
    return h


def test_a_recheck_that_finds_only_rows_written_since_compares_the_table_again_once(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """The resync rewrote the rows the pass found missing: neither a match nor a mismatch, so
    nothing was recorded and the table stayed unverified for an hour (H26)."""
    with _rechecked(monkeypatch, (5, False), "never") as h:
        assert h.until(lambda: h.verifier.last_round_completed_at is not None), h.calls
        assert h.calls == ["app.b", "app.b", "app.a", "app.c", "app.d"]         # again at once, once
        assert h.fields("verification compares the table again") == {
            "table": "app.b", "why": "the re-check found only rows replication wrote since the pass read them"}
        assert h.messages().count("verification inconclusive after the re-check") == 2


def test_a_recheck_that_clears_every_difference_compares_again_when_the_match_is_older_than_the_reload(
        monkeypatch: pytest.MonkeyPatch) -> None:
    with _rechecked(monkeypatch, (1, False), "not_verified_since_reload") as h:
        assert h.until(lambda: h.verifier.last_round_completed_at is not None), h.calls
        assert h.calls == ["app.b", "app.b", "app.a", "app.c", "app.d"]
        assert h.messages().count("verification differences cleared on re-check") == 2
        assert (h.fields("verification compares the table again") or {})["why"].startswith(
            "the match it recorded is older than")


def test_a_recheck_that_clears_every_difference_of_a_verified_table_is_not_compared_again(
        monkeypatch: pytest.MonkeyPatch) -> None:
    with _rechecked(monkeypatch, (1, False), "verified") as h:
        assert h.until(lambda: h.verifier.last_round_completed_at is not None), h.calls
        assert h.calls == ["app.a", "app.b", "app.c", "app.d"]
        assert "verification compares the table again" not in h.messages()


def test_the_state_names_the_table_being_compared_and_its_rows_so_far(monkeypatch: pytest.MonkeyPatch) -> None:
    """H25: status showed no running verification; it shows the table, the rows and about how many."""
    def report_for(key: str) -> verify_mod.TableReport:
        return verify_mod.TableReport(key, key, complete=True, as_of_ts_ns=1, extra_searched=True)

    h = Harness(monkeypatch, lambda h, key: None)
    h.report_for = report_for
    h.chunks = [100, 250]
    with h:
        assert h.until(lambda: h.verifier.last_round_completed_at is not None), h.calls
        assert h.current[:2] == [{"table": "app.a", "rows": 100, "estimate": None},
                                 {"table": "app.a", "rows": 250, "estimate": None}]
        assert h.verifier.state()[VERIFY_CURRENT] is None                  # between tables and rounds
        h.verifier._next_round = 0.0
        assert h.until(lambda: h.calls.count("app.d") == 2)
        assert h.current[8] == {"table": "app.a", "rows": 100, "estimate": 250}   # the last pass's rows


def test_the_trust_states_are_read_with_the_last_reset_and_the_newest_resync(monkeypatch: pytest.MonkeyPatch) -> None:
    """Without a reader given (run's verifier), the states come from the target, and a resync's
    counts are the estimates of the tables it reloaded."""
    from dsql_fallback_replicator.meta import init_record, resync_run, trust

    reset = datetime(2026, 12, 2, 1, 10, tzinfo=timezone.utc)
    run = resync_run.ResyncRun("r1", "ssm-user", reset, ("app.b",), {"app.b": 4_000_000}, None, None, None)
    state = resync_run.ResyncState(run, True, (), None, ())
    seen: list[Any] = []
    monkeypatch.setattr(resync_run, "state", lambda db, now, unit_active=None: state)
    monkeypatch.setattr(init_record, "reset_at", lambda db: reset)
    monkeypatch.setattr(trust, "table_states", lambda db, keys, reset_at, resync: seen.append(
        (list(keys), reset_at, resync)) or {k: trusted(k, "reloading" if k == "app.b" else "verified") for k in keys})
    verifier = Harness(monkeypatch, lambda h, key: None).verifier
    verifier._trust_states = None
    states = verifier._read_trust(_Conn(), KEYS)  # type: ignore[arg-type]
    assert states is not None and states["app.b"].state == "reloading"
    assert seen == [(KEYS, reset, state)] and verifier._estimate("app.b") == 4_000_000


def test_a_round_goes_on_in_key_order_when_the_states_cannot_be_read(monkeypatch: pytest.MonkeyPatch) -> None:
    def broken(db: Any, keys: Any) -> Any:
        raise RuntimeError("relation _dfr_meta.verify_log does not exist")

    h = Harness(monkeypatch, lambda h, key: None)
    h.verifier._trust_states = broken
    with h:
        assert h.until(lambda: h.verifier.last_round_completed_at is not None), h.calls
        assert h.calls == KEYS
        warned = "verification could not read which tables were reloaded; it compares them in key order"
        assert h.messages().count(warned) == 1                              # once, not per table


def test_a_table_a_running_resync_has_not_reached_yet_waits_too(monkeypatch: pytest.MonkeyPatch) -> None:
    """During a resync only the tables it finished are compared: one it has not started has no
    progress row of its own yet (trust judges it by its old match), and waits like a reloading one."""
    from dsql_fallback_replicator.meta import init_record, resync_run, trust

    run = resync_run.ResyncRun("r1", "ssm-user", datetime(2026, 12, 2, tzinfo=timezone.utc),
                               ("app.b", "app.c", "app.d"), {}, None, None, None)
    running = resync_run.ResyncState(run, True, ("app.b",), None, ())
    monkeypatch.setattr(resync_run, "state", lambda db, now, unit_active=None: running)
    monkeypatch.setattr(init_record, "reset_at", lambda db: None)
    monkeypatch.setattr(trust, "table_states", lambda db, keys, reset_at, resync: {
        k: trusted(k, "not_verified_since_reload" if k == "app.b" else
                   "reloading" if k == "app.c" else "verified") for k in keys})
    verifier = Harness(monkeypatch, lambda h, key: None).verifier
    verifier._trust_states = None
    states = verifier._read_trust(_Conn(), KEYS)  # type: ignore[arg-type]
    assert states is not None
    assert {k: v.state for k, v in states.items()} == {
        "app.a": "verified", "app.b": "not_verified_since_reload", "app.c": "reloading", "app.d": "reloading"}
    stopped = resync_run.ResyncState(run, False, ("app.b",), None, ())
    monkeypatch.setattr(resync_run, "state", lambda db, now, unit_active=None: stopped)
    states = verifier._read_trust(_Conn(), KEYS)  # type: ignore[arg-type]
    assert states is not None and states["app.d"].state == "verified"     # no resync runs: nothing waits
