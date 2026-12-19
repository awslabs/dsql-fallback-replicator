# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""What one verification pass records in ``verify_log``, and what ``verify`` and ``rollback``
say about it (D91).

A match is last-known-good: cutback's orphan rule (D87), its ``verified`` check, ``status`` and
the trust report all read it as "a whole-table check found no difference". A pass that did not
look for target rows DSQL lacks (``--skip-extra-rows``, or a target key that does not map back to one
DSQL key) cannot say that. It records the differences it found, and nothing when it found none.
"""

from __future__ import annotations

import io
import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, Optional

import pytest

from dsql_fallback_replicator.apply.encoding import EncodePolicy
from dsql_fallback_replicator.cli import cutback_cmd, verify_cmd
from dsql_fallback_replicator.cli.output import Checklist
from dsql_fallback_replicator.config.model import MappingConfig
from dsql_fallback_replicator.mapping.derive import derive_mappings
from dsql_fallback_replicator.mapping.pk import canonical_pk
from dsql_fallback_replicator.meta import verify_log
from dsql_fallback_replicator.source import dsql_rows
from dsql_fallback_replicator.supervisor import verify as verify_mod
from dsql_fallback_replicator.supervisor.verify import TableReport, TableVerifier
from dsql_fallback_replicator.target import rows as target_rows

from .catalog_builders import col, snapshot, table

PG = "aurora-postgresql"
TS = 10**18
CHAR_KEY = "code: DSQL text key stored in a fixed-length bpchar column"


class _Db:
    raw = None

    def rollback(self) -> None:
        pass

    def commit(self) -> None:
        pass


class World:
    """``app.codes`` (DSQL ``text`` key) in DSQL and on a PostgreSQL target, behind the functions
    verify reads with. ``char_key``: the target key column is ``character(8)``, which drops
    trailing blanks, so its keys do not map back to one DSQL key."""

    def __init__(self, *, char_key: bool = False, missing: tuple[str, ...] = (), extra: tuple[str, ...] = ()) -> None:
        self.info = table("app.codes", [col("code", "text", nullable=False), col("qty", "int8")], ("code",))
        key = (col("code", "bpchar", full_type="character(8)", nullable=False, cast_type="character(8)") if char_key
               else col("code", "text", nullable=False, cast_type="text"))
        target = table("app.codes", [key, col("qty", "int8", cast_type="bigint")], ("code",))
        self.mappings = derive_mappings(snapshot("dsql", "aurora-dsql", self.info), snapshot("target", PG, target),
                                        MappingConfig(), PG)
        self.mapping = self.mappings.tables["app.codes"]
        self.dsql = [(code, n) for n, code in enumerate(["a", "b", "c", "d"])]
        self.target = {code: n for code, n in self.dsql if code not in missing}
        self.target.update({code: 99 for code in extra})

    def patch(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(verify_mod.dsql_rows, "now_ns", lambda dsql: TS)
        monkeypatch.setattr(verify_mod.dsql_rows, "read_chunk", self.read_chunk)
        monkeypatch.setattr(verify_mod.dsql_rows, "read_rows_by_key", self.read_rows_by_key)
        monkeypatch.setattr(verify_mod.target_rows, "read_by_key", self.read_by_key)
        monkeypatch.setattr(verify_mod.target_rows, "read_keys", self.read_keys)
        monkeypatch.setattr(verify_mod, "_watermarks", lambda db, table_key, keys: {})

    def read_chunk(self, dsql: Any, info: Any, cursor: Optional[list[str]], limit: int) -> dsql_rows.Chunk:
        rows = [r for r in self.dsql if cursor is None or r[0] > cursor[0]][:limit]
        image = dsql_rows.imager(info.columns)
        return dsql_rows.Chunk([image(r) for r in rows], [rows[-1][0]] if rows else None)

    def read_rows_by_key(self, dsql: Any, info: Any, names: list[str], keys: list[Any],
                         columns: Optional[list[str]] = None) -> list[dict[str, Any]]:
        wanted = {canonical_pk(k) for k in keys}
        return [{"code": code} for code, _ in self.dsql if canonical_pk([code]) in wanted]

    def read_by_key(self, db: Any, mapping: Any, keys: list[Any], columns: list[Any]) -> dict[Any, Any]:
        pk = mapping.pk_columns
        stored = {target_rows.canonical_key((code,), pk): (code, qty) for code, qty in self.target.items()}
        found = {}
        for key in keys:
            hit = stored.get(target_rows.canonical_key(key, pk))
            if hit is not None:
                found[target_rows.canonical_key(key, pk)] = tuple(dict(zip(("code", "qty"), hit))[c.name]
                                                                  for c in columns)
        return found

    def read_keys(self, db: Any, mapping: Any, after: Optional[list[Any]], limit: int) -> list[tuple[Any, ...]]:
        return [(code,) for code in sorted(self.target) if after is None or code > after[0]][:limit]

    def verify(self, monkeypatch: pytest.MonkeyPatch, *, reverse: bool = True) -> TableReport:
        self.patch(monkeypatch)
        return TableVerifier(dsql=_Db(), target=_Db(), info=self.info, mapping=self.mapping, mappings=self.mappings,
                             engine=PG, policy=EncodePolicy()).run(2, reverse=reverse)


@pytest.fixture
def recorded(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, Any]]:
    calls: list[tuple[str, Any]] = []
    monkeypatch.setattr(verify_log, "record_match", lambda db, key, ts: calls.append(("match", ts)))
    monkeypatch.setattr(verify_log, "record_mismatch", lambda db, key, detail: calls.append(("mismatch", detail)))
    return calls


# --------------------------------------------------------------------------- what is recorded


def test_a_whole_table_pass_without_differences_is_a_match(monkeypatch: pytest.MonkeyPatch,
                                                            recorded: list[tuple[str, Any]]) -> None:
    report = World().verify(monkeypatch)
    verify_mod.record(_Db(), report)  # type: ignore[arg-type]
    assert recorded == [("match", TS)]
    assert report.ok and report.whole_table_match and report.keys_checked == 4
    document = report.as_json()
    assert (document["extra_rows_checked"], document["last_known_good_recorded"],
            document["extra_rows_not_checked"]) == (True, True, None)


def test_a_pass_with_no_extra_records_no_match(monkeypatch: pytest.MonkeyPatch,
                                               recorded: list[tuple[str, Any]]) -> None:
    """The target has a row DSQL lacks. --skip-extra-rows cannot see it, and its pass used to be recorded
    as a match: cutback's orphan rule then took that match as proof of no such row."""
    world = World(extra=("zz",))
    quick = world.verify(monkeypatch, reverse=False)
    verify_mod.record(_Db(), quick)  # type: ignore[arg-type]
    assert recorded == []
    assert quick.ok and not quick.whole_table_match and quick.keys_checked == 0      # ok: what was asked found nothing
    document = quick.as_json()
    assert document["ok"] is True
    # extra_rows_not_checked keeps its meaning (a key that does not map back): null, as before.
    assert (document["extra_rows_checked"], document["last_known_good_recorded"],
            document["extra_rows_not_checked"]) == (False, False, None)

    full = world.verify(monkeypatch)                     # the same table with the search: the row is there
    verify_mod.record(_Db(), full)  # type: ignore[arg-type]
    assert full.extra == 1 and recorded == [("mismatch", full.detail())]


def test_a_pass_with_no_extra_still_records_the_differences_it_found(monkeypatch: pytest.MonkeyPatch,
                                                                     recorded: list[tuple[str, Any]]) -> None:
    report = World(missing=("b",)).verify(monkeypatch, reverse=False)
    verify_mod.record(_Db(), report)  # type: ignore[arg-type]
    assert [kind for kind, _ in recorded] == ["mismatch"] and recorded[0][1]["missing"] == 1
    assert not report.ok and report.as_json()["last_known_good_recorded"] is False
    # It did not look for extra rows: "0 extra" would say it found none.
    assert verify_cmd.table_line(verify_cmd.Outcome("app.codes", report)).startswith(
        "1 missing · 0 different · extra not checked · ")
    item = _item(report)
    # No count that is 0 on the item (re-test P-13); "extra not checked" says what was not looked at.
    assert item.detail.splitlines()[0] == ("1 missing · extra not checked · sample keys: b; none on a row the "
                                           "replicator wrote")
    assert "extra rows not checked: skipped (--skip-extra-rows)" in item.detail.splitlines()   # a mismatch was recorded


@pytest.mark.parametrize("change", [{"complete": False}, {"as_of_ts_ns": None}, {"extra_searched": False},
                                    {"missing": 1}])
def test_only_a_complete_pass_over_both_directions_is_a_whole_table_match(change: dict[str, Any]) -> None:
    report = TableReport("app.codes", "app.codes", complete=True, as_of_ts_ns=TS, extra_searched=True)
    assert report.whole_table_match
    assert not TableReport(**{**report.__dict__, **change}).whole_table_match


def test_a_key_that_does_not_map_back_records_neither_a_match_nor_a_mismatch(
        monkeypatch: pytest.MonkeyPatch, recorded: list[tuple[str, Any]]) -> None:
    """Design §8: verify skips only that table's extra check. Each pass used to record a mismatch
    with no difference in it, so the table showed as differing (verify_mismatch) forever."""
    report = World(char_key=True).verify(monkeypatch)
    verify_mod.record(_Db(), report)  # type: ignore[arg-type]
    assert recorded == []
    assert report.differences == 0 and report.reverse_skipped == CHAR_KEY
    assert not report.ok and not report.whole_table_match                   # the search it was asked for failed
    document = report.as_json()
    assert (document["ok"], document["extra_rows_checked"], document["last_known_good_recorded"],
            document["extra_rows_not_checked"]) == (False, False, False, CHAR_KEY)


def test_a_key_that_does_not_map_back_still_records_the_differences_found(
        monkeypatch: pytest.MonkeyPatch, recorded: list[tuple[str, Any]]) -> None:
    report = World(char_key=True, missing=("c",)).verify(monkeypatch)
    verify_mod.record(_Db(), report)  # type: ignore[arg-type]
    assert [kind for kind, _ in recorded] == ["mismatch"] and recorded[0][1]["missing"] == 1


# --------------------------------------------------------------------------- verify output


def _item(report: TableReport, context: Optional[verify_cmd.OriginContext] = None) -> Any:
    return verify_cmd._item(verify_cmd.Outcome(report.table, report), context or verify_cmd.OriginContext(),
                            verify_cmd.Options())


def _report(*reports: TableReport) -> Any:
    result = verify_cmd.Result([r.table for r in reports], [verify_cmd.Outcome(r.table, r) for r in reports])
    return verify_cmd.verify_report(result, verify_cmd.Options(as_of_replicated=True), verify_cmd.OriginContext(),
                                    rate=5, source="verify.source_rps", chunk_rows=5000)


def test_admin_verify_says_the_extra_row_search_was_skipped_and_nothing_was_recorded(
        monkeypatch: pytest.MonkeyPatch) -> None:
    quick = World().verify(monkeypatch, reverse=False)
    assert verify_cmd.table_line(verify_cmd.Outcome("app.codes", quick)).startswith(
        "no missing or different rows · extra not checked · ")
    item = _item(quick)
    assert (item.state, item.detail) == ("ok", "no missing or different rows; extra rows not checked "
                                               "(--skip-extra-rows), so no match is recorded")
    report = _report(quick)
    assert report.verdict_line == ("verify passed: no missing or different rows in 1 table; extra rows not checked, "
                                   "so no match is recorded")
    assert report.exit_code == 0                         # what was asked found nothing


def test_admin_verify_says_where_the_extra_row_search_stopped() -> None:
    """A key further on that does not map back stops the search after some keys were looked up."""
    stopped = TableReport("app.codes", "app.codes", complete=True, as_of_ts_ns=TS, keys_checked=1200, extra=2,
                          reverse_skipped="code: target value 'x ' does not map back to one DSQL value")
    assert verify_cmd.table_line(verify_cmd.Outcome("app.codes", stopped)).startswith(
        "0 missing · 0 different · 2 extra before the search stopped · ")
    details = _item(stopped).detail.splitlines()
    # "0 extra" stays when the search stopped: it found 2 before it did.
    assert details[0] == "2 extra before the search stopped; none on a row the replicator wrote"
    assert not any("never wrote" in line for line in details)          # the first line says it (re-test P-13)
    assert details[-1] == ("extra-row search stopped after 1,200 keys: code: target value 'x ' does not map back to "
                           "one DSQL value")


def test_admin_verify_does_not_offer_a_snapshot_for_a_table_whose_keys_do_not_map_back(
        monkeypatch: pytest.MonkeyPatch) -> None:
    unsearchable = World(char_key=True).verify(monkeypatch)
    different = World(missing=("a",)).verify(monkeypatch)
    different.table = "app.other"
    assert verify_cmd.table_line(verify_cmd.Outcome("app.codes", unsearchable)).startswith(
        "no missing or different rows · extra not checked · ")
    item = _item(unsearchable)
    assert (item.state, item.commands) == ("warn", ())          # nothing to run: no pass can search it
    assert item.detail == (f"no missing or different rows, but target rows DSQL lacks cannot be searched for: "
                           f"{CHAR_KEY}; no match is recorded")
    report = _report(unsearchable, different)
    assert report.verdict_line == "verify found 1 table that differs from DSQL, 1 cannot be searched for extra rows"
    assert [c.text for check in report.checks for c in check.commands] == [
        "dfr admin resync --tables app.other"]
    assert report.exit_code == 1
    assert _report(unsearchable).exit_code == verify_cmd.NOT_VERIFIED       # none differs: not verified (D15)
    # Exit 3 could not tell (STYLE rule 5); exit 1 is an answer, not a failure (re-test Q-68).
    assert _report(unsearchable).verdict_line == "verify cannot tell: 1 table cannot be searched for extra rows"


def test_the_runbook_quotes_what_verify_prints_for_a_pass_that_records_no_match(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """The runbook's Verification section quotes these lines as verify prints them. For a table it
    cannot search for target rows DSQL lacks: the screen's line 1 (G08-verify-cannot-tell, exit 3)
    with the reason in the table's ✗ row, the record its details: line points to, and that record's
    full rendering (what --verbose prints), which says that no match is recorded. The Activity log
    section's details: example is the pointer verify prints."""
    from pathlib import Path

    from dsql_fallback_replicator import activity

    runbook = " ".join((Path(__file__).resolve().parents[2] / "docs" / "runbook.md").read_text().split())
    quick = World().verify(monkeypatch, reverse=False)
    unsearchable = World(char_key=True).verify(monkeypatch)
    monkeypatch.setattr(activity, "said", lambda text: None)          # no command's record here
    monkeypatch.setattr(activity, "holds_detail", lambda settings=None: True)

    def shown(*, verbose: bool) -> list[str]:
        out = io.StringIO()
        result = verify_cmd.Result(["app.codes"], [verify_cmd.Outcome("app.codes", unsearchable)])
        verify_cmd._show(out, result, verify_cmd.Options(), verify_cmd.OriginContext(), facts=[], took=2.0,
                         verbose=verbose, color=False, screen=True, stop=None, apart=False)
        return out.getvalue().splitlines()

    screen, full = shown(verbose=False), " ".join(" ".join(shown(verbose=True)).split())
    assert screen[0] == "cannot tell: 1 table cannot be searched for target rows DSQL lacks"
    assert screen[1].startswith("  ✗ app.codes  ") and CHAR_KEY in screen[1]      # the reason, in the ✗ row
    assert "no match is recorded" not in "\n".join(screen)             # the record says it
    assert screen[-1] == "details: dfr logs --activity --grep verify -n 1 --output"
    assert _report(unsearchable).exit_code == verify_cmd.NOT_VERIFIED == 3
    assert f"target rows DSQL lacks cannot be searched for: {CHAR_KEY}; no match is recorded" in full
    # Each fragment as verify prints it (line 1, the details: line, the record) and as the runbook
    # quotes it.
    printed = {
        "no missing or different rows · extra not checked": verify_cmd.table_line(
            verify_cmd.Outcome("app.codes", quick)),
        "extra rows not checked, so no match is recorded": _report(quick).verdict_line,
        "cannot tell: 1 table cannot be searched for target rows DSQL lacks": screen[0],
        "dfr logs --activity --grep verify -n 1 --output": screen[-1],
        "target rows DSQL lacks cannot be searched for: <reason>; no match is recorded": full.replace(
            CHAR_KEY, "<reason>"),
    }
    for fragment, line in printed.items():
        assert fragment in line, (fragment, line)
        assert fragment in runbook, fragment
    assert (f"`{screen[0]}` (exit 3), with the reason in that table's `✗` row; its record "
            "(`dfr logs --activity --grep verify -n 1 --output`) has `target rows DSQL lacks cannot be searched "
            "for: <reason>; no match is recorded`") in runbook
    assert "no missing or different rows, but" not in runbook          # the --json item's words only
    pointer = screen[-1].removeprefix("details: ")
    assert f"a dim `details:` line that leads here, such as `{pointer}`: the record of that command" in runbook
    assert "--grep '^verify'" not in runbook                            # no screen prints it


def test_admin_verify_says_whether_the_differences_are_on_rows_the_replicator_wrote() -> None:
    """572 rows differed in one column that the migration had left out (NULL in DSQL) while the
    one row replicated since the cut over matched: the output said only "Fix with admin resync",
    which would have overwritten the target's good values with DSQL's NULLs."""
    baseline = TableReport("app.orders", "app.orders", complete=True, as_of_ts_ns=TS, extra_searched=True,
                           rows_checked=573, different=572, written_checked=1, columns={"shipping_address": 572},
                           samples=["1 (different: shipping_address)"])
    item = _item(baseline)
    details = item.detail.splitlines()
    # On the first line, which the default screen shows (re-test P-13, Q-69): no count that is 0,
    # and that the replicator wrote none of those rows, so the origin line goes.
    assert details[0] == ("572 different (columns: shipping_address) · sample keys: 1, …; none on a row the "
                          "replicator wrote")
    assert details[1] == "differing columns: shipping_address (572)"
    assert details[2] == "sample keys (1 of 572; different: shipping_address): 1"        # its kind once (P-18)
    assert len(details) == 3
    assert item.action is not None and item.action.startswith("if DSQL is right, make the target equal to it")
    assert "the target's values are overwritten, NULLs included" in item.action and "Fix with" not in item.action
    mixed = TableReport("app.orders", "app.orders", complete=True, as_of_ts_ns=TS, extra_searched=True,
                        rows_checked=10, different=2, missing=1, written_checked=10, written_differ=2)
    assert ("2 differences on rows the replicator wrote since the first init, 1 on a row without a "
            "replication watermark") in _item(mixed).detail.splitlines()
    assert "none on a row" not in _item(mixed).detail
    one = TableReport("app.orders", "app.orders", complete=True, as_of_ts_ns=TS, extra_searched=True,
                      rows_checked=10, different=1, written_checked=3)
    assert _item(one).detail.splitlines() == ["1 different; none on a row the replicator wrote"]


def test_sample_keys_of_one_kind_say_it_once() -> None:
    """``1 (different: status), 10 (different: status), …`` took 6 lines for 10 keys (re-test
    P-18). Of one kind, the kind is said once; of mixed kinds, each after its key."""
    one = TableReport("app.products", "app.products", complete=True, as_of_ts_ns=TS, extra_searched=True,
                      different=88, columns={"status": 88},
                      samples=[f"{k} (different: status)" for k in (1, 10, 11, 12, 13, 14, 15, 16, 17, 18)])
    assert verify_cmd._samples(one) == ("sample keys (10 of 88; different: status): 1, 10, 11, 12, 13, 14, 15, 16, "
                                        "17, 18")
    mixed = TableReport("app.t", "app.t", missing=1, different=1, samples=["7 (missing)", "8 (different: a, b)"])
    assert verify_cmd._samples(mixed) == "sample keys (2 of 2): 7 (missing), 8 (different: a, b)"
    # A text key may hold " (": the kind is the last parenthesis that is one.
    odd = TableReport("app.t", "app.t", missing=2, samples=["x (y) (missing)", "z (missing)"])
    assert verify_cmd._samples(odd) == "sample keys (2 of 2; missing): x (y), z"
    unknown = TableReport("app.t", "app.t", missing=1, samples=["x"])                      # not verify's shape
    assert verify_cmd._samples(unknown) == "sample keys (1 of 1): x"


def test_admin_verify_claims_never_written_only_when_it_can_know() -> None:
    """A key has no watermark also when its change is a dead letter or held, or when watermark GC
    removed it (Kinesis retention plus 8 days): "already differed at the cut over" would then send
    the operator to correct DSQL with the target's stale value."""
    from dsql_fallback_replicator.cli.verify_cmd import OriginContext

    report = TableReport("app.orders", "app.orders", complete=True, as_of_ts_ns=TS, extra_searched=True,
                         rows_checked=5, different=2)
    pending = _item(report, OriginContext(True, {"app.orders": (1, 0)}))
    assert pending.detail.splitlines()[0] == "2 different"                  # no claim it cannot make
    assert pending.detail.splitlines()[1] == (
        "all 2 differences are on rows without a replication watermark, and the table has 1 pending dead "
        "letter and 0 held records: changes the target has not got yet")
    # The commands on lines of their own (D108): see them first, or make the target equal to DSQL,
    # each remedy a block of its own (S13: no "the first two; the last one").
    assert [(note, [c.text for c in block]) for note, block in pending.remedies] == [
        ("it has 1 pending dead letter and 0 held records, changes the target has not got yet: see them",
         ["dfr admin dlq", "dfr status --verbose"]),
        ("or make the target equal to DSQL (the target's values are overwritten, NULLs included)",
         ["dfr admin resync --tables app.orders"])]
    old = _item(report, OriginContext(False)).detail.splitlines()
    assert old[0] == "2 different" and "written before the watermark horizon" in old[1]
    assert "already differed" not in old[1]
    fresh = _item(report, OriginContext(True)).detail.splitlines()
    # The clause on the first line only, and no "already differed": a fact, not a guess at its cause.
    assert fresh == ["2 different; none on a row the replicator wrote"]


def test_the_full_rendering_says_where_the_differences_are_and_the_rows_replication_wrote() -> None:
    """G08-verify-verbose: under a differing table's line, where the differences are (only when
    line 1 does not say it: rows replication wrote, pending changes, gone watermarks) and
    ``rows replication wrote: <n>, and …``; the same conditions as the JSON's ``_origin``."""
    from dsql_fallback_replicator.cli.verify_cmd import OriginContext

    report = TableReport("app.orders", "app.orders", complete=True, as_of_ts_ns=TS, extra_searched=True,
                         rows_checked=5, different=2)
    assert verify_cmd._full_details(report, OriginContext()) == ["rows replication wrote: none"]
    pending = verify_cmd._full_details(report, OriginContext(True, {"app.orders": (1, 0)}))
    assert pending[0] == ("all 2 differences are in rows without a replication watermark, and the table has 1 "
                          "pending dead letter and 0 held records: changes the target has not got yet")
    old = verify_cmd._full_details(report, OriginContext(False))
    assert "written before the watermark horizon" in old[0] and old[0].endswith("so this cannot tell why they differ")
    mixed = TableReport("app.orders", "app.orders", complete=True, as_of_ts_ns=TS, extra_searched=True,
                        rows_checked=10, different=2, missing=1, written_checked=10, written_differ=2)
    assert verify_cmd._full_details(mixed, OriginContext()) == [
        "2 differences in rows replication wrote since the first init, 1 in a row without a replication watermark",
        "rows replication wrote: 10, and 2 of them differ"]
    one = TableReport("app.orders", "app.orders", complete=True, as_of_ts_ns=TS, extra_searched=True,
                      rows_checked=10, different=1, written_checked=1, written_differ=1)
    assert verify_cmd._full_details(one, OriginContext()) == [
        "1 difference in a row replication wrote since the first init", "rows replication wrote: 1, and it differs"]
    assert verify_cmd._written(TableReport("app.t", "app.t", written_checked=3)) == (
        "rows replication wrote: 3, and they match")
    assert verify_cmd._written(TableReport("app.t", "app.t", written_checked=1)) == (
        "rows replication wrote: 1, and it matches")


def test_the_record_s_mismatch_says_whether_replication_wrote_a_row_that_differs() -> None:
    """``differences_on_written_rows`` in verify_log's mismatch detail (G08): status can then say
    what verify said of it (canonical 4) instead of "compare again"."""
    report = TableReport("app.orders", "app.orders", different=2, written_checked=4, written_differ=1)
    assert report.detail()["differences_on_written_rows"] == 1
    assert TableReport("app.orders", "app.orders", different=2).detail()["differences_on_written_rows"] == 0


def test_a_recheck_recounts_the_differences_on_written_keys() -> None:
    """The re-check recounted missing, different and extra from the confirmed differences but
    kept the pass's count on written keys: 2 of 1 difference, and "-1 on rows it never wrote"."""
    from dsql_fallback_replicator.supervisor.verify import Suspect, TableVerifier

    verifier = object.__new__(TableVerifier)
    verifier.report = TableReport("app.t", "app.t", different=2, written_differ=2, ranges=[["1", None]])
    verifier.suspects = [Suspect("different", "1", (10, False), 100, ("a",), 0),
                         Suspect("different", "2", (10, False), 100, ("a",), 0)]
    verifier.apply_recheck({"1": (10, False), "2": (50, False)}, set())      # key 2 caught up since the read
    assert verifier.report.differences == 1 and verifier.report.written_differ == 1


# --------------------------------------------------------------------------- rollback


def _status(unsearched: dict[str, str]) -> Any:
    return SimpleNamespace(doc={"verify": {"extra_rows_not_checked": unsearched}})


def test_cutback_says_why_a_table_can_never_be_verified(monkeypatch: pytest.MonkeyPatch) -> None:
    """Without a reason the table looked like any table waiting for its first verification, whose
    action (wait, verify again) never helps for this one."""
    matched = verify_log.Entry("", datetime(2026, 11, 1, tzinfo=timezone.utc), 10, None, None)
    entries = {"app.a": matched, "app.b": matched}                     # app.codes and app.c never matched
    monkeypatch.setattr(cutback_cmd.verify_log, "entries", lambda db: entries)
    mappings = SimpleNamespace(tables={k: SimpleNamespace(replicable=True) for k in ("app.a", "app.b", "app.c",
                                                                                      "app.codes")})
    checks = Checklist()
    cutback_cmd._check_verified(_Db(), mappings, checks, _status({"app.codes": CHAR_KEY, "app.b": CHAR_KEY}))
    assert [(c.state, c.detail, c.action) for c in checks.items] == [
        ("fail", "1 table has never been verified against DSQL: app.c",
         "verify it now (or wait for continuous verification), or accept it with --force"),
        ("fail", "1 table can never be verified: verify found no missing or different rows but cannot search "
                 f"it for target rows DSQL lacks, so it records no match: app.codes ({CHAR_KEY})",
         cutback_cmd.UNSEARCHABLE_ACTION),
        # Its match does not speak for target rows added since; a key that does not map back is often one.
        ("fail", "1 table matched DSQL before, but later verifications could not search it for target rows "
                 f"DSQL lacks, so that match no longer speaks for it: app.b ({CHAR_KEY})",
         cutback_cmd.UNSEARCHABLE_ACTION)]
    # The command on a line of its own (D108): the one table to verify.
    assert [[c.text for c in check.commands] for check in checks.items] == [["dfr verify --tables app.c"], [], []]


def test_cutback_verify_tells_differences_from_tables_it_cannot_search(monkeypatch: pytest.MonkeyPatch) -> None:
    unsearchable = World(char_key=True).verify(monkeypatch).as_json()
    different = {**World(missing=("a",)).verify(monkeypatch).as_json(), "table": "app.other"}

    def run_verify(cfg: Any, services: Any, *, out: io.StringIO, **kwargs: Any) -> int:
        out.write(json.dumps({"schema_version": 1, "ok": False, "tables": [unsearchable, different]}))
        return 1

    monkeypatch.setattr(verify_cmd, "run_verify", run_verify)
    checks = Checklist()
    cutback_cmd._verify(None, None, checks)  # type: ignore[arg-type]
    assert [(c.state, c.detail) for c in checks.items] == [
        ("fail", "1 table differs from DSQL: app.other"),
        ("fail", f"1 table has no missing or different rows but cannot be searched for target rows DSQL "
                 f"lacks: app.codes ({CHAR_KEY})")]
    # No pronoun without its noun ("to see the differences", re-test P-13): its command compares again.
    assert checks.items[0].action == "compare again, then decide which side is right"
    assert [c.text for c in checks.items[0].commands] == ["dfr verify --tables app.other"]


def test_cutback_verify_with_only_tables_it_cannot_search_says_no_match() -> None:
    unsearchable = {"table": "app.codes", "ok": False, "missing": 0, "different": 0, "extra": 0,
                    "extra_rows_not_checked": CHAR_KEY}

    def run_verify(cfg: Any, services: Any, *, out: io.StringIO, **kwargs: Any) -> int:
        out.write(json.dumps({"schema_version": 1, "ok": False, "tables": [unsearchable]}))
        return 1

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(verify_cmd, "run_verify", run_verify)
        checks = Checklist()
        cutback_cmd._verify(None, None, checks)  # type: ignore[arg-type]
    assert [c.state for c in checks.items] == ["fail"]          # no "N table(s) match DSQL" next to it


# --------------------------------------------------------------------------- empty mismatches of earlier versions

AT = datetime(2026, 11, 1, tzinfo=timezone.utc)
EMPTY = {"missing": 0, "different": 0, "extra": 0, "columns": {}, "samples": [], "ranges": []}


def empty_mismatch(*, matched: bool = False) -> verify_log.Entry:
    """What every pass over a table whose keys do not map back recorded before D91."""
    return verify_log.Entry("app.codes", AT - timedelta(days=1) if matched else None, 10 if matched else None,
                            AT, dict(EMPTY))


def test_an_empty_mismatch_from_an_earlier_version_is_not_a_mismatch() -> None:
    assert not empty_mismatch().mismatching and empty_mismatch().unsearched_since_match
    assert not empty_mismatch(matched=True).mismatching and empty_mismatch(matched=True).unsearched_since_match
    real = verify_log.Entry("app.codes", None, None, AT, {**EMPTY, "missing": 1})
    assert real.mismatching and not real.unsearched_since_match
    # Only a detail with every count at 0 is empty: one without them stays a mismatch.
    assert verify_log.Entry("app.codes", None, None, AT, {"extra": 1}).mismatching
    assert verify_log.Entry("app.codes", None, None, AT, None).mismatching
    later = verify_log.Entry("app.codes", AT + timedelta(hours=1), 20, AT, dict(EMPTY))   # matched since
    assert not later.mismatching and not later.unsearched_since_match


def test_status_does_not_count_an_empty_mismatch_from_an_earlier_version(monkeypatch: pytest.MonkeyPatch) -> None:
    """After an upgrade such a table used to stay verify_mismatch forever: no pass can match it."""
    monkeypatch.setattr(verify_mod.verify_log, "entries", lambda db, keys: {"app.codes": empty_mismatch()})
    verifier = SimpleNamespace(state=lambda: {"extra_rows_not_checked": {"app.codes": CHAR_KEY},
                                              "extra_rows_not_checked_count": 1})
    block = verify_mod.summary(_Db(), ["app.codes"], verifier, enabled=True)  # type: ignore[arg-type]
    assert (block["mismatching"], block["mismatching_tables"], block["unverified"]) == (0, [], 1)
    assert block["extra_rows_not_checked"] == {"app.codes": CHAR_KEY}


def test_status_counts_the_tables_that_differ_only_in_rows_replication_never_wrote(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """Canonical 4: status says "only in rows replication never wrote" when every differing table's
    record says none of its differences is on a written row (``mismatching_unwritten`` equal to
    ``mismatching``). A record from before ``differences_on_written_rows`` is not known, so it is
    not counted; neither is a flag that is not a number."""
    def mismatch(key: str, **written: Any) -> verify_log.Entry:
        return verify_log.Entry(key, None, None, AT, {**EMPTY, "different": 2, **written})

    found = {"app.unwritten": mismatch("app.unwritten", differences_on_written_rows=0),
             "app.written": mismatch("app.written", differences_on_written_rows=1),
             "app.old": mismatch("app.old"),
             "app.flag": mismatch("app.flag", differences_on_written_rows=False),
             "app.matched": verify_log.Entry("app.matched", AT, 10, None, None)}
    monkeypatch.setattr(verify_mod.verify_log, "entries", lambda db, keys: {k: found[k] for k in keys})
    block = verify_mod.summary(_Db(), list(found), None, enabled=True)  # type: ignore[arg-type]
    assert (block["mismatching"], block["mismatching_unwritten"]) == (4, 1)
    assert block["mismatching_tables"] == ["app.flag", "app.old", "app.unwritten", "app.written"]
    # Every differing table's differences on unwritten rows: the two counts are equal.
    only = verify_mod.summary(_Db(), ["app.unwritten", "app.matched"], None, enabled=True)  # type: ignore[arg-type]
    assert (only["mismatching"], only["mismatching_unwritten"]) == (1, 1)
    # A table that matched since its mismatch is not counted either.
    later = {"app.unwritten": verify_log.Entry("app.unwritten", AT + timedelta(hours=1), 20, AT,
                                               found["app.unwritten"].mismatch_detail)}
    monkeypatch.setattr(verify_mod.verify_log, "entries", lambda db, keys: later)
    again = verify_mod.summary(_Db(), ["app.unwritten"], None, enabled=True)  # type: ignore[arg-type]
    assert (again["mismatching"], again["mismatching_unwritten"]) == (0, 0)


def test_a_mismatch_records_whether_replication_wrote_its_differences() -> None:
    """What ``mismatching_unwritten`` reads: ``TableReport.detail`` keeps the count."""
    assert TableReport("app.codes", "app.codes", different=3).detail()["differences_on_written_rows"] == 0
    assert TableReport("app.codes", "app.codes", different=3, written_differ=2).detail()[
        "differences_on_written_rows"] == 2


def _check(entries: dict[str, verify_log.Entry], listed: dict[str, str], count: Optional[int] = None,
           tables: tuple[str, ...] = ("app.codes",)) -> list[tuple[str, str, Optional[str]]]:
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(cutback_cmd.verify_log, "entries", lambda db: entries)
        mappings = SimpleNamespace(tables={k: SimpleNamespace(replicable=True) for k in tables})
        checks = Checklist()
        report = SimpleNamespace(doc={"verify": {"extra_rows_not_checked": listed,
                                                 **({"extra_rows_not_checked_count": count} if count else {})}})
        cutback_cmd._check_verified(_Db(), mappings, checks, report)
    return [(c.state, c.detail, c.action) for c in checks.items]


def test_cutback_reads_an_empty_mismatch_from_an_earlier_version_as_a_table_it_cannot_search() -> None:
    """Not "differed" (with `verify` as the action, which never clears it), and not "matched"
    when the empty mismatch came after a match: that pass could not search the table."""
    [(state, detail, action)] = _check({"app.codes": empty_mismatch()}, {"app.codes": CHAR_KEY})
    assert (state, action) == ("fail", cutback_cmd.UNSEARCHABLE_ACTION)
    assert detail.startswith("1 table can never be verified") and detail.endswith(f"app.codes ({CHAR_KEY})")
    # Before continuous verify reaches the table after the upgrade: verify_log alone says it.
    [(state, detail, action)] = _check({"app.codes": empty_mismatch(matched=True)}, {})
    assert (state, action) == ("fail", cutback_cmd.UNSEARCHABLE_ACTION)
    assert detail.startswith("1 table matched DSQL before, but later verifications could not search it")
    assert detail.endswith(f"app.codes ({verify_log.UNSEARCHED_BEFORE})")


def test_a_mismatch_verify_cannot_clear_is_said_once_with_what_clears_it() -> None:
    """Its passes record no match, and a pass with no difference records nothing: verifying again,
    the action for any other mismatch, never clears it."""
    differed = verify_log.Entry("app.codes", AT - timedelta(days=1), 10, AT, {**EMPTY, "missing": 2})
    [(state, detail, action)] = _check({"app.codes": differed}, {"app.codes": CHAR_KEY})
    assert state == "fail"
    assert detail == ("1 table differed from DSQL at its last verification, and verify cannot clear that: it "
                      "cannot search it for target rows DSQL lacks, so it records no match: "
                      f"app.codes ({CHAR_KEY})")
    assert action is not None and action.startswith("this lists the differences")


def test_tables_the_status_document_does_not_name_still_fail() -> None:
    """It names 20; a 21st that matched before would otherwise pass."""
    keys = tuple(f"app.t{i:02}" for i in range(21))
    matched = verify_log.Entry("", AT, 10, None, None)
    found = _check({k: matched for k in keys}, {k: CHAR_KEY for k in keys[:20]}, count=21, tables=keys)
    assert [detail.split(":")[0] for _, detail, _ in found] == [
        "20 tables matched DSQL before, but later verifications could not search them for target rows DSQL lacks, "
        "so that match no longer speaks for them",
        "1 more table cannot be searched for target rows DSQL lacks; the status document names only 20"]
    assert found[-1][2] == "to name them all"
    assert _check({"app.codes": matched}, {})[0][0] == "ok"
