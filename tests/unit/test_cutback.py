# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Pure parts of ``rollback`` (task 12): when orphans block, key generator changes, the dry run's
reminder, the holds check's text and the command line."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any

import pytest

from dsql_fallback_replicator.cli import cutback_cmd
from dsql_fallback_replicator.cli.main import parse_args
from dsql_fallback_replicator.cli.output import Check, Checklist
from dsql_fallback_replicator.config import ReplicatorConfig
from dsql_fallback_replicator.meta import verify_log
from dsql_fallback_replicator.meta.cutback_log import dry_run_summary
from dsql_fallback_replicator.target.integrity import Coverage, OrphanScan, verification_coverage
from dsql_fallback_replicator.target.sequences import Generator

NOW = datetime(2026, 11, 1, 12, tzinfo=timezone.utc)
SECOND = 1_000_000_000
MATCHED_AT = NOW - timedelta(hours=1)
MATCHED_NS = int(MATCHED_AT.timestamp()) * SECOND
VOUCHES = Coverage(True, "the child table matched DSQL at its last verification (…) with no change since")
STALE = Coverage(False, "the child table has changed since its last match (3 rows)")


def scan(orphans: int, enforced: bool | None, samples: int, confirmed: int, error: str | None = None,
         coverage: Coverage | None = None) -> OrphanScan:
    result = OrphanScan("app.orders", "app.orders", "fk", ("customer_id",), "app.customers", ("id",), enforced,
                        rows_scanned=100, orphans=orphans, samples=[(i,) for i in range(samples)], error=error)
    result.in_dsql = {str(i): "orphan in DSQL too" if i < confirmed else "parent exists in DSQL"
                      for i in range(samples)}
    result.coverage = coverage
    return result


@pytest.mark.parametrize(("orphans", "enforced", "samples", "confirmed", "blocking"), [
    (0, True, 0, 0, False),
    (0, False, 0, 0, False),
    (2, True, 2, 0, True),            # DSQL enforces the FK: any orphan is replication's
    (2, None, 2, 0, True),            # unknown: assume it is
    (2, False, 2, 2, False),          # every orphan is an orphan in DSQL too
    (2, False, 2, 1, True),           # one has its parent in DSQL
    (30, False, 20, 20, True),        # more orphans than were looked up, no verification asked
    (2, False, 3, 2, True),           # a third sample (counted and sampled apart) has its parent in DSQL
    (2, False, 3, 3, False),          # every sample, more than counted, is an orphan in DSQL too
])
def test_when_orphans_block(orphans: int, enforced: bool | None, samples: int, confirmed: int, blocking: bool) -> None:
    assert scan(orphans, enforced, samples, confirmed).blocking is blocking


def test_a_failed_scan_blocks() -> None:
    assert scan(0, True, 0, 0, error="permission denied").blocking


# --------------------------------------------------------------------------- orphans beyond the samples


@pytest.mark.parametrize(("orphans", "enforced", "samples", "confirmed", "coverage", "blocking"), [
    (30, False, 20, 20, VOUCHES, False),   # every sample in DSQL too, the verification speaks for the rest
    (30, False, 20, 20, STALE, True),      # the verification does not cover them
    (30, False, 20, 19, VOUCHES, True),    # a sample has its parent in DSQL: no verification outweighs it
    (30, False, 20, 0, VOUCHES, True),     # DSQL not asked (unreachable)
    (30, None, 20, 20, VOUCHES, True),     # DSQL FK unknown
    (30, True, 20, 20, VOUCHES, True),     # DSQL enforces it: an orphan cannot be DSQL's
])
def test_orphans_beyond_the_samples(orphans: int, enforced: bool | None, samples: int, confirmed: int,
                                    coverage: Coverage, blocking: bool) -> None:
    assert scan(orphans, enforced, samples, confirmed, coverage=coverage).blocking is blocking


def test_a_failed_scan_blocks_whatever_the_verification_says() -> None:
    assert scan(30, False, 20, 20, error="statement timeout", coverage=VOUCHES).blocking


@pytest.mark.parametrize(("orphans", "enforced", "samples", "confirmed", "error", "needed"), [
    (30, False, 20, 20, None, True),
    (20, False, 20, 20, None, False),      # every orphan was looked up: the samples are enough
    (30, False, 20, 19, None, False),      # blocks on the samples alone
    (30, None, 20, 20, None, False),
    (30, True, 20, 0, None, False),
    (30, False, 20, 20, "timeout", False),
])
def test_which_scans_ask_the_verification(orphans: int, enforced: bool | None, samples: int, confirmed: int,
                                          error: str | None, needed: bool) -> None:
    assert scan(orphans, enforced, samples, confirmed, error=error).needs_coverage is needed


def entry(match_ns: int | None = MATCHED_NS, mismatch_at: datetime | None = None) -> verify_log.Entry:
    matched_at = None if match_ns is None else datetime.fromtimestamp(match_ns // SECOND, timezone.utc)
    return verify_log.Entry("app.orders", matched_at, match_ns, mismatch_at, {"missing": 1} if mismatch_at else None)


def cover(found: verify_log.Entry | None, changed: int = 0, *, cutover_ns: int | None = None,
          horizon_ns: int = MATCHED_NS - 9 * 86_400 * SECOND) -> Coverage:
    return verification_coverage(found, lambda ts: changed, cutover_ns=cutover_ns, horizon_ns=horizon_ns)


def test_a_recent_match_with_no_change_since_covers() -> None:
    found = cover(entry(), cutover_ns=MATCHED_NS - 3600 * SECOND)
    assert found.covers
    assert found.reason == ("the child table matched DSQL at its last verification (2026-11-01 11:00:00 UTC) "
                            "with no change since")
    assert cover(entry()).covers                       # no baseline.cutover_at: nothing to compare with


@pytest.mark.parametrize(("found", "changed", "cutover_ns", "horizon_ns", "reason"), [
    (None, 0, None, 0, "the child table has never matched DSQL"),
    (entry(None, MATCHED_AT), 0, None, 0, "the child table has never matched DSQL"),
    (entry(mismatch_at=MATCHED_AT + timedelta(minutes=5)), 0, None, 0,
     "the child table differed from DSQL at its last verification"),
    (entry(), 0, MATCHED_NS + 1, 0,
     "the child table last matched DSQL before the cut over (baseline.cutover_at)"),
    (entry(), 0, None, MATCHED_NS + 1,
     "the child table last matched DSQL too long ago to count its changes since (watermark cleanup)"),
    (entry(), 1_234, None, 0, "the child table has changed since its last match (1,234 rows)"),
])
def test_what_keeps_the_verification_from_covering(found: verify_log.Entry | None, changed: int,
                                                   cutover_ns: int | None, horizon_ns: int, reason: str) -> None:
    assert cover(found, changed, cutover_ns=cutover_ns, horizon_ns=horizon_ns) == Coverage(False, reason)


def test_a_match_after_a_mismatch_counts_again() -> None:
    assert cover(entry(mismatch_at=MATCHED_AT - timedelta(minutes=5))).covers


def test_changes_are_counted_from_the_time_the_match_is_valid_as_of() -> None:
    """From verify's 1 s margin before it: a row changed within it was skipped, not compared."""
    asked: list[int] = []

    def changes_since(ts_ns: int) -> int:
        asked.append(ts_ns)
        return 0

    assert verification_coverage(entry(), changes_since, cutover_ns=None, horizon_ns=0).covers
    assert asked == [MATCHED_NS - SECOND - 1]


def test_changes_are_not_counted_when_the_verification_cannot_cover_anyway() -> None:
    def changes_since(ts_ns: int) -> int:
        raise AssertionError("counted the watermarks of a table that never matched")

    assert not verification_coverage(None, changes_since, cutover_ns=None, horizon_ns=0).covers


def test_the_scan_document_shows_what_the_verification_said() -> None:
    assert scan(30, False, 20, 20, coverage=STALE).as_json()["verification"] == {
        "covers": False, "reason": "the child table has changed since its last match (3 rows)"}
    assert scan(2, False, 2, 2).as_json()["verification"] is None


def report(*scans: OrphanScan) -> list[tuple[str, str, str | None]]:
    checks = Checklist()
    cutback_cmd._report_orphans(list(scans), checks)
    return [(c.state, c.detail, " ".join([c.action or "", *(cmd.text for cmd in c.commands)]))
            for c in checks.items if c.detail.startswith("app.orders.fk")]


def test_orphans_the_verification_covers_only_warn() -> None:
    [(state, detail, _)] = report(scan(30, False, 20, 20, coverage=VOUCHES))
    assert state == "warn"
    assert detail.endswith(": the 20 samples are orphans in DSQL too and the child table matched DSQL at its last "
                           "verification (…) with no change since: not a replication error")


def test_orphans_the_verification_does_not_cover_say_why() -> None:
    [(state, detail, action)] = report(scan(30, False, 20, 20, coverage=STALE))
    assert state == "fail"
    assert detail.endswith("; 20 of 20 samples are orphans in DSQL too; the other 10 were not looked up and the "
                           "child table has changed since its last match (3 rows)")
    assert action is not None and "dfr verify --tables app.orders" in action and "--force" in action


def test_orphan_lines_without_a_verification_are_unchanged() -> None:
    [(state, detail, _)] = report(scan(2, False, 2, 2))
    assert state == "warn" and detail.endswith(": DSQL has the same orphans, so they are not a replication error")
    [(state, detail, action)] = report(scan(30, False, 20, 19))
    assert state == "fail" and detail.endswith("; 19 of 20 samples are orphans in DSQL too")
    assert action == ("orphans are normal while changes are in flight: check that the lag is 0 and run it again; "
                      "if they remain, verify the table dfr verify --tables app.orders")


class _Db:
    def __init__(self) -> None:
        self.rollbacks = 0

    def rollback(self) -> None:
        self.rollbacks += 1


def mapped(*parents: str) -> Any:
    """Mappings in which each target table ``parents`` names is replicated from ``dsql.<name>``."""
    return SimpleNamespace(tables={f"dsql.{p.split('.')[1]}": SimpleNamespace(
        source_key=f"dsql.{p.split('.')[1]}", target_key=p, replicable=True) for p in parents})


def vouch(db: _Db, scans: list[OrphanScan], *, cutover_at: datetime | None, now: datetime,
          mappings: Any = None, listed: dict[str, str] | None = None) -> None:
    maps = mapped("app.customers") if mappings is None else mappings
    cutback_cmd._vouch_by_verification(db, scans, maps, cutover_at=cutover_at, now=now,  # type: ignore[arg-type]
                                       listed=listed)


def test_the_verification_is_asked_only_for_scans_that_need_it(monkeypatch: pytest.MonkeyPatch) -> None:
    db = _Db()
    looked_up: list[set[str]] = []
    counted: list[tuple[str, int]] = []

    def entries(_db: object, keys: set[str]) -> dict[str, verify_log.Entry]:
        looked_up.append(set(keys))
        return {"dsql.orders": entry(), "dsql.customers": entry()}

    def changes_since(_db: object, target_key: str, ts_ns: int) -> int:
        counted.append((target_key, ts_ns))
        return 0

    monkeypatch.setattr(cutback_cmd.verify_log, "entries", entries)
    monkeypatch.setattr(cutback_cmd.verify_log, "changes_since", changes_since)
    beyond = scan(30, False, 20, 20)
    beyond.source_key = "dsql.orders"      # verify_log is keyed by the DSQL table, watermarks by the target's
    covered = scan(2, False, 2, 2)
    vouch(db, [beyond, covered], cutover_at=MATCHED_AT - timedelta(days=1), now=NOW)
    assert looked_up == [{"dsql.orders", "dsql.customers"}]
    assert counted == [("app.orders", MATCHED_NS - SECOND - 1), ("app.customers", MATCHED_NS - SECOND - 1)]
    assert beyond.coverage is not None and beyond.coverage.covers and not beyond.blocking
    assert beyond.coverage.reason == (
        "the child table matched DSQL at its last verification (2026-11-01 11:00:00 UTC) with no change since, "
        "and the parent table matched DSQL at its last verification (2026-11-01 11:00:00 UTC) with no change since")
    assert covered.coverage is None and db.rollbacks == 1


def test_the_parent_table_must_be_covered_too(monkeypatch: pytest.MonkeyPatch) -> None:
    """The samples are the lowest keys: for the other orphans only the parent table's
    verification says DSQL has no parent the target lacks. It is not asked when the child's
    verification does not cover."""
    found = {"app.orders": entry()}
    counted: list[str] = []
    monkeypatch.setattr(cutback_cmd.verify_log, "entries", lambda _db, keys: dict(found))
    monkeypatch.setattr(cutback_cmd.verify_log, "changes_since",
                        lambda _db, key, ts: counted.append(key) or (4 if key == "app.customers" else 0))

    def coverage(mappings: Any = None) -> Coverage | None:
        beyond = scan(30, False, 20, 20)
        vouch(_Db(), [beyond], cutover_at=None, now=NOW, mappings=mappings)
        assert beyond.blocking is not (beyond.coverage is not None and beyond.coverage.covers)
        return beyond.coverage

    assert coverage() == Coverage(False, "the parent table has never matched DSQL")
    assert coverage(mapped()) == Coverage(False, "the parent table is not replicated: no verification speaks for it")
    found["dsql.customers"] = entry(mismatch_at=MATCHED_AT + timedelta(minutes=5))
    assert coverage() == Coverage(False, "the parent table differed from DSQL at its last verification")
    found["dsql.customers"] = entry()
    assert coverage() == Coverage(False, "the parent table has changed since its last match (4 rows)")
    found["app.orders"] = entry(mismatch_at=MATCHED_AT + timedelta(minutes=5))
    counted.clear()
    assert coverage() == Coverage(False, "the child table differed from DSQL at its last verification")
    assert counted == []


CHAR_KEY = "id: DSQL text key stored in a fixed-length bpchar column"


def test_a_table_verify_cannot_search_does_not_cover(monkeypatch: pytest.MonkeyPatch) -> None:
    """D91: a match from before verify could no longer search the table for target rows DSQL
    lacks does not rule them out. A key that does not map back is often one replication could
    not have written: a row only the target has, which leaves no watermark."""
    found = {"app.orders": entry(), "dsql.customers": entry()}
    monkeypatch.setattr(cutback_cmd.verify_log, "entries", lambda _db, keys: dict(found))
    monkeypatch.setattr(cutback_cmd.verify_log, "changes_since", lambda _db, key, ts: 0)

    def coverage(listed: dict[str, str] | None = None) -> Coverage | None:
        beyond = scan(30, False, 20, 20)
        vouch(_Db(), [beyond], cutover_at=None, now=NOW, listed=listed)
        return beyond.coverage

    assert coverage() is not None and coverage().covers  # type: ignore[union-attr]
    assert coverage({"app.orders": CHAR_KEY}) == Coverage(
        False, f"the child table cannot be searched for target rows DSQL lacks ({CHAR_KEY})", unsearchable=True)
    assert coverage({"dsql.customers": CHAR_KEY}) == Coverage(
        False, f"the parent table cannot be searched for target rows DSQL lacks ({CHAR_KEY})", unsearchable=True)
    # An earlier version recorded an empty mismatch for such a pass: verify_log alone says it.
    found["dsql.customers"] = verify_log.Entry("dsql.customers", MATCHED_AT, MATCHED_NS, MATCHED_AT + timedelta(1),
                                               {"missing": 0, "different": 0, "extra": 0})
    assert coverage() == Coverage(False, "the parent table cannot be searched for target rows DSQL lacks "
                                         f"({verify_log.UNSEARCHED_BEFORE})", unsearchable=True)


def test_orphans_of_a_table_verify_cannot_search_are_not_sent_to_verify_again() -> None:
    unsearchable = Coverage(False, f"the child table cannot be searched for target rows DSQL lacks ({CHAR_KEY})",
                            unsearchable=True)
    [(state, _, action)] = report(scan(30, False, 20, 20, coverage=unsearchable))
    assert state == "fail" and action is not None
    assert "verify" not in action and "--force" in action and "key maps back" in action


def test_cutback_asks_the_verifications_after_dsql_and_before_reporting(monkeypatch: pytest.MonkeyPatch) -> None:
    """The orphan check: scan, look the samples up in DSQL, ask the verifications (with
    baseline.cutover_at), then report."""
    calls: list[Any] = []
    scans = [scan(30, False, 20, 20)]
    mappings = SimpleNamespace(tables={})
    cutover = MATCHED_AT - timedelta(days=1)
    monkeypatch.setattr(cutback_cmd, "_quick_checks", lambda *args, **kw: cutback_cmd._Quick(None, 0, 0, 0))
    monkeypatch.setattr(cutback_cmd, "_check_identity", lambda *args: None)
    monkeypatch.setattr(cutback_cmd, "columns_not_replicated", lambda found: {})
    monkeypatch.setattr(cutback_cmd.integrity, "scan_orphans", lambda *args, **kwargs: scans)
    monkeypatch.setattr(cutback_cmd, "_open_dsql", lambda *args: SimpleNamespace(close=lambda: calls.append("close")))
    monkeypatch.setattr(cutback_cmd.integrity, "confirm_in_dsql", lambda *args: calls.append("dsql"))
    listed = {"app.codes": "code: DSQL text key stored in a fixed-length bpchar column"}
    monkeypatch.setattr(cutback_cmd, "_vouch_by_verification", lambda db, found, maps, *, cutover_at, now, listed:
                        calls.append(("vouch", found is scans, maps is mappings, cutover_at, listed)))
    monkeypatch.setattr(cutback_cmd, "_report_orphans", lambda found, checks: calls.append("report"))
    monkeypatch.setattr(cutback_cmd.integrity, "global_settings", lambda db: [])
    monkeypatch.setattr(cutback_cmd, "_check_verified", lambda *args, **kw: None)
    cfg = SimpleNamespace(baseline=SimpleNamespace(cutover_at=cutover),
                          target=SimpleNamespace(engine="aurora-postgresql"))
    status = SimpleNamespace(doc={"verify": {"extra_rows_not_checked": listed}})
    cutback_cmd._check_replication(cfg, object(), None, status,  # type: ignore[arg-type]
                                   SimpleNamespace(mappings=mappings, target=None, dsql=None), cutback_cmd._Findings(),
                                   SimpleNamespace(chunk_rows=10, verify=False, mode="dry-run", wait=None))
    assert calls == ["dsql", "close", ("vouch", True, True, cutover, listed), "report"]


def test_a_match_from_before_the_cut_over_does_not_cover(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cutback_cmd.verify_log, "entries", lambda _db, keys: {"app.orders": entry(),
                                                                              "dsql.customers": entry()})
    monkeypatch.setattr(cutback_cmd.verify_log, "changes_since", lambda _db, key, ts: 0)
    beyond = scan(30, False, 20, 20)
    vouch(_Db(), [beyond], cutover_at=MATCHED_AT + timedelta(seconds=1), now=NOW)
    assert beyond.coverage == Coverage(False, "the child table last matched DSQL before the cut over "
                                              "(baseline.cutover_at)")


def test_a_match_older_than_the_watermarks_kept_does_not_cover(monkeypatch: pytest.MonkeyPatch) -> None:
    """Watermark GC keeps at least 9 days (Kinesis retention of 24 hours + 7 days + 24 hours)."""
    monkeypatch.setattr(cutback_cmd.verify_log, "entries", lambda _db, keys: {"app.orders": entry(),
                                                                              "dsql.customers": entry()})
    monkeypatch.setattr(cutback_cmd.verify_log, "changes_since", lambda _db, key, ts: 0)
    recent, old = scan(30, False, 20, 20), scan(30, False, 20, 20)
    vouch(_Db(), [recent], cutover_at=None, now=MATCHED_AT + timedelta(days=9))
    vouch(_Db(), [old], cutover_at=None, now=MATCHED_AT + timedelta(days=9, seconds=1))
    assert recent.coverage is not None and recent.coverage.covers
    assert old.coverage is not None and not old.coverage.covers


class _CountingDb:
    class dialect:
        @staticmethod
        def meta(name: str) -> str:
            return f"_dfr_meta.{name}"

    def __init__(self) -> None:
        self.asked: list[tuple[str, object]] = []

    def fetchone(self, sql: str, params: object = ()) -> tuple[int]:
        self.asked.append((sql, params))
        return (7,)


def test_changes_since_counts_the_watermarks_newer_than_the_time() -> None:
    db = _CountingDb()
    assert verify_log.changes_since(db, "app.orders", MATCHED_NS) == 7  # type: ignore[arg-type]
    [(sql, params)] = db.asked
    assert sql == "SELECT count(*) FROM _dfr_meta.watermark WHERE table_key = %s AND ts_ns > %s"
    assert params == ("app.orders", MATCHED_NS)


def test_generator_next_values() -> None:
    sequence = Generator("app.orders", "id", "sequence", "app.orders_id_seq", 12, 1, 1012)
    assert sequence.needed and sequence.new_next == 1013 and sequence.label == "app.orders.id (app.orders_id_seq)"
    auto = Generator("app.orders", "id", "auto_increment", None, 12, 5, 1012)
    assert auto.new_next == 1012                     # AUTO_INCREMENT is the next value itself
    done = Generator("app.orders", "id", "sequence", "s", 12, 13, None)
    assert not done.needed and done.new_next is None and done.as_json()["change"] is False


def test_dry_run_summary() -> None:
    """The status document's dry_run block (S45): the old drill block's keys."""
    assert dry_run_summary(None, None, NOW) is None
    assert dry_run_summary(None, NOW - timedelta(days=45), NOW) == {"last_at": None, "days_ago": 45, "never": True}
    last = NOW - timedelta(days=2, hours=3)
    assert dry_run_summary(last, NOW - timedelta(days=90), NOW) == {"last_at": last.isoformat(), "days_ago": 2,
                                                                    "never": False}
    assert dry_run_summary(NOW + timedelta(seconds=1), None, NOW)["days_ago"] == 0     # database clock ahead


def test_no_drill_name_is_left_in_the_log_module() -> None:
    """S45: the public names are the dry run's; ``drill`` is only the old kind it still reads."""
    from dsql_fallback_replicator.meta import cutback_log

    assert cutback_log.DRY_RUN == "dry_run"
    assert not [name for name in dir(cutback_log) if "drill" in name.lower() and not name.startswith("_")]


class _NoDb:
    def rollback(self) -> None:
        pass


def _holds_check(monkeypatch: pytest.MonkeyPatch, holds: int, oldest: float | None,
                 policy: dict[str, Any]) -> Check:
    """The holds line of the quick checks, with the meta tables they read stubbed."""
    from dsql_fallback_replicator.cli import cutback_cmd

    monkeypatch.setattr(cutback_cmd, "_check_lag", lambda *args: (None, {}))
    monkeypatch.setattr(cutback_cmd, "_check_writes", lambda *args, **kw: (None, {}))
    monkeypatch.setattr(cutback_cmd.hold, "count", lambda db: (holds, oldest))
    monkeypatch.setattr(cutback_cmd.dlq, "pending_count", lambda db: 0)
    monkeypatch.setattr(cutback_cmd.ledger, "counts", lambda db: {})
    monkeypatch.setattr(cutback_cmd.dlq_purge, "read", lambda db: {})
    cfg = ReplicatorConfig.model_validate({
        "source": {"cluster_id": "abc", "cdc_stream_id": "str-1",
                   "kinesis_stream_arn": "arn:aws:kinesis:ap-northeast-2:111122223333:stream/dfr"},
        "target": {"engine": "aurora-postgresql", "host": "db.cluster-x.ap-northeast-2.rds.amazonaws.com",
                   "database": "app",
                   "credentials": {"secret_arn": "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:dfr"}},
        "policy": policy,
    })
    checks = Checklist()
    cutback_cmd._quick_checks(cfg, _NoDb(), None, checks)   # type: ignore[arg-type]
    return next(item for item in checks.items if item.label == "holds")


def test_the_holds_check_compares_the_oldest_hold_with_the_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    """A hold clears only when a later change frees the value; a duplicate DSQL allowed (no UNIQUE
    constraint there) does not by itself and is dead-lettered after policy.hold_timeout_seconds. The check
    shows the oldest hold's age next to the timeout and says what to do in each case."""
    check = _holds_check(monkeypatch, 3, 2400.0, {"hold_timeout_seconds": 1800})
    assert check.state == "fail"
    assert check.detail == "3 records wait on a UNIQUE conflict (oldest 40m; hold timeout 30m)"
    assert check.action == (
        "wait a few minutes; one older with no lag is usually a duplicate DSQL allowed: status names the constraint "
        "(fix the data in DSQL or review the target constraint); after the timeout it is a dead letter")
    assert [c.text for c in check.commands] == ["dfr status --verbose", "dfr admin dlq"]
    assert _holds_check(monkeypatch, 1, None, {}).detail == "1 record waits on a UNIQUE conflict (hold timeout 1h)"
    assert _holds_check(monkeypatch, 0, None, {}) == Check("ok", "holds", "none")


def test_cutback_arguments() -> None:
    args = parse_args(["c.yaml", "rollback"])
    assert (args.mode, args.force, args.verify, args.as_json, args.chunk_rows) == ("rollback", False, False, False,
                                                                                    10_000)
    args = parse_args(["c.yaml", "rollback", "--apply", "--force", "--reason", "DSQL outage", "--json"])
    assert (args.mode, args.force, args.reason, args.as_json) == ("apply", True, "DSQL outage", True)
    assert parse_args(["c.yaml", "rollback", "--dry-run", "--verify"]).mode == "dry-run"
    with pytest.raises(SystemExit):             # gone with no alias (S44)
        parse_args(["c.yaml", "rollback", "--drill"])
    with pytest.raises(SystemExit):
        parse_args(["c.yaml", "rollback", "--apply", "--drill"])


def test_meta_arguments() -> None:
    assert parse_args(["c.yaml", "admin", "state", "unfreeze"]).yes is False
    assert parse_args(["c.yaml", "admin", "state", "reset", "--yes"]).yes is True
    args = parse_args(["c.yaml", "admin", "state", "drop", "--yes", "--force"])
    assert args.yes and args.force
    with pytest.raises(SystemExit):
        parse_args(["c.yaml", "admin", "state", "unfreeze", "--force"])


def test_without_a_measured_lag_the_shard_check_is_named_as_status_prints_it(
        minimal: dict[str, Any], monkeypatch: pytest.MonkeyPatch) -> None:
    """rollback said "every shard 0 ms behind"; `status --verbose` prints "behind 0.0s", and
    "open" for a shard with no figure yet."""
    from dsql_fallback_replicator.supervisor import canary

    class Db:
        def rollback(self) -> None:
            pass

    off = ReplicatorConfig.model_validate({**minimal, "evidence": {"canary": False}})
    checks = Checklist()
    alive = SimpleNamespace(doc={"process": {"alive": True}, "lag": {"max_millis_behind": 0}})
    assert cutback_cmd._check_lag(off, Db(), alive, checks)[0] == "canary_off"  # type: ignore[arg-type]
    monkeypatch.setattr(canary, "read_live", lambda db: canary.Live(1.8, 3.0))
    failing = SimpleNamespace(doc={"process": {"alive": True},
                                   "lag": {"max_millis_behind": 0, "canary_writer_ok": False}})
    on = ReplicatorConfig.model_validate(minimal)
    assert cutback_cmd._check_lag(on, Db(), failing, checks)[0] == "writer_failed"  # type: ignore[arg-type]
    for check in checks.items:
        assert "every open shard is behind 0.0s" in (check.action or ""), check
        assert [c.text for c in check.commands] == ["dfr status --verbose"]
        assert "0 ms" not in (check.action or "")
    # The shards' figure in the check itself as status says it: "shards up to 0.0s behind" (the
    # 2026-12-20 retest; before, "shards up to 0 ms behind").
    assert checks.items[-1].detail.endswith("the lag is not measured, shards up to 0.0s behind")
    assert cutback_cmd.status_cmd.seconds_text(75.0) == "1m 15s" and cutback_cmd.status_cmd.seconds_text(None) == "-"


# --------------------------------------------------------------------------- writes still arriving


def _writes(minimal: dict[str, Any], doc: dict[str, Any], **evidence: Any) -> tuple[str | None, Check]:
    """The writes check on the replicator's status document as ``status_cmd.assemble`` leaves it."""
    cfg = ReplicatorConfig.model_validate({**minimal, "evidence": evidence})
    checks = Checklist()
    kind, found = cutback_cmd._check_writes(cfg, SimpleNamespace(doc=doc, now=NOW), checks)
    [check] = checks.items
    assert found["window_seconds"] == 2 * cfg.evidence.canary_interval_seconds
    return kind, check


def status_doc(quiet: float | None, *, rows: int = 1204, age: float = 12.0, alive: bool = True,
               present: bool = True) -> dict[str, Any]:
    """The replicator's last status, ``age`` seconds old; its newest application change ``quiet``
    seconds before it (None: none since the replicator started)."""
    updated = NOW - timedelta(seconds=age)
    last = None if quiet is None else (updated - timedelta(seconds=quiet)).isoformat()
    return {"updated_at": updated.isoformat() if present else None,
            "cache": {"present": present, "age_seconds": age if present else None},
            "process": {"alive": alive, "started_at": (NOW - timedelta(days=3)).isoformat()},
            "lag": {"last_applied_at": last}, "throughput": {"rows_1m": rows}}


def test_writes_that_still_arrive_fail_the_check(minimal: dict[str, Any]) -> None:
    """A healthy DSQL taking 1,204 rows a minute passed every check with a 1.2s lag, and every
    commit after the freeze was lost. Within 2 x canary_interval_seconds (20 s) of the replicator's
    last status an application change was applied: the application still writes."""
    kind, check = _writes(minimal, status_doc(4.0))
    assert kind == "flowing" and check.state == "fail"
    assert check.detail == ("the application still writes to DSQL: last application change applied at "
                            "11:59 UTC (16s ago), 4s before the replicator's last status; 1,204 rows applied in "
                            "the last minute")
    assert check.action == ("stop the application's writes to DSQL (getting started, Rolling back to Aurora) and "
                            "check again once it passes, or accept them with --force (changes committed in DSQL "
                            "after the freeze stay there)")
    # When it passes (D11): the replicator's status 11:59:48, the change 11:59:44, applied in the
    # minute of 11:59; the first status after 12:00:04 that counts no row of it is 12:01:48.
    assert check.hint == "passes from about 12:01 UTC if no write arrives"
    assert [c.text for c in check.commands] == ["dfr rollback"]
    assert _writes(minimal, status_doc(20.0))[0] == "flowing"          # the window's end is in it
    assert _writes(minimal, status_doc(-2.0))[0] == "flowing"          # DSQL's clock ahead of the host's
    kind, check = _writes(minimal, status_doc(21.0, rows=0))
    assert (kind, check.state) == (None, "ok")
    assert check.detail == ("no application change applied in the 20s before the replicator's last status, and no "
                            "row in the minute before it; the last at 11:59 UTC (33s ago)")
    # The window follows the canary interval.
    assert _writes(minimal, status_doc(50.0), canary_interval_seconds=30)[0] == "flowing"
    assert _writes(minimal, status_doc(61.0, rows=0), canary_interval_seconds=30)[0] is None


def test_an_application_that_writes_less_often_than_the_window_still_writes(minimal: dict[str, Any]) -> None:
    """One change every 30-60 s: the last one is often more than 20 s before the replicator's
    status, but it applied its rows in the minute before it. The check fails until that minute is
    empty."""
    kind, check = _writes(minimal, status_doc(25.0, rows=2))
    assert (kind, check.state) == ("flowing", "fail")
    assert check.detail.endswith("25s before the replicator's last status; 2 rows applied in the last minute")
    assert check.action == cutback_cmd.WRITES_ACTION
    assert _writes(minimal, status_doc(61.0, rows=1204), canary_interval_seconds=30)[0] == "flowing"
    assert _writes(minimal, status_doc(25.0, rows=0))[0] is None


def test_writes_applied_late_count_from_when_they_were_applied(minimal: dict[str, Any]) -> None:
    """last_applied_at is when the change was committed in DSQL; the replicator applied it the
    canary lag later. With a lag of 45 s accepted with --force, a change committed 50 s before the
    replicator's last status was applied 5 s before it: the application still writes."""
    doc = status_doc(50.0)
    doc["lag"]["canary_seconds"] = 45.0
    kind, check = _writes(minimal, doc)
    assert (kind, check.state) == ("flowing", "fail")
    assert check.detail.endswith("50s before the replicator's last status; 1,204 rows applied in the last minute")
    doc = status_doc(50.0, rows=0)
    doc["lag"]["canary_seconds"] = 29.0              # applied 21 s before: outside the window
    assert _writes(minimal, doc)[0] is None
    # The canary lag not measured (evidence.canary off, the canary writer failing): the shards'
    # lag behind the stream says how late the replicator applied it. A backlog draining under
    # --force does not make an old commit time look quiet.
    doc["lag"]["canary_seconds"] = None
    assert _writes(minimal, doc)[0] is None
    doc["lag"]["max_millis_behind"] = 45_000
    assert _writes(minimal, doc)[0] == "flowing"
    doc["lag"]["max_millis_behind"] = 29_000
    assert _writes(minimal, doc)[0] is None
    # Another shard further behind than the canary's: the larger lag counts.
    doc["lag"].update(canary_seconds=1.0, max_millis_behind=45_000)
    assert _writes(minimal, doc)[0] == "flowing"


def test_the_writes_check_without_a_measure(minimal: dict[str, Any]) -> None:
    """Replication down: the lag check fails for it, so this one only says so. Replication on but
    the replicator's status document missing or stale: nothing says the writes stopped, so it fails,
    and --force accepts it."""
    assert _writes(minimal, status_doc(4.0, alive=False)) == (
        "not_running", Check("info", "writes", "not measured: replication is not running"))
    for doc, detail in ((status_doc(300.0, age=200.0),
                         "not measured: the replicator has not written its status for 3m 20s"),
                        (status_doc(None, present=False), "not measured: the replicator has not written its status yet")):
        kind, check = _writes(minimal, doc)
        assert (kind, check.state, check.detail) == ("unknown", "fail", detail)
        assert "--force" in (check.action or "") and "check again" in (check.action or "")
        assert [c.text for c in check.commands] == ["dfr status", "dfr rollback"]
    kind, check = _writes(minimal, status_doc(None))
    assert (kind, check.state) == (None, "ok")
    assert check.detail == ("no application change applied since the replicator started at 2026-10-29 12:00 UTC "
                            "(3d ago)")


@pytest.mark.parametrize(("first", "now", "worse"), [
    (None, None, False), (None, "flowing", True), (None, "unknown", True), ("not_running", "flowing", True),
    ("unknown", "flowing", True), ("flowing", "flowing", False), ("unknown", "unknown", False),
    ("flowing", None, False), ("flowing", "unknown", False), (None, "not_running", False),
])
def test_writes_accepted_with_force_are_compared_by_what_was_seen(first: str | None, now: str | None,
                                                                  worse: bool) -> None:
    """--force accepts what the first look found: writes it saw still arriving stay accepted, but
    writes that arrive where it saw none, or could not see any, refuse right before the freeze."""
    before = cutback_cmd._Quick(None, 0, 0, 0, writes=first)
    assert (cutback_cmd._Quick(None, 0, 0, 0, writes=now).worse_than(before) == {"writes"}) is worse


def _looked(writes: str | None, last_change_at: datetime | None) -> cutback_cmd._Quick:
    application = {"last_change_at": None if last_change_at is None else last_change_at.isoformat()}
    return cutback_cmd._Quick(None, 0, 0, 0, writes=writes, application=application)


def test_a_change_applied_between_two_quiet_looks_is_worse() -> None:
    """Both looks pass on their own (each saw its last change more than the window back), but
    the replicator applied a change between them: the application still writes, and the freeze
    refuses."""
    first = _looked(None, NOW - timedelta(minutes=5))
    assert _looked(None, NOW - timedelta(minutes=4)).worse_than(first) == {"writes"}
    assert _looked(None, NOW - timedelta(minutes=5)).worse_than(first) == set()      # the same document
    assert _looked(None, NOW - timedelta(minutes=4)).worse_than(_looked(None, None)) == {"writes"}  # none at first
    assert _looked(None, None).worse_than(_looked(None, None)) == set()
    # Writes the first look saw arriving, accepted with --force, stay accepted.
    assert _looked(None, NOW).worse_than(_looked("flowing", NOW - timedelta(minutes=5))) == set()
    check = cutback_cmd._wrote_since(_looked(None, NOW - timedelta(minutes=4)), first)
    assert (check.state, check.label, check.action) == ("fail", "writes", cutback_cmd.WRITES_ACTION)
    assert check.detail.startswith("the application wrote to DSQL again: a change committed at 2026-11-01 11:56 "
                                   "UTC (")
    assert "; the first look's last was committed at 2026-11-01 11:55 UTC (" in check.detail
    assert cutback_cmd._wrote_since(_looked(None, NOW), _looked(None, None)).detail.endswith(
        "was applied; the first look saw none")


# --------------------------------------------------------------------------- the dry run (D41, S44)


def test_a_dry_run_takes_writes_still_arriving_as_a_look(minimal: dict[str, Any]) -> None:
    """A dry run rehearses while the application writes: what --apply and the terminal refuse is a
    look there."""
    cfg = ReplicatorConfig.model_validate(minimal)
    for dry_run, state in ((False, "fail"), (True, "warn")):
        checks = Checklist()
        kind, _ = cutback_cmd._check_writes(cfg, SimpleNamespace(doc=status_doc(4.0), now=NOW), checks,
                                            dry_run=dry_run)
        [check] = checks.items
        assert (kind, check.state) == ("flowing", state)
    assert check.detail == ("the application changed DSQL 16s ago: a rollback now would leave those changes in DSQL "
                            "(--apply refuses while they arrive)")
    checks = Checklist()
    cutback_cmd._check_writes(cfg, SimpleNamespace(doc=status_doc(None, present=False), now=NOW), checks,
                              dry_run=True)
    assert [c.state for c in checks.items] == ["warn"]


def test_the_modes_have_no_drill() -> None:
    from typing import get_args

    assert set(get_args(cutback_cmd.Mode)) == {"rollback", "dry-run", "apply"}
    assert cutback_cmd.CutbackOptions().mode == "rollback"
