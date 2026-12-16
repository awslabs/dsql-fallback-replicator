# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""status sees reloads (D44, §3.17; H20, H21, H25, A3): run starting, a snapshot baseline not
loaded yet, a resync that runs or was interrupted, an unfreeze after a rollback, and READY that
says ``safe to roll back`` only when every replicated table is verified since its last reload.
Also run's side: the status document carries the same blocks, and the status job answers a
mapping refresh request (D42)."""

from __future__ import annotations

import copy
import io
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, Optional

import pytest

from dsql_fallback_replicator.cli.status_cmd import assemble, render, to_json
from dsql_fallback_replicator.config.model import ReplicatorConfig
from dsql_fallback_replicator.exit_codes import StatusExitCode
from dsql_fallback_replicator.logs import configure_logging
from dsql_fallback_replicator.meta.trust import VERIFY_CURRENT
from dsql_fallback_replicator.supervisor import jobs as jobs_mod
from dsql_fallback_replicator.supervisor.health import Verdict, commands_for

from .runnable_checks import rendered_problems
from .test_status import CACHE, CFG, LABEL, NOW, NOTIFIED, inputs

SNAPSHOT = ReplicatorConfig.model_validate({**CFG.model_dump(mode="json", exclude_none=True),
                                            "baseline": {"mode": "snapshot"}})
TABLES = [f"app.t{n:02}" for n in range(19)]
STARTED = NOW - timedelta(minutes=20)


def trust(*, unverified: int = 0, not_loaded: int = 0, state: str = "not_verified_since_reload",
          tables: int = 19) -> dict[str, Any]:
    names = [f"app.t{n:02}" for n in range(min(unverified, 20))]
    by_state = {"verified": tables - unverified} if tables > unverified else {}
    if unverified:
        by_state[state] = unverified
    return {"tables": tables, "unverified": unverified, "unverified_tables": names, "by_state": by_state,
            "not_loaded": not_loaded}


def resync(*, running: bool = False, done: int = 0, unfinished: Optional[list[dict[str, Any]]] = None,
           finished: bool = False) -> dict[str, Any]:
    return {"running": running, "run_id": "r-1", "by": "ssm-user", "started_at": STARTED.isoformat(),
            "tables": TABLES, "done": TABLES[:done],
            "current": {"table": "app.orders", "phase": "upsert", "rows": 1_204_331, "estimate": 4_000_000}
            if running else None,
            "unfinished": unfinished or [],
            "finished_at": (NOW - timedelta(minutes=1)).isoformat() if finished else None,
            "result": "done" if finished else None, "rows": 8_541_884 if finished else 1_204_331}


INTERRUPTED = [{"table": "app.orders", "phase": "upsert", "since": (NOW - timedelta(days=1)).isoformat(),
                "rows": 1_204_331}]


def report(*, cfg: ReplicatorConfig = NOTIFIED, reloads: Optional[dict[str, Any]] = None, cache: Any = CACHE,
           **kwargs: Any) -> Any:
    return assemble(cfg, replace(inputs(cache=cache, **kwargs), reloads=reloads), config_label=LABEL, now=NOW)


def test_right_after_the_start_it_is_starting_never_ready() -> None:
    """H20: an empty clone read READY "safe to roll back" seconds after dfr start."""
    from dataclasses import replace as dc_replace

    from dsql_fallback_replicator.meta.lease import LeaseState

    fresh = LeaseState("i-0abc:4123:1", "i-0abc", NOW - timedelta(seconds=20), NOW - timedelta(seconds=2), 2.0, 60,
                       100, None, None, None)
    result = assemble(NOTIFIED, dc_replace(inputs(cache=None), lease=fresh), config_label=LABEL, now=NOW)
    assert result.assessment.codes == ("starting",) and result.exit_code == StatusExitCode.DEGRADED
    text = render(result)
    # S18 (the 2026-12-07 output review): a watch follows it, where "look again" left it to the operator.
    assert text.splitlines() == ["DEGRADED  run started 20s ago and has not judged replication yet", "",
                                 # The wait ends by itself at READY (batch B's review, B-C4).
                                 "next: it judges replication within a minute; wait until it is READY:",
                                 "    dfr status --wait", "", "More: dfr status --verbose"]
    assert rendered_problems(text) == []
    # A watch waits for READY too: its sentence alone, not another command that waits (the review's F3).
    framed = render(result, watch=True)
    assert framed.splitlines() == ["DEGRADED  run started 20s ago and has not judged replication yet", "",
                                   "it judges replication within a minute", "More: dfr status --verbose"]
    assert "next:" not in render(result, watch=True, verbose=True) and rendered_problems(framed) == []
    # Later the same is status_stale: run should have written its status by then.
    late = dc_replace(fresh, acquired_at=NOW - timedelta(minutes=5))
    result = assemble(NOTIFIED, dc_replace(inputs(cache=None), lease=late), config_label=LABEL, now=NOW)
    assert result.assessment.codes == ("status_stale",)


def test_a_snapshot_baseline_not_loaded_is_broken() -> None:
    result = report(cfg=SNAPSHOT, reloads={"trust": trust(unverified=19, not_loaded=19, state="never"),
                                            "resync": None, "return_to_dsql": None})
    assert result.assessment.codes[0] == "baseline_not_loaded" and result.exit_code == StatusExitCode.BROKEN
    lines = render(result).splitlines()
    assert lines[:4] == [
        "BROKEN  the target is not a copy of DSQL yet: not safe to roll back",
        "  ✗ baseline  baseline.mode is snapshot and 19 of 19 tables are not",
        "              loaded yet [baseline_not_loaded]",
        "              → load them (run keeps running):"]
    assert lines[4] == "    dfr admin resync --all"                # it asks in a terminal (S4)
    # One table loaded, and one created in DSQL after the load: verification judges them, not this.
    partly = report(cfg=SNAPSHOT, reloads={"trust": trust(unverified=18, not_loaded=18, state="never"),
                                           "resync": None, "return_to_dsql": None})
    assert "baseline_not_loaded" not in partly.assessment.codes
    # Not in declared mode (a clone), and not while a resync loads them.
    assert "baseline_not_loaded" not in report(reloads={"trust": trust(unverified=19, not_loaded=19),
                                                        "resync": None}).assessment.codes
    running = report(cfg=SNAPSHOT, reloads={"trust": trust(unverified=19, not_loaded=19),
                                            "resync": resync(running=True, done=3)})
    assert running.assessment.codes[0] == "resync_running" and "baseline_not_loaded" not in running.assessment.codes


def test_a_resync_s_row_estimate_of_one_is_singular() -> None:
    """"of about 1 rows" (V6d of the 2026-12-08 changes): the noun agrees with the estimate."""
    running = resync(running=True, done=3)
    running["current"].update(rows=0, estimate=1)
    lines = " ".join(render(report(reloads={"trust": trust(unverified=16), "resync": running})).split())
    assert "app.orders 0 of about 1 row · started" in lines, lines


def test_a_running_resync_is_degraded_and_says_where_it_is() -> None:
    """H21: the resync's progress was only in its own output; a rollback now freezes a half-reloaded
    table, so READY is not said either (A3)."""
    result = report(reloads={"trust": trust(unverified=16), "resync": resync(running=True, done=3)})
    assert result.assessment.codes[0] == "resync_running" and result.assessment.verdict is Verdict.DEGRADED
    lines = render(result).splitlines()
    assert lines[:6] == [
        "DEGRADED  a resync is reloading tables: not safe to roll back until it ends",
        "  ! resync  3 of 19 tables done · app.orders 1,204,331 of about 4,000,000",
        "            rows · started 14:12 UTC by ssm-user [resync_running]",
        "            → wait until it ends and status says READY:",
        "    dfr status --wait --timeout 24h",
        ""]
    verbose = render(result, verbose=True).splitlines()
    at = verbose.index("  Resync              3 of 19 tables done · app.orders 1,204,331 of about")
    assert verbose[at + 1:at + 3] == ["                      4,000,000 rows · started 14:12 UTC (20m ago)",
                                      "                      by ssm-user"]
    assert to_json(result)["resync"]["current"]["table"] == "app.orders"


def test_a_running_resync_says_how_long_it_has_left() -> None:
    """other6 (batch D's D22): run's ``eta_seconds`` (the rows left at the rate of the rows copied
    so far) is shown rounded up to 5 minutes; without it the row is as before."""
    running = resync(running=True, done=3)
    running["eta_seconds"] = 3_720
    lines = " ".join(render(report(reloads={"trust": trust(unverified=16), "resync": running})).split())
    assert "of about 4,000,000 rows · about 1h 5m left · started 14:12 UTC by ssm-user" in lines, lines
    del running["eta_seconds"]
    assert " left " not in " ".join(render(report(reloads={"trust": trust(unverified=16),
                                                           "resync": running})).split())


def test_an_interrupted_resync_is_broken_with_the_command_that_resumes_it() -> None:
    result = report(reloads={"trust": trust(unverified=1, state="reload_unfinished"),
                             "resync": resync(unfinished=INTERRUPTED)})
    assert result.assessment.codes == ("resync_unfinished",) and result.exit_code == StatusExitCode.BROKEN
    text = render(result)
    assert text.splitlines() == [
        "BROKEN  an interrupted resync left 1 table half-reloaded",
        "  ✗ resync  app.orders: upsert phase since 2026-10-31 14:32 UTC, 1,204,331",
        "            rows copied [resync_unfinished]",
        "            → run it again (it resumes when that is still correct):",
        "    dfr admin resync --tables app.orders",
        "",
        "More: dfr status --verbose"]
    assert rendered_problems(text, strict_width=True, tolerate=()) == []
    two = report(reloads={"resync": resync(unfinished=[*INTERRUPTED, {**INTERRUPTED[0], "table": "app.users"}])})
    assert "; 1 more table" in two.assessment.reasons[0].message
    assert [c.text for c in commands_for("resync_unfinished", two.doc)] == [
        "dfr admin resync --tables app.orders,app.users"]


def test_an_unfreeze_after_a_rollback_needs_a_full_resync() -> None:
    back = {"unfrozen_at": (NOW - timedelta(hours=1)).isoformat(), "by": "ssm-user", "reason": "back to DSQL"}
    result = report(reloads={"trust": trust(), "resync": resync(finished=True), "return_to_dsql": back})
    assert result.assessment.codes == ("resync_required",) and result.exit_code == StatusExitCode.BROKEN
    assert render(result).splitlines()[:5] == [
        "BROKEN  the target needs a full resync from DSQL: not safe to roll back",
        "  ✗ resync  the target was unfrozen after a rollback at 13:32 UTC: it is not",
        "            a copy of DSQL until a full resync [resync_required]",
        "            → rebuild the target from DSQL",
        "              (runbook, Returning to DSQL after a rollback):"]
    # Only while run runs (the recipe starts it), and not while the resync that settles it runs.
    assert "resync_required" not in report(alive=False, reloads={"return_to_dsql": back}).assessment.codes
    running = report(reloads={"resync": resync(running=True), "return_to_dsql": back})
    assert running.assessment.codes == ("resync_running",)


def test_ready_says_safe_to_roll_back_only_when_every_table_is_verified_since_its_reload() -> None:
    since_reload = report(reloads={"trust": trust(unverified=19), "resync": resync(finished=True)})
    assert since_reload.assessment.verdict is Verdict.READY
    # S6 (the 2026-12-07 output review): the verdict and exit code stay READY (H20, D39); the
    # headline says what that means for a rollback, wraps under its text, and next: follows the
    # verification that lifts it.
    assert render(since_reload).splitlines() == [
        "READY  replication is current; 19 of 19 tables not verified since their",
        "       reload: a rollback refuses them until they match",
        "",
        "next: continuous verification compares them now; to follow it:",
        "    dfr status --watch",
        "",
        "More: dfr status --verbose"]
    mixed = copy.deepcopy(trust(unverified=3, state="never"))
    assert render(report(reloads={"trust": mixed, "resync": resync(finished=True)})).splitlines()[:2] == [
        "READY  replication is current; 3 of 19 tables not verified yet:",
        "       a rollback refuses them until they match"]
    # One table is "it" (the review of 2026-12-08: "1 of 1 tables ... refuses them").
    one = copy.deepcopy(trust(unverified=1))
    assert render(report(reloads={"trust": one, "resync": resync(finished=True)})).splitlines()[:4] == [
        "READY  replication is current; 1 of 19 tables not verified since its reload:",
        "       a rollback refuses it until it matches", "",
        "next: continuous verification compares it now; to follow it:"]
    verified = report(reloads={"trust": trust(), "resync": resync(finished=True)})
    assert render(verified).splitlines() == ["READY  replication is current (lag 1.8s): safe to roll back",
                                             "More: dfr status --verbose"]
    # Without an SNS topic, the third line is the notices note (D48).
    assert len(render(report(cfg=CFG, reloads={"trust": trust()})).splitlines()) == 3


def test_verbose_names_the_unverified_tables_and_what_is_being_verified() -> None:
    """H25: status --verbose named no unverified table and showed no running verification."""
    cache = copy.deepcopy(CACHE)
    cache["verify"] = {"enabled": True, VERIFY_CURRENT: {"table": "app.orders", "rows": 1_200_000,
                                                         "estimate": 4_000_000}}
    result = report(cache=cache, reloads={"trust": trust(unverified=19), "resync": resync(finished=True)})
    text = render(result, verbose=True)
    flat = " ".join(text.split())
    assert "Last verified 0 of 19 tables verified · verifying app.orders (1,200,000 of about 4,000,000 rows) · " \
           "not verified since their reload: app.t00, app.t01" in flat
    assert "app.t18" in flat and all(len(line) <= 76 for line in text.splitlines())
    assert "Resync done 14:31 UTC (1m ago) by ssm-user: 19 tables, 8,541,884 rows (19m)" in flat
    # Until the verifier fills in its progress (3a), the name alone, as today's state has it.
    cache["verify"] = {"enabled": True, "current_table": "app.orders"}
    assert "verifying app.orders ·" in " ".join(render(report(cache=cache, reloads={"trust": trust(unverified=2)}),
                                                       verbose=True).split())
    many = trust(unverified=25, tables=30)
    assert "… and 5 more" in " ".join(render(report(reloads={"trust": many, "resync": resync(finished=True)}),
                                             verbose=True).split())


def test_the_tables_a_dead_letter_purge_left_unverified_are_named_so() -> None:
    """The verify block's ``purge`` (batch B's D17), present only while a purge stands: when it
    names every unverified table listed, the row says "since the dead-letter purge"; in a mix with
    tables not verified since the checkpoint reset the purged ones are listed apart (batch B's
    review, B-C9); listed ones all purged with more not listed, "not verified"; without it, as
    before."""
    purge = {"at": (NOW - timedelta(minutes=30)).isoformat(), "by": "alice", "tables": ["app.t00", "app.t01"]}
    cases = (({**trust(unverified=2, state="not_verified_since_reset"), "purge": purge},
              "not verified since the dead-letter purge: app.t00, app.t01"),
             ({**trust(unverified=3, state="not_verified_since_reset"), "purge": purge},
              "not verified since the checkpoint reset: app.t02 · not verified since the dead-letter purge: "
              "app.t00, app.t01"),
             (trust(unverified=2, state="not_verified_since_reset"),
              "not verified since the checkpoint reset: app.t00, app.t01"))
    for block, said in cases:
        text = render(report(reloads={"trust": block, "resync": resync(finished=True)}), verbose=True)
        flat = " ".join(text.split())
        assert said in flat and flat.count("Last verified") == 1, flat
        assert all(len(line) <= 76 for line in text.splitlines())
    # The JSON carries the block as it is: present only while a purge stands.
    with_purge = to_json(report(reloads={"trust": {**trust(unverified=2), "purge": purge}}))
    assert with_purge["verify"]["purge"] == purge
    assert "purge" not in to_json(report(reloads={"trust": trust()}))["verify"]


def test_status_reads_its_own_reload_blocks_over_run_s() -> None:
    """Fresher than run's document, and there while run is down."""
    cache = copy.deepcopy(CACHE)
    cache["verify"] = {"tables": 19, "unverified": 0, "mismatching": 0}
    cache["resync"] = resync(running=True)
    result = report(cache=cache, reloads={"trust": trust(unverified=19), "resync": resync(finished=True),
                                          "return_to_dsql": None})
    assert result.doc["verify"]["unverified"] == 19 and result.doc["resync"]["running"] is False
    kept = report(cache=cache, reloads=None)                # not read: run's document says what it knew
    assert kept.doc["resync"]["running"] is True and kept.doc["verify"]["unverified"] == 0


# --------------------------------------------------------------------------- run's side


def jobs_with(reload_doc: dict[str, Any], *, cfg: ReplicatorConfig = SNAPSHOT) -> Any:
    from dsql_fallback_replicator.apply.worker import RetentionHolder
    from dsql_fallback_replicator.source.retention import ShardProgress
    from dsql_fallback_replicator.supervisor.health import StreamHealth
    from dsql_fallback_replicator.supervisor.metrics import MetricsPublisher, NotificationQueue, RunStats

    from .test_supervisor import PG, Clock, RecordingSink

    log, sink = configure_logging("INFO", io.StringIO()), RecordingSink()
    run = SimpleNamespace(
        cfg=cfg, log=log, stats=RunStats(Clock()), mappings=PG, retention=RetentionHolder(timedelta(hours=168)),
        floor=datetime.now(timezone.utc) - timedelta(days=1), canary=None, started_at=NOW, owner_id="i-0abc:1:1",
        health=StreamHealth(), first_run_at=None, job_summary=lambda: {}, verifier=None, notify=lambda s, m: None,
        worker_count=2, publisher=MetricsPublisher(sink, "dfr", {"CdcStream": "str-1"}, log),
        notifications=NotificationQueue(None, log))
    jobs = jobs_mod.RunJobs(run)  # type: ignore[arg-type]
    counts = {"hold": 0, "hold_oldest_seconds": None, "dlq_pending": 0, "incomplete_tx": 0, "open_tx": 0,
              "chunked_waiting": 0, "progress": {"a": ShardProgress("a")}, "last_dry_run_at": None,
              "verify": {"mismatching": 0, "tables": 19, "unverified": 0,
                         "process": {"alive": False, "restarts": 3, "last_exit_code": 1}},
              "reloads": reload_doc}
    jobs._read = lambda fn: copy.deepcopy(counts)  # type: ignore[method-assign]
    return jobs, sink


def test_run_s_document_carries_the_reload_blocks_and_its_configuration() -> None:
    jobs, sink = jobs_with({"trust": trust(unverified=19, not_loaded=19, state="never"),
                            "resync": resync(), "return_to_dsql": None})
    doc = jobs.status_document()
    assert doc["verify"]["unverified"] == 19 and doc["verify"]["not_loaded"] == 19      # trust's, merged last
    assert doc["resync"]["run_id"] == "r-1" and doc["return_to_dsql"] is None
    assert doc["baseline"] == {"mode": "snapshot"}
    assert set(doc["config"]) == {"digests", "loaded_at", "files"} and "source" in doc["config"]["digests"]
    codes = [r["code"] for r in doc["verdict"]["reasons"]]
    assert "baseline_not_loaded" in codes and "verify_down" in codes
    assert sink.value("VerifyProcessUp") == 0.0


def test_a_failed_read_of_the_reload_records_leaves_the_document_written() -> None:
    jobs, _ = jobs_with({"error": "relation snapshot_progress is gone"})
    doc = jobs.status_document()
    assert doc["resync"] is None and doc["verify"]["unverified"] == 0


def test_the_status_job_answers_a_refresh_request_once(monkeypatch: pytest.MonkeyPatch) -> None:
    """D42: admin mapping refresh and a resync write a request; run's status job refreshes the
    catalogs (which publishes the fingerprints) and acknowledges it."""
    requested = NOW - timedelta(seconds=30)
    pending: list[Optional[datetime]] = [requested]
    refreshed: list[tuple[str, bool]] = []
    acknowledged: list[datetime] = []
    monkeypatch.setattr(jobs_mod.run_mapping, "pending_request", lambda db: pending[0])

    def acknowledge(db: Any, at: datetime) -> None:
        acknowledged.append(at)
        pending[0] = None

    monkeypatch.setattr(jobs_mod.run_mapping, "acknowledge", acknowledge)
    monkeypatch.setattr(jobs_mod.gc, "put_status", lambda db, key, text: None)
    run = SimpleNamespace(cfg=CFG, log=configure_logging("INFO", io.StringIO()),
                          refresh_catalog=lambda tables, reason, force: refreshed.append((reason, force)))

    class Jobs(jobs_mod.RunJobs):
        def status_document(self) -> dict[str, Any]:
            return {"version": 1}

        def _read(self, fn: Any) -> Any:
            return fn(None)

        def _write(self, fn: Any) -> Any:
            return fn(None)

    jobs = Jobs(run)  # type: ignore[arg-type]
    jobs.job_status()
    jobs.job_status()
    assert refreshed == [("asked by admin mapping refresh", True)] and acknowledged == [requested]
