# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``status`` against real databases (task 9.1; requirements 14-6, 21-1~10)."""

from __future__ import annotations

import io
import json
import random
import time
from pathlib import Path
from typing import Any

import pytest
import yaml

from dsql_fallback_replicator.cli.status_cmd import run_status
from dsql_fallback_replicator.config.layers import load_layers
from dsql_fallback_replicator.exit_codes import ExitCode, StatusExitCode
from dsql_fallback_replicator.meta import cutback_log, markers, resync_run, snapshot_progress
from dsql_fallback_replicator.runnable import HOST_CONFIG
from dsql_fallback_replicator.source.fake_kinesis import FakeKinesis

from .conftest import KINESIS_CREATED, DbTarget, FakeDsql, make_services, open_db
from .test_run_replication import Stream, drop, prepare, target_state
from .test_supervisor_run import FAST, canary_payload, installed_long_ago, run_with, status_doc

pytestmark = pytest.mark.integration


def status(target: DbTarget, cfg: Any, *, as_json: bool = False, verbose: bool = False,
           **kwargs: Any) -> tuple[int, str]:
    out = io.StringIO()
    code = run_status(cfg, make_services(target), config_label=HOST_CONFIG, out=out, as_json=as_json, verbose=verbose,
                      **kwargs)
    return code, out.getvalue()


def test_status_without_run_is_broken_and_says_why_first(target: DbTarget) -> None:
    schema, cfg = prepare(target)
    try:
        started = time.monotonic()
        code, text = status(target, cfg)
        assert time.monotonic() - started < 2          # 21-10
        assert code == StatusExitCode.BROKEN
        lines = text.splitlines()
        # The 2026-12-18 redesign: line 1 says it, then the one next: (no dim More: line); the
        # reason's own words are --verbose's.
        assert lines == ["BROKEN  replication is not running", "", "next: [host] start replication:",
                         "    dfr start"], text
        code, raw = status(target, cfg, as_json=True)
        document = json.loads(raw)
        assert document["schema_version"] == 1 and document["verdict"] == "BROKEN" and document["exit_code"] == 2
        assert document["reasons"][0]["code"] == "process_down"
    finally:
        drop(target, schema)


def test_status_follows_a_running_replicator(target: DbTarget) -> None:
    schema, cfg = prepare(target)
    try:
        installed_long_ago(target)
        kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
        dsql = FakeDsql(on_write=lambda seq, moment: kinesis.put(canary_payload(seq, moment)))
        stream = Stream(schema, seed=71)
        kinesis.put_many(stream.payloads(20), rng=random.Random(9))
        services = make_services(target, kinesis=kinesis, dsql=dsql, job_intervals=FAST)
        seen: dict[str, Any] = {}

        def done() -> bool:
            doc = status_doc(target)
            if (doc is None or doc["lag"].get("canary_seconds") is None
                    or target_state(target, schema) != stream.present()):
                return False
            seen["result"] = status(target, cfg)
            seen["verbose"] = status(target, cfg, verbose=True)
            return True

        code, error, logs = run_with(cfg, services, done)
        assert error is None and code == ExitCode.OK, logs[-2000:]
        live_code, text = seen["result"]
        assert live_code == StatusExitCode.READY, text
        assert text.splitlines()[0].startswith("READY  replication is current"), text
        # Line 1 alone, or line 1 and the one next: (a wait for the verification); no More: line.
        lines = text.splitlines()
        assert "More:" not in text and (len(lines) == 1 or (len(lines) == 4 and lines[1] == ""
                                                            and lines[2].startswith("next: [host] "))), text
        verbose = seen["verbose"][1]
        # The shards under their heading, one line each (G07); the service's pid in its row.
        assert "  Kinesis shards (1 of 1 active):" in verbose.splitlines()
        assert "\n  Service             pid " in verbose
        assert all(len(line) <= 76 for line in verbose.splitlines())
        assert "\n    shardId-000000000000  behind " in verbose
        # run stopped: the same store now says so.
        code, text = status(target, cfg)
        assert code == StatusExitCode.BROKEN and "replication is not running" in text
    finally:
        drop(target, schema)


def test_frozen_holds_and_dead_letters(target: DbTarget) -> None:
    schema, cfg = prepare(target)
    try:
        db = open_db(target)
        try:
            d = db.dialect
            db.execute(f"INSERT INTO {d.meta('dlq')} (table_key, raw_json, error_class, attempts, received_at) "
                       f"VALUES (%s, '{{}}', 'permanent', 1, {d.now})", (f"{schema}.orders",))
            # Ten minutes old: a hold younger than two minutes is a value on its way, not a reason.
            ago = "INTERVAL 10 MINUTE" if d.is_mysql else "interval '10 minutes'"
            db.execute(f"INSERT INTO {d.meta('hold')} (table_key, pk, ts_ns, raw_json, constraint_name, held_since, "
                       f"next_attempt_at) VALUES (%s, '7', 1, '{{}}', 'users_email_key', {d.now} - {ago}, {d.now})",
                       (f"{schema}.users",))
            db.commit()
        finally:
            db.close()
        code, text = status(target, cfg, verbose=True)
        assert code == StatusExitCode.BROKEN                  # not running, plus the two items below
        assert "1 record waits on a UNIQUE conflict" in text and "1 dead-letter record is pending" in text
        assert f"    {schema}.users pk=7 on users_email_key since" in text
        assert f"    {schema}.orders" in text and "Pending dead letters by table" in text
        db = open_db(target)
        try:
            d = db.dialect
            # The freeze is the first step of an apply that has not finished yet (D37).
            entry = cutback_log.start(db, cutback_log.APPLY, {})
            db.execute(f"UPDATE {d.meta('lease')} SET frozen_at = {d.now}, frozen_by = 'test', "
                       "frozen_reason = 'cutback --apply' WHERE id = 1")
            db.commit()
        finally:
            db.close()
        code, text = status(target, cfg)
        assert code == StatusExitCode.FROZEN and "FROZEN  rollback not finished; frozen at " in text
        assert "rollback --apply has not finished" in text
        db = open_db(target)
        try:
            cutback_log.finish(db, entry, {})
        finally:
            db.close()
        code, text = status(target, cfg)
        assert code == StatusExitCode.FROZEN and "FROZEN  rollback completed at " in text
        # Only the freeze is a reason: the hold and the dead letter are what it left, run being down is not news.
        assert "left at the freeze: 1 hold, 1 dead letter" in " ".join(text.split()) and "dfr start" not in text
        assert "has not finished" not in text
    finally:
        drop(target, schema)


def test_status_before_init_is_unavailable(target: DbTarget) -> None:
    # _dfr_meta missing after the clone is "not yet", not an error (STYLE rule 1, CRIT-03): exit 3,
    # dfr start next; the schema's own words only with --verbose and in the JSON document.
    code, text = status(target, target.config())
    assert code == StatusExitCode.UNAVAILABLE, text
    assert text.startswith("UNAVAILABLE  not yet: replication has not started\n"), text
    assert "\nnext: " in text and "_dfr_meta does not exist" not in text, text
    code, raw = status(target, target.config(), as_json=True)
    assert code == StatusExitCode.UNAVAILABLE and "_dfr_meta does not exist on the target" in raw, raw


def test_watch_refreshes_until_interrupted(target: DbTarget) -> None:
    schema, cfg = prepare(target)
    try:
        sleeps: list[float] = []

        def sleep(seconds: float) -> None:
            sleeps.append(seconds)
            if len(sleeps) == 2:
                raise KeyboardInterrupt

        code, text = status(target, cfg, watch=5.0, sleep=sleep, clear_screen=True)
        assert code == StatusExitCode.BROKEN and sleeps == [5.0, 5.0]
        # Each frame is drawn over the last (V2-14): the cursor home, no full-screen clear.
        assert text.count("\x1b[H\x1b[K") == 2 and "\x1b[2J" not in text
        assert text.count("replication is not running") == 2
        code, raw = status(target, cfg, as_json=True, watch=1.0, iterations=2)
        assert [json.loads(line)["verdict"] for line in raw.splitlines()] == ["BROKEN", "BROKEN"]
    finally:
        drop(target, schema)


def _hold_the_lease(target: DbTarget) -> None:
    """A run that holds the lease, as status sees it: an owner and a fresh heartbeat."""
    db = open_db(target)
    try:
        d = db.dialect
        db.execute(f"UPDATE {d.meta('lease')} SET owner_id = 'i-0test:1:1', instance_id = 'i-0test', "
                   f"acquired_at = {d.now}, heartbeat_at = {d.now}, heartbeat_seq = heartbeat_seq + 1, "
                   "ttl_seconds = 600 WHERE id = 1")
        db.commit()
    finally:
        db.close()


def _codes(raw: str) -> list[str]:
    return [reason["code"] for reason in json.loads(raw)["reasons"]]


def test_an_unfreeze_after_a_rollback_needs_a_full_resync(target: DbTarget) -> None:
    """resync_required: the target was unfrozen (the unfreeze row of cutback_log) and run runs on
    it; the full resync's rebaselined row settles it."""
    schema, cfg = prepare(target)
    try:
        _hold_the_lease(target)
        db = open_db(target)
        try:
            cutback_log.record(db, cutback_log.UNFREEZE, {"by": "ssm-user", "reason": "back to DSQL"})
        finally:
            db.close()
        code, raw = status(target, cfg, as_json=True)
        assert code == StatusExitCode.BROKEN and "resync_required" in _codes(raw)
        document = json.loads(raw)
        assert document["return_to_dsql"]["by"] == "ssm-user"
        assert [c["text"] for r in document["reasons"] if r["code"] == "resync_required"
                for c in r["commands"]] == ["dfr admin resync --all"]           # it asks (S4)
        code, text = status(target, cfg)
        assert text.splitlines()[0] == "BROKEN  the target needs a full resync from DSQL"     # why: its ✗ row
        db = open_db(target)
        try:
            markers.record_rebaselined(db, by="ssm-user", tables=2)
        finally:
            db.close()
        code, raw = status(target, cfg, as_json=True)
        assert "resync_required" not in _codes(raw) and json.loads(raw)["return_to_dsql"] is None
    finally:
        drop(target, schema)


def test_a_running_resync_and_an_interrupted_one_as_status_reads_them(target: DbTarget) -> None:
    """The resync's record and its progress rows, read by status itself (fresher than run's
    document, and there while run is down)."""
    schema, cfg = prepare(target)
    try:
        tables = [f"{schema}.orders", f"{schema}.users"]
        db = open_db(target)
        try:
            resync_run.begin(db, run_id="r-1", by="ssm-user", tables=tables, estimates={tables[0]: 4000}, unit=None)
            snapshot_progress.start(db, tables[0], run_id="r-1", by="ssm-user", fingerprint="f" * 16)
            db.commit()
        finally:
            db.close()
        code, raw = status(target, cfg, as_json=True)
        document = json.loads(raw)
        assert document["resync"]["running"] is True and document["resync"]["current"]["table"] == tables[0]
        db = open_db(target)
        try:
            resync_run.end(db, "r-1", result="stopped: interrupted")
        finally:
            db.close()
        code, raw = status(target, cfg, as_json=True)
        assert code == StatusExitCode.BROKEN and "resync_unfinished" in _codes(raw)
        assert [c["text"] for r in json.loads(raw)["reasons"] if r["code"] == "resync_unfinished"
                for c in r["commands"]] == [f"dfr admin resync --tables {tables[0]}"]
        # One next: (the 2026-12-18 redesign), the first problem's: run is down, so dfr start; the
        # half-reloaded table is a ✗ row under line 1.
        code, text = status(target, cfg)
        assert f"  ✗ {tables[0]}: delete phase" in text and text.endswith("    dfr start\n"), text
    finally:
        drop(target, schema)


def test_a_changed_drop_in_is_not_applied_until_run_restarts(target: DbTarget, tmp_path: Path) -> None:
    """config_not_applied (D21): run records the digests of what it loaded; status compares them
    with the files now. A drop-in changed after the start is a note with the restart; the same
    files are none."""
    schema, cfg = prepare(target)
    try:
        main = tmp_path / "config.yaml"
        main.write_text(yaml.safe_dump(cfg.model_dump(mode="json", exclude_none=True)))
        loaded = load_layers(main, check_permissions=False).config
        installed_long_ago(target)
        kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
        dsql = FakeDsql(on_write=lambda seq, moment: kinesis.put(canary_payload(seq, moment)))
        services = make_services(target, kinesis=kinesis, dsql=dsql, job_intervals=FAST)
        seen: dict[str, Any] = {}

        def done() -> bool:
            doc = status_doc(target)
            # The canary measured too: the note's restart is next: once nothing else is to be done
            # (the 2026-12-18 redesign), and lag not measured yet is a reason.
            if doc is None or "config" not in doc or doc["lag"].get("canary_seconds") is None:
                return False
            seen["doc"] = doc
            seen["same"] = status(target, loaded, as_json=True)
            (tmp_path / "config.d").mkdir(exist_ok=True)
            (tmp_path / "config.d" / "20-lag.yaml").write_text("rollback:\n  lag_threshold_seconds: 9\n")
            changed = load_layers(main, check_permissions=False).config
            seen["changed"] = status(target, changed, as_json=True)
            seen["text"] = status(target, changed)
            return True

        code, error, logs = run_with(loaded, services, done)
        assert error is None and code == ExitCode.OK, logs[-2000:]
        assert seen["doc"]["config"]["files"] == ["config.yaml"]
        assert "config_not_applied" not in _codes(seen["same"][1])
        assert "config_not_applied" in _codes(seen["changed"][1])
        assert json.loads(seen["changed"][1])["configuration"]["changed"] == ["rollback"]
        assert seen["text"][1].splitlines()[-2:] == [
            "next: [host] restart replication to apply the changed configuration:", "    dfr start"], seen["text"][1]
        assert "dfr init" not in seen["text"][1]
    finally:
        drop(target, schema)
