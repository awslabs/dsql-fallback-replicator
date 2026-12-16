# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""How long the first verification round has left (other6 of the 2026-12-09 CLI benchmark, batch
D's D22; ``eta``): the rows left at the rate of the round's passes, the seconds inside them only,
and nothing before 60 active seconds and 10,000 rows."""

from __future__ import annotations

import logging
import threading
from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any

import pytest

from dsql_fallback_replicator import eta
from dsql_fallback_replicator.apply.encoding import EncodePolicy
from dsql_fallback_replicator.supervisor import verify as verify_mod
from dsql_fallback_replicator.supervisor.verify import ContinuousVerifier, VerifySettings

NOW = datetime(2026, 11, 1, 14, 32, 10, tzinfo=timezone.utc)      # pinned: never the real clock


def test_none_before_a_minute_and_ten_thousand_rows_or_with_nothing_left() -> None:
    assert eta.seconds_left(10_000, 59.9, 1) is None
    assert eta.seconds_left(9_999, 600.0, 1) is None
    assert eta.seconds_left(10_000, 60.0, 0) is None
    assert eta.seconds_left(10_000, 60.0, 20_001) == 121             # rounded up, never down


def test_a_person_reads_it_rounded_up_to_five_minutes() -> None:
    assert [eta.rounded(s) for s in (1, 300, 301, 7_512)] == [300, 300, 600, 7_800]
    assert eta.around(NOW, 7_500) == datetime(2026, 11, 1, 16, 40, tzinfo=timezone.utc)
    assert eta.around(NOW.replace(second=0, minute=35), 300) == datetime(2026, 11, 1, 14, 40, tzinfo=timezone.utc)


class _Clock:
    def __init__(self) -> None:
        self.t = 0.0

    def __call__(self) -> float:
        return self.t


def _verifier(clock: _Clock) -> ContinuousVerifier:
    return ContinuousVerifier(settings=VerifySettings(3600, 100, 1000.0), open_dsql=lambda: None,
                              open_target=lambda: None, catalogs=lambda: None, engine="aurora-postgresql",
                              policy=EncodePolicy(), lagging=lambda: False, stop=threading.Event(),
                              log=logging.getLogger("dsql_fallback_replicator.test_verify_eta"), canary_enabled=False,
                              clock=clock, now=lambda: NOW)


def _pass(v: ContinuousVerifier, clock: _Clock, key: str, rows: int, seconds: float, *, end: bool = True) -> None:
    """A pass over ``key`` as the round runs it: begun, a chunk of ``rows`` after ``seconds``."""
    with v._lock:
        v._current = {"table": key, "rows": 0, "estimate": v._estimate(key)}
        v._pass_started, v._pass_key = clock(), key
    clock.t += seconds
    v._progress(SimpleNamespace(rows_checked=rows))
    if end:
        v._passed()
        with v._lock:
            assert v._pending is not None
            v._pending.remove(key)
            v._current = None


def test_the_rate_counts_the_passes_only_never_a_pause_between_them() -> None:
    clock = _Clock()
    v = _verifier(clock)
    v._pending = ["app.a", "app.b", "app.c"]
    v._server_estimates = {"app.a": 50_000, "app.b": 100_000, "app.c": 100_000}
    _pass(v, clock, "app.a", 50_000, 40.0)
    assert "round_eta_seconds" not in v.state()                     # 40 active seconds: too soon
    clock.t += 960.0                                                # paused 16 minutes for lag
    _pass(v, clock, "app.b", 25_000, 30.0, end=False)
    # 75,000 rows in 70 active seconds; 75,000 + 100,000 rows left: 164 seconds, not 2,400.
    assert v.state()["round_eta_seconds"] == 164
    v._pending.append("app.new")                                    # a table without any estimate
    assert "round_eta_seconds" not in v.state()


def test_a_fresh_round_starts_its_rate_again() -> None:
    clock = _Clock()
    v = _verifier(clock)
    v._pending = ["app.a", "app.b"]
    v._server_estimates = {"app.a": 50_000, "app.b": 100_000}
    _pass(v, clock, "app.a", 50_000, 90.0)
    assert v.state()["round_eta_seconds"] == 180
    with v._lock:
        v._active, v._round_rows = 0.0, 0                           # what a fresh round does
    assert "round_eta_seconds" not in v.state()


def test_the_target_s_own_estimate_is_the_first_round_s(monkeypatch: pytest.MonkeyPatch) -> None:
    """No pass and no resync counted the tables yet: the server's estimate (reltuples, table_rows);
    0 (never analyzed) is no estimate, and one it cannot read leaves none."""
    tables: dict[str, Any] = {key: (None, SimpleNamespace(target_schema="app", target_table=key.split(".")[1]))
                              for key in ("app.a", "app.b")}
    monkeypatch.setattr(verify_mod.target_server, "estimated_rows_each",
                        lambda db, wanted: {("app", "a"): 1_200_000, ("app", "b"): 0})
    assert verify_mod._target_estimates(object(), tables) == {"app.a": 1_200_000}

    def denied(db: Any, wanted: Any) -> Any:
        raise RuntimeError("permission denied for table pg_class")

    monkeypatch.setattr(verify_mod.target_server, "estimated_rows_each", denied)
    assert verify_mod._target_estimates(object(), tables) == {}
    clock = _Clock()
    v = _verifier(clock)
    v._server_estimates = {"app.a": 1_200_000}
    v._rows_seen["app.a"] = 1_150_000                               # its last pass beats the estimate
    assert v._estimate("app.a") == 1_150_000 and v._estimate("app.b") is None


def test_a_pass_that_fails_still_counts_its_seconds() -> None:
    clock = _Clock()
    v = _verifier(clock)
    v._pending = ["app.a"]
    _pass(v, clock, "app.a", 20_000, 61.0, end=False)
    v._passed()                                                     # the finally around verifier.run
    assert (v._active, v._round_rows, v._pass_started) == (61.0, 20_000, None)
