# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Continuous verification records a difference only after a re-check (D94).

Found in the 2026-11-12 Seoul AWS run: two transient mismatches (``order_items`` missing 5,801
during a load with resharding, ``customers`` different 542 at the end of a drain after a
restart). The canary wait of each chunk ends as soon as the fastest shard that carried a canary
written after the read has applied it; another shard, or DSQL publishing a throttled change late,
can still be behind. The re-check waits until every shard has applied what arrived up to
``RECHECK_DELAY_SECONDS`` after the last difference was found and counts only the keys whose
watermark has not moved since.

The real TableVerifier, wait_for_canary, ContinuousVerifier._round, record(), RunStats and
Replication.lagging run; only the databases and the stream are simulated (World):

- every DSQL commit goes to a random shard (DSQL's partition keys are random), and arrives in
  Kinesis when it is committed unless it is published late (``delay``);
- every shard applies its records in arrival order, up to its own position (``progress(t)``: the
  arrival time it has applied up to at time t), and the checkpoint shows that position as
  ``caught_up_at``;
- the supervisor writes the canary every 10 s; that record also goes to a random shard, and the
  target keeps the canary with the largest seq (canary.send_apply);
- a target connection reads what has committed at each statement (READ COMMITTED) until its
  session is set to REPEATABLE READ; then a transaction reads what had committed at its first
  read, until it ends (``Db``, ``World.seen``).

The clocks of the verifier (``clock``, ``now``, ``_sleep``, wait_for_canary's) are the world's,
so the minutes a re-check waits take no real time.
"""

from __future__ import annotations

import bisect
import io
import json
import logging
import random
import threading
from datetime import datetime, timedelta, timezone
from operator import itemgetter
from types import SimpleNamespace
from typing import Any, Callable, NamedTuple, Optional

import pytest

from dsql_fallback_replicator.apply.encoding import EncodePolicy
from dsql_fallback_replicator.apply.replication import Replication
from dsql_fallback_replicator.cli import verify_cmd
from dsql_fallback_replicator.config.model import MappingConfig
from dsql_fallback_replicator.mapping.derive import derive_mappings
from dsql_fallback_replicator.mapping.pk import canonical_pk
from dsql_fallback_replicator.meta import checkpoint as checkpoint_mod
from dsql_fallback_replicator.meta import verify_log
from dsql_fallback_replicator.meta.trust import VERIFY_CURRENT
from dsql_fallback_replicator.source import dsql_rows
from dsql_fallback_replicator.source.retention import ShardProgress
from dsql_fallback_replicator.supervisor import canary as canary_mod
from dsql_fallback_replicator.supervisor import verify as verify_mod
from dsql_fallback_replicator.supervisor.catalog_refresh import CatalogState
from dsql_fallback_replicator.supervisor.metrics import RunStats
from dsql_fallback_replicator.supervisor.verify import ContinuousVerifier, VerifySettings
from dsql_fallback_replicator.target import rows as target_rows
from dsql_fallback_replicator.target.dialect import POSTGRESQL

from .catalog_builders import col, snapshot, table

PG = "aurora-postgresql"
KEY = "app.items"
OTHER = "app.other"
START = 1_800_000_000.0                 # DSQL and host clock, epoch seconds
FOUND = "verification found differences"
RECHECKS = "verification re-checks differences"
CLEARED = "verification differences cleared on re-check"
INCONCLUSIVE = "verification inconclusive: replication did not catch up"
NOT_KNOWN = "verification inconclusive after the re-check"
STAYS = "verification of a table stays inconclusive"
_BY_ARRIVAL = itemgetter(0)
_WAIT_FOR_CANARY = verify_mod.wait_for_canary       # the real one: a second World patches over the first


class View(NamedTuple):
    """What one read of the target sees."""

    target: dict[str, dict[int, tuple[int, str]]]
    marks: dict[tuple[str, str], tuple[int, bool]]
    positions: dict[str, float]                 # each shard's applied position (the checkpoint)


class Db:
    raw = None
    dialect = POSTGRESQL

    def __init__(self) -> None:
        self.repeatable = False                 # the session was set to REPEATABLE READ
        self.view: Optional[View] = None        # then: what the open transaction's first read saw

    def execute(self, sql: str, params: Any = ()) -> int:
        if "REPEATABLE READ" in sql.upper().replace("-", " "):
            self.repeatable = True
        return 0

    def rollback(self) -> None:
        self.view = None

    def commit(self) -> None:
        self.view = None

    def close(self) -> None:
        pass

    def fetchone(self, sql: str, params: Any = ()) -> tuple[int]:
        return (1,)


def _utc(t: float) -> datetime:
    return datetime.fromtimestamp(t, timezone.utc)


class World:
    def __init__(self, progress: dict[str, Callable[[float], float]], *, seed: int = 0,
                 tables: tuple[str, ...] = (KEY,)) -> None:
        self.now = START
        self.progress = progress
        self.rng = random.Random(seed)
        # Per shard, in arrival order: (arrival, kind, payload).
        self.queues: dict[str, list[tuple[float, str, Any]]] = {s: [] for s in progress}
        self.applied = {s: 0 for s in progress}
        self.dsql: dict[str, dict[int, tuple[int, str]]] = {t: {} for t in tables}
        self.target: dict[str, dict[int, tuple[int, str]]] = {t: {} for t in tables}
        self.marks: dict[tuple[str, str], tuple[int, bool]] = {}
        self.shard_of: dict[int, str] = {}          # shard of each key's newest change
        self.lineage: dict[str, ShardProgress] = {}  # more checkpoint rows (closed parents, unread children)
        self.holds: set[tuple[str, str]] = set()    # keys with a newer change held by a UNIQUE conflict
        # Called between a compare's two statements (its rows, then their watermarks), with its keys.
        self.after_rows: Callable[[list[Any]], None] = lambda keys: None
        self.canary_seq = 0
        self.canary_row: Optional[canary_mod.Applied] = None
        self.next_canary = START
        self.canary_on = True                       # False while run is stopped: no canary is written
        infos = [table(t, [col("id", "int8", nullable=False), col("qty", "int8"), col("note", "text")], ("id",))
                 for t in tables]
        targets = [table(t, [col("id", "int8", nullable=False, cast_type="bigint"),
                             col("qty", "int8", cast_type="bigint"), col("note", "text", cast_type="text")], ("id",))
                   for t in tables]
        self.infos = {i.key: i for i in infos}
        self.dsql_catalog = snapshot("dsql", "aurora-dsql", *infos)
        self.target_catalog = snapshot("target", PG, *targets)
        self.mappings = derive_mappings(self.dsql_catalog, self.target_catalog, MappingConfig(), PG)
        assert all(self.mappings.tables[t].target_key == t for t in tables)

    # ------------------------------------------------------------------ DSQL, stream, target

    def baseline(self, ids: range, tables: tuple[str, ...] = (KEY,)) -> None:
        for name in tables:
            for i in ids:
                self.dsql[name][i] = self.target[name][i] = (0, "base")

    def commit(self, key: int, value: Optional[tuple[int, str]], *, name: str = KEY, shard: Optional[str] = None,
               delay: float = 0.0) -> None:
        """A DSQL commit now (``value`` None: a delete). Its CDC record goes to ``shard`` (a random
        one by default) and arrives in Kinesis ``delay`` seconds later."""
        if value is None:
            self.dsql[name].pop(key, None)
        else:
            self.dsql[name][key] = value
        shard = shard or self.rng.choice(sorted(self.queues))
        bisect.insort(self.queues[shard], (self.now + delay, "row", (name, key, value, int(self.now * 1e9))),
                      key=_BY_ARRIVAL)
        self.shard_of[key] = shard

    def _write_canary(self) -> None:
        self.canary_seq += 1
        shard = self.rng.choice(sorted(self.queues))
        bisect.insort(self.queues[shard], (self.now, "canary", (self.canary_seq, _utc(self.now))), key=_BY_ARRIVAL)

    def advance(self, seconds: float) -> None:
        end = self.now + seconds
        while self.next_canary <= end:
            self.now = max(self.now, self.next_canary)
            if self.canary_on:
                self._write_canary()
            self.next_canary += 10.0
        self.now = end
        self.apply()

    def position(self, shard: str) -> float:
        """The arrival time ``shard`` has applied everything up to."""
        return min(self.progress[shard](self.now), self.now)

    def apply(self) -> None:
        for shard, queue in self.queues.items():
            upto = self.position(shard)
            i = self.applied[shard]
            while i < len(queue) and queue[i][0] <= upto:
                _, kind, payload = queue[i]
                if kind == "row":
                    name, key, value, ts = payload
                    mark = (name, canonical_pk([key]))
                    if mark not in self.marks or self.marks[mark][0] < ts:     # LWW on source.ts_ns
                        if value is None:
                            self.target[name].pop(key, None)
                        else:
                            self.target[name][key] = value
                        self.marks[mark] = (ts, value is None)
                else:
                    seq, written = payload
                    if self.canary_row is None or seq > self.canary_row.seq:
                        self.canary_row = canary_mod.Applied(seq, written, _utc(self.now))
                i += 1
            self.applied[shard] = i

    # ------------------------------------------------------------------ what verify reads

    def seen(self, db: Any) -> View:
        """What a statement on ``db`` reads: what has committed now, or under REPEATABLE READ what
        had committed at the first read of its transaction."""
        use = getattr(db, "use", None)
        if use is not None:
            use()
        self.apply()
        if getattr(db, "view", None) is not None:
            return db.view                                      # type: ignore[no-any-return]
        view = View({t: dict(rows) for t, rows in self.target.items()}, dict(self.marks),
                    {s: self.position(s) for s in self.queues})
        if getattr(db, "repeatable", False):
            db.view = view
        return view

    def now_ns(self, dsql: Any) -> int:
        self.advance(0.05)
        return int(self.now * 1e9)

    def read_chunk(self, dsql: Any, info: Any, cursor: Optional[list[str]], limit: int) -> dsql_rows.Chunk:
        self.advance(0.1)
        rows = self.dsql[info.key]
        keys = [k for k in sorted(rows) if cursor is None or k > int(cursor[0])][:limit]
        image = dsql_rows.imager(info.columns)
        return dsql_rows.Chunk([image((k, *rows[k])) for k in keys], [str(keys[-1])] if keys else None)

    def read_rows_by_key(self, dsql: Any, info: Any, names: list[str], keys: list[Any],
                         columns: Optional[list[str]] = None) -> list[dict[str, Any]]:
        self.advance(0.05)
        return [{"id": k[0]} for k in keys if k[0] in self.dsql[info.key]]

    def read_by_key(self, db: Any, mapping: Any, keys: list[Any], columns: list[Any]) -> dict[Any, Any]:
        rows = self.seen(db).target[mapping.target_key]
        found = {}
        for key in keys:
            row = rows.get(int(key[0]))
            if row is not None:
                values = {"id": int(key[0]), "qty": row[0], "note": row[1]}
                found[target_rows.canonical_key(key, mapping.pk_columns)] = tuple(values[c.name] for c in columns)
        self.after_rows(keys)
        return found

    def read_keys(self, db: Any, mapping: Any, after: Optional[list[Any]], limit: int) -> list[tuple[Any, ...]]:
        rows = self.seen(db).target[mapping.target_key]
        return [(k,) for k in sorted(rows) if after is None or k > int(after[0])][:limit]

    def watermarks(self, db: Any, table_key: str, keys: list[str]) -> dict[str, tuple[int, bool]]:
        marks = self.seen(db).marks
        return {k: marks[(table_key, k)] for k in keys if (table_key, k) in marks}

    def live_holds(self, db: Any, table_key: str, keys: list[str]) -> set[str]:
        return {k for k in keys if (table_key, k) in self.holds}

    def read_canary(self, db: Any) -> Optional[canary_mod.Applied]:
        self.apply()
        return self.canary_row

    def load_progress(self, db: Any) -> dict[str, ShardProgress]:
        """The checkpoint: each shard's applied position, committed with the data it covers."""
        positions = self.seen(db).positions
        found = {s: ShardProgress(s, caught_up_at=_utc(positions[s])) for s in self.queues}
        found.update(self.lineage)
        return found

    def patch(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(verify_mod.dsql_rows, "now_ns", self.now_ns)
        monkeypatch.setattr(verify_mod.dsql_rows, "read_chunk", self.read_chunk)
        monkeypatch.setattr(verify_mod.dsql_rows, "read_rows_by_key", self.read_rows_by_key)
        monkeypatch.setattr(verify_mod.dsql_rows, "install_loaders", lambda raw: None)
        monkeypatch.setattr(verify_mod.dsql_rows, "count_rows", lambda dsql, info: len(self.dsql[info.key]))
        monkeypatch.setattr(verify_mod.target_rows, "read_by_key", self.read_by_key)
        monkeypatch.setattr(verify_mod.target_rows, "read_keys", self.read_keys)
        monkeypatch.setattr(verify_mod.target_rows, "install_loaders", lambda db: None)
        monkeypatch.setattr(verify_mod.target_rows, "count", lambda db, m: len(self.target[m.target_key]))
        monkeypatch.setattr(verify_mod, "_watermarks", self.watermarks)
        monkeypatch.setattr(verify_mod, "_live_holds", self.live_holds, raising=False)     # not in older code
        monkeypatch.setattr(verify_mod.canary, "read", self.read_canary)
        monkeypatch.setattr(checkpoint_mod, "load_progress", self.load_progress)
        # wait_for_canary's deadline on the simulated clock (it calls time.monotonic())
        monkeypatch.setattr(verify_mod, "time", SimpleNamespace(monotonic=lambda: self.now, sleep=self.advance))
        monkeypatch.setattr(verify_mod, "wait_for_canary", lambda open_target, timeout=60.0, poll=1.0, sleep=None:
                            _WAIT_FOR_CANARY(open_target, timeout=timeout, poll=poll, sleep=self.advance))

    def catalogs(self) -> CatalogState:
        return CatalogState(self.dsql_catalog, self.target_catalog, self.mappings)

    def behind_now(self) -> dict[str, int]:
        """MillisBehindLatest per shard, as each reader would see it now (age of the oldest unapplied record)."""
        out = {}
        for shard, queue in self.queues.items():
            i = self.applied[shard]
            out[shard] = 0 if i >= len(queue) else max(1, int((self.now - queue[i][0]) * 1000))
        return out


def lagging_with(lags: dict[str, int], pause_seconds: int = 300) -> bool:
    """The real Replication.lagging() over the real RunStats."""
    stats = RunStats()
    for shard, millis in lags.items():
        stats.record_poll(shard, millis)
    run = SimpleNamespace(stats=stats, cfg=SimpleNamespace(concurrency=SimpleNamespace(
        background_pause_lag_seconds=pause_seconds)))
    return Replication.lagging(run)  # type: ignore[arg-type]


def lag(seconds: float) -> Callable[[float], float]:
    return lambda t: t - seconds


def load(world: World, seconds: float, keys: range, per_second: int, *, insert_from: Optional[int] = None,
         shard: Optional[str] = None, delay: Callable[[int, float], float] = lambda n, t: 0.0) -> None:
    """Updates (``keys``) and, with ``insert_from``, inserts of new keys, ``per_second`` commits a
    second. ``delay(n, seconds_left)``: how late commit ``n`` arrives in Kinesis."""
    nxt = insert_from
    choices = list(keys)
    step = 1.0 / per_second
    end = world.now + seconds
    n = 0
    while world.now < end:
        late = delay(n, end - world.now)
        if nxt is not None and (n % 2 == 0 or not choices):
            world.commit(nxt, (1, "new"), shard=shard, delay=late)
            nxt += 1
        else:
            world.commit(world.rng.choice(choices), (world.rng.randrange(1, 10**6), f"v{n}"), shard=shard, delay=late)
        n += 1
        world.advance(step)


def drain(finish: float, restart: float, backlog_from: float, backlog_to: float) -> Callable[[float], float]:
    """A shard draining a backlog of commits [backlog_from, backlog_to] that it finishes at ``finish``."""
    rate = (backlog_to - backlog_from) / (finish - restart)

    def progress(t: float) -> float:
        if t < restart:
            return backlog_from - 1
        if t >= finish:
            return t
        return backlog_from + rate * (t - restart)
    return progress


class Round:
    """``ContinuousVerifier._round`` on the world's clocks, with what it records and logs."""

    def __init__(self, world: World, monkeypatch: pytest.MonkeyPatch, *, lagging: Optional[Callable[[], bool]] = None,
                 chunk_rows: int = 10_000, canary: bool = True, open_target: Callable[[], Any] = Db) -> None:
        self.world = world
        self.recorded: list[tuple[str, str, Any, float]] = []        # kind, table, detail, world time
        self.events: list[tuple[str, dict[str, Any], int, float]] = []
        monkeypatch.setattr(verify_log, "record_match",
                            lambda db, key, ts: self.recorded.append(("match", key, ts, world.now)))
        monkeypatch.setattr(verify_log, "record_mismatch",
                            lambda db, key, detail: self.recorded.append(("mismatch", key, detail, world.now)))
        events = self.events

        class Capture(logging.Handler):
            def emit(self, record: logging.LogRecord) -> None:
                events.append((record.getMessage(), dict(getattr(record, "fields", {}) or {}), record.levelno,
                               world.now))

        log = logging.getLogger("dsql_fallback_replicator.test_verify_recheck")
        log.handlers[:] = [Capture()]
        log.setLevel(logging.INFO)
        log.propagate = False
        self.verifier = ContinuousVerifier(
            settings=VerifySettings(3600, chunk_rows, 1000.0), open_dsql=Db,  # type: ignore[arg-type]
            open_target=open_target,
            catalogs=world.catalogs, engine=PG, policy=EncodePolicy(),
            lagging=lagging or (lambda: lagging_with(world.behind_now())), stop=threading.Event(), log=log,
            canary_enabled=canary, clock=lambda: world.now, now=lambda: _utc(world.now),
            trust_states=lambda db, keys: {})       # no reload and no reset: every table in key order
        monkeypatch.setattr(self.verifier, "_sleep", world.advance)

    def run(self) -> "Round":
        assert self.verifier._round()
        return self

    def messages(self) -> list[str]:
        return [m for m, _, _, _ in self.events]

    def fields(self, message: str) -> dict[str, Any]:
        found = [f for m, f, _, _ in self.events if m == message]
        assert found, (message, self.messages())
        return found[0]

    def at(self, message: str) -> float:
        return next(t for m, _, _, t in self.events if m == message)

    def kinds(self) -> list[tuple[str, str]]:
        return [(kind, key) for kind, key, _, _ in self.recorded]


# =========================================================================== lag the canary wait cannot see


def test_a_shard_behind_the_one_that_carried_the_canary_records_no_mismatch(monkeypatch: pytest.MonkeyPatch) -> None:
    """00:47-like: 7 shards 5 s behind, one 150 s behind (all under background_pause_lag_seconds,
    so the round runs). Inserts at the top of the key range are compared while the slow shard
    still holds them; the canary written after the read arrives through a fast shard and ends the
    wait. The old code recorded the rows of the slow shard as missing (666 with this seed)."""
    world = World({**{f"s{i}": lag(5) for i in range(7)}, "slow": lag(150)}, seed=2)
    world.patch(monkeypatch)
    world.baseline(range(1, 2001))
    load(world, 400, range(0), 40, insert_from=9_100_000)                  # order_items: inserts at the top
    assert not lagging_with(world.behind_now())                           # verify does not pause
    done = Round(world, monkeypatch).run()
    assert done.kinds() == [("match", KEY)], done.recorded
    assert FOUND not in done.messages()
    found = done.fields(RECHECKS)
    assert found["missing"] > 100 and found["different"] == 0 and found["not_rechecked"] == 0
    assert done.fields(CLEARED) == {"table": KEY, "rechecked": found["missing"], "cleared": found["missing"]}
    assert done.fields("verification round completed") == {"tables": 1, "mismatching": 0}
    # The match is the pass's: its earliest read time, not the time of the re-check.
    assert done.recorded[0][2] < int((done.at(RECHECKS) - 1) * 1e9)


def test_the_end_of_a_drain_on_more_shards_than_workers_records_no_mismatch(monkeypatch: pytest.MonkeyPatch) -> None:
    """02:54-like: run was stopped while a 300 s load updated customers; after the restart 16
    shards drain it and finish 233-258 s later (8 workers alternate two shards each). DSQL does
    not change during the drain. The pass reaches the rows at +228 s; the first canary after its
    read is applied by the first shard to finish. The old code recorded the rows of the shards
    still draining as different (379 with this seed)."""
    world = World({f"s{i:02d}": (lambda t: START - 1) for i in range(16)}, seed=7)
    world.patch(monkeypatch)
    world.baseline(range(9_000_000, 9_002_000))
    world.canary_on = False                                               # run is stopped
    load_start = world.now
    load(world, 300, range(9_000_100, 9_002_000), 30)                     # customer updates only
    stop = world.now
    restart = stop + 1
    finishes = {s: restart + 233 + 25 * i / 15 for i, s in enumerate(sorted(world.queues))}
    world.progress = {s: drain(f, restart, load_start, stop) for s, f in finishes.items()}
    world.canary_on = True                                                # run started again
    world.advance(restart + 228 - world.now)                              # the pass reaches the rows here
    assert not lagging_with(world.behind_now())
    done = Round(world, monkeypatch).run()
    assert done.kinds() == [("match", KEY)], done.recorded
    assert FOUND not in done.messages()
    found = done.fields(RECHECKS)
    assert found["different"] > 100 and found["missing"] == 0
    assert done.at(RECHECKS) < max(finishes.values())                     # the pass ended before the drain
    assert done.fields(CLEARED)["cleared"] == found["different"]


def test_changes_published_after_the_canary_are_not_recorded(monkeypatch: pytest.MonkeyPatch) -> None:
    """00:34-00:37-like: the fresh on-demand stream throttled DSQL's writes; DSQL retried them with
    backoff while later records, the canary among them, got through. Every shard is at the tip,
    yet 1 in 7 of the commits of the 60 s before the read arrive in Kinesis 90 s late. The old
    code recorded them as missing or different (171 and 128 with this seed)."""
    world = World({f"s{i}": lag(0.5) for i in range(8)}, seed=5)
    world.patch(monkeypatch)
    world.baseline(range(1, 2001))
    load(world, 120, range(1, 2001), 40, insert_from=9_100_000,
         delay=lambda n, left: 90.0 if left <= 60 and n % 7 == 0 else 0.0)
    assert not lagging_with(world.behind_now())
    done = Round(world, monkeypatch).run()
    assert done.kinds() == [("match", KEY)], done.recorded
    assert FOUND not in done.messages()
    found = done.fields(RECHECKS)
    assert found["missing"] + found["different"] > 50
    assert done.fields(CLEARED)["cleared"] == found["missing"] + found["different"]


def test_a_row_replication_changed_between_the_checks_is_not_a_difference(monkeypatch: pytest.MonkeyPatch) -> None:
    """A hot key: the pass sees an old value; before the re-check replication applies a newer one
    (its watermark moves), while DSQL already holds an even newer one that is still on its way.
    The key was lag either way. Reading DSQL again would call it different once more; the
    watermark rule does not need DSQL."""
    world = World({f"s{i}": lag(0.5) for i in range(4)}, seed=3)
    world.patch(monkeypatch)
    world.baseline(range(1, 101))
    world.commit(50, (1, "v1"), shard="s0")
    world.advance(10)
    world.commit(50, (2, "v2"), shard="s1", delay=200)                   # arrives before the re-check
    world.advance(1)
    world.commit(50, (3, "v3"), shard="s2", delay=5000)                  # still on its way after it
    world.advance(5)
    done = Round(world, monkeypatch).run()
    assert "mismatch" not in [kind for kind, _ in done.kinds()], done.recorded
    assert FOUND not in done.messages()
    assert done.fields(RECHECKS)["different"] == 1
    assert world.target[KEY][50] == (2, "v2") and world.dsql[KEY][50] == (3, "v3")
    assert done.fields(CLEARED) == {"table": KEY, "rechecked": 1, "cleared": 1}


def test_only_the_differences_that_remain_are_counted(monkeypatch: pytest.MonkeyPatch) -> None:
    """Three real differences (two values changed on the target, a row deleted there) and 200
    inserts a slow shard still holds. Only the three are recorded, with their samples, columns
    and key ranges. The old code counted 203."""
    world = World({**{f"s{i}": lag(1) for i in range(7)}, "slow": lag(200)}, seed=4)
    world.patch(monkeypatch)
    world.baseline(range(1, 1001))
    world.target[KEY][10] = (999, "base")                                 # behind the replicator's back
    del world.target[KEY][250]
    world.target[KEY][530] = (0, "edited")
    load(world, 100, range(0), 2, insert_from=9_100_000, shard="slow")
    done = Round(world, monkeypatch, chunk_rows=100).run()
    [(kind, key, detail, _)] = done.recorded
    assert (kind, key) == ("mismatch", KEY)
    assert (detail["missing"], detail["different"], detail["extra"]) == (1, 2, 0)
    assert done.fields(RECHECKS)["keys"] == 203
    assert detail["samples"] == ["10 (different: qty)", "250 (missing)", "530 (different: note)"]
    assert detail["columns"] == {"qty": 1, "note": 1}
    assert detail["ranges"] == [[None, "100"], ["200", "300"], ["500", "600"]]
    assert (detail["rechecked"], detail["cleared"], detail["not_rechecked"]) == (203, 200, 0)
    warning = done.fields(FOUND)
    assert (warning["missing"], warning["different"], warning["cleared"]) == (1, 2, 200)
    assert done.fields("verification round completed")["mismatching"] == 1


def test_the_recheck_waits_for_every_shard_and_gives_up_after_the_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    """One shard never gets past the differences (an unread child, a stuck worker; lagging()
    does not see it). The table is not recorded; the round goes on with the next table and the
    next round verifies the table again."""
    stuck_at = START + 30
    world = World({**{f"s{i}": lag(1) for i in range(7)}, "stuck": lambda t: stuck_at}, seed=6, tables=(KEY, OTHER))
    world.patch(monkeypatch)
    world.baseline(range(1, 501), (KEY, OTHER))
    world.advance(60)
    load(world, 25, range(0), 2, insert_from=9_100_000, shard="stuck")
    done = Round(world, monkeypatch, lagging=lambda: False).run()
    assert done.kinds() == [("match", OTHER)]                            # nothing for app.items
    inconclusive = done.fields(INCONCLUSIVE)
    assert inconclusive["table"] == KEY and inconclusive["differences"] == 50
    assert inconclusive["shards_behind"] == ["stuck"]
    started = done.at(RECHECKS)                                          # the end of the pass
    due = datetime.fromisoformat(done.fields(RECHECKS)["recheck_at"]).timestamp()
    assert inconclusive["recheck_at"] == done.fields(RECHECKS)["recheck_at"]
    assert 0 <= started + ContinuousVerifier.RECHECK_DELAY_SECONDS - due <= 5
    gave_up = done.at(INCONCLUSIVE)
    assert abs(gave_up - (due + ContinuousVerifier.RECHECK_TIMEOUT_SECONDS)) <= ContinuousVerifier.RECHECK_POLL_SECONDS
    assert FOUND not in done.messages() and CLEARED not in done.messages()
    assert done.fields("verification round completed") == {"tables": 2, "mismatching": 0}


def test_more_differences_than_kept_are_inconclusive_unless_one_is_confirmed(monkeypatch: pytest.MonkeyPatch) -> None:
    """Only MAX_SUSPECTS differences are kept. When every kept one was lag, what the others are is
    not known: nothing is recorded. When a kept one remains, the table differs, and the record
    says how many were not looked at again."""
    monkeypatch.setattr(ContinuousVerifier, "MAX_SUSPECTS", 5)

    def world_with(real: bool) -> World:
        world = World({**{f"s{i}": lag(1) for i in range(7)}, "slow": lag(200)}, seed=8)
        world.patch(monkeypatch)
        world.baseline(range(1, 101))
        if real:
            world.target[KEY][5] = (5, "edited")                             # the lowest key: kept
        load(world, 10, range(0), 2, insert_from=9_100_000, shard="slow")
        return world

    lag_only = Round(world_with(False), monkeypatch).run()
    assert lag_only.recorded == []
    # Replication did catch up: the log says what is not known instead.
    assert lag_only.fields(NOT_KNOWN) == {"table": KEY, "differences": 20, "rechecked": 5, "cleared": 5,
                                          "changed_again": 0, "held": 0, "not_rechecked": 15}
    assert FOUND not in lag_only.messages() and INCONCLUSIVE not in lag_only.messages()

    one_real = Round(world_with(True), monkeypatch).run()
    [(kind, _, detail, _)] = one_real.recorded
    assert kind == "mismatch"
    assert (detail["missing"], detail["different"], detail["samples"]) == (0, 1, ["5 (different: qty, note)"])
    assert (detail["rechecked"], detail["cleared"], detail["not_rechecked"]) == (5, 4, 16)
    assert one_real.fields(FOUND)["not_rechecked"] == 16


# =========================================================================== real differences stay


def test_real_differences_are_still_recorded_after_the_recheck(monkeypatch: pytest.MonkeyPatch) -> None:
    """A lost insert (no watermark), a value changed on the target after replication wrote it (its
    watermark does not move) and a row only the target has: recorded, no later than
    RECHECK_DELAY_SECONDS + RECHECK_TIMEOUT_SECONDS after the pass."""
    world = World({f"s{i}": lag(1) for i in range(4)}, seed=9)
    world.patch(monkeypatch)
    world.baseline(range(1, 301))
    world.commit(100, (7, "replicated"))
    world.advance(30)
    assert world.target[KEY][100] == (7, "replicated")
    world.target[KEY][100] = (8, "edited")                               # behind the replicator's back
    world.dsql[KEY][400] = (1, "lost")                                    # its change never reached the stream
    world.target[KEY][9_999] = (1, "only here")
    start = world.now
    done = Round(world, monkeypatch).run()
    [(kind, key, detail, at)] = done.recorded
    assert (kind, key) == ("mismatch", KEY)
    assert (detail["missing"], detail["different"], detail["extra"]) == (1, 1, 1)
    assert sorted(detail["samples"]) == ["100 (different: qty, note)", "400 (missing)", "9999 (extra)"]
    assert at - start <= ContinuousVerifier.RECHECK_DELAY_SECONDS + ContinuousVerifier.RECHECK_TIMEOUT_SECONDS + 60
    warning = done.fields(FOUND)
    assert (warning["missing"], warning["different"], warning["extra"]) == (1, 1, 1)


def test_the_recheck_does_not_depend_on_the_canary(monkeypatch: pytest.MonkeyPatch) -> None:
    """With the canary off nothing proves even one shard passed the read; the checkpoint does."""
    world = World({**{f"s{i}": lag(5) for i in range(7)}, "slow": lag(150)}, seed=2)
    world.patch(monkeypatch)
    world.canary_on = False
    world.baseline(range(1, 501))
    load(world, 200, range(0), 20, insert_from=9_100_000)
    done = Round(world, monkeypatch, canary=False).run()
    assert done.kinds() == [("match", KEY)], done.recorded
    assert FOUND not in done.messages()
    assert done.fields(RECHECKS)["missing"] > 50


AS_JSON_KEYS = ["table", "target", "ok", "dsql_rows", "target_rows", "chunks", "rows_checked", "keys_checked",
                "missing", "different", "extra", "changed_after_read", "unverifiable", "rows_written_by_replicator",
                "differences_on_written_rows", "differing_columns", "samples",
                "ranges", "not_compared_columns", "extra_rows_not_checked", "extra_rows_checked",
                "last_known_good_recorded", "as_of_ts_ns", "waited_for_replication", "replication_position_unknown",
                "complete"]


def test_admin_verify_does_not_recheck(monkeypatch: pytest.MonkeyPatch) -> None:
    """``verify --wait-for-replication`` (and ``rollback --verify``, which runs it) records what
    the pass found at once, and its JSON is what it was: they run when nothing writes to DSQL."""
    world = World({**{f"s{i}": lag(5) for i in range(7)}, "slow": lag(150)}, seed=2)
    world.patch(monkeypatch)
    world.baseline(range(1, 501))
    load(world, 200, range(0), 20, insert_from=9_100_000)
    recorded: list[tuple[str, Any, float]] = []
    monkeypatch.setattr(verify_log, "record_match", lambda db, key, ts: recorded.append(("match", ts, world.now)))
    monkeypatch.setattr(verify_log, "record_mismatch",
                        lambda db, key, detail: recorded.append(("mismatch", detail, world.now)))
    session = SimpleNamespace(dsql=Db(), db=Db(), dsql_catalog=world.dsql_catalog, mappings=world.mappings,
                              policy=EncodePolicy(), close=lambda: None)
    monkeypatch.setattr(verify_cmd, "open_session", lambda cfg, services: session)
    cfg = SimpleNamespace(verify=SimpleNamespace(source_rps=1000.0, chunk_rows=10_000),
                          target=SimpleNamespace(engine=PG))
    out = io.StringIO()
    start = world.now
    verify_cmd.run_verify(cfg, SimpleNamespace(open_target=lambda cfg: Db()),  # type: ignore[arg-type]
                          tables=KEY, chunk_rows=None, rps=1000.0, as_of_replicated=True, extra=True, out=out,
                          as_json=True)
    [(kind, detail, at)] = recorded
    assert kind == "mismatch" and detail["missing"] > 50
    # differences_on_written_rows: so that status says what verify said of it (G08).
    assert list(detail) == ["missing", "different", "extra", "columns", "samples", "ranges",
                            "differences_on_written_rows"]
    assert at - start < 60                                                # no re-check delay
    [result] = json.loads(out.getvalue())["tables"]
    assert list(result) == [*AS_JSON_KEYS, "seconds"]                     # the time the table took, added
    assert result["missing"] == detail["missing"] and result["waited_for_replication"]


# =========================================================================== what the kept watermark proves


def catch_up_between_reads(world: World, shard: str, keys: list[int]) -> None:
    """``shard`` applies its backlog right after the compare that reads exactly ``keys`` read the
    rows, before it reads their watermarks (a batch that commits between the two statements)."""

    def hook(read: list[Any]) -> None:
        if sorted(int(k[0]) for k in read) == keys:
            world.progress[shard] = lambda t: t
    world.after_rows = hook


def test_a_compare_reads_a_row_and_its_watermark_in_one_snapshot(monkeypatch: pytest.MonkeyPatch) -> None:
    """The slow shard's batch with row 50 commits after the compare that follows the canary wait
    read the row, and before it read the watermark. Read in two READ COMMITTED statements
    (PostgreSQL's default) the pass kept the new watermark with the old row; the re-check found
    that watermark unchanged and recorded "different" while the target equalled DSQL.
    Continuous verification reads in REPEATABLE READ: the watermark kept is the old row's, and
    the re-check sees it moved to the change the read had seen."""
    world = World({"s0": lag(0.5), "s1": lag(0.5), "s2": lag(0.5), "slow": lambda t: START}, seed=1)
    world.patch(monkeypatch)
    world.baseline(range(1, 101))
    world.advance(5)
    world.commit(50, (1, "v1"), shard="slow")
    world.advance(30)                                                     # the read is later: not "changed"
    catch_up_between_reads(world, "slow", [50])
    done = Round(world, monkeypatch).run()
    assert world.target[KEY][50] == world.dsql[KEY][50] == (1, "v1")
    assert done.kinds() == [("match", KEY)], done.recorded
    assert done.fields(RECHECKS)["different"] == 1
    assert done.fields(CLEARED) == {"table": KEY, "rechecked": 1, "cleared": 1}


def test_an_extra_row_is_paired_with_its_watermark_from_one_snapshot(monkeypatch: pytest.MonkeyPatch) -> None:
    """The same between the extra-row search's two statements: row 150 is still on the target,
    then the slow shard applies its delete before the watermark is read."""
    world = World({"s0": lag(0.5), "s1": lag(0.5), "s2": lag(0.5), "slow": lambda t: START + 1}, seed=1)
    world.patch(monkeypatch)
    world.baseline(range(1, 101))
    world.commit(150, (1, "row"), shard="s0")
    world.advance(5)
    assert 150 in world.target[KEY]
    world.commit(150, None, shard="slow")                                 # deleted in DSQL
    world.advance(30)
    catch_up_between_reads(world, "slow", [150])
    done = Round(world, monkeypatch).run()
    assert 150 not in world.target[KEY] and 150 not in world.dsql[KEY]
    assert done.kinds() == [("match", KEY)], done.recorded
    assert done.fields(RECHECKS)["extra"] == 1


class WrongNoteWorld(World):
    """Row 77 changes in DSQL every minute, and replication writes a wrong note each time (a
    conversion error on a busy row)."""

    def __init__(self, progress: dict[str, Callable[[float], float]], *, seed: int) -> None:
        super().__init__(progress, seed=seed)
        self.updates = 0
        self.next_update = START

    def advance(self, seconds: float) -> None:
        end = self.now + seconds
        while self.next_update <= end:
            super().advance(max(0.0, self.next_update - self.now))
            self.updates += 1
            self.commit(77, (self.updates, f"v{self.updates}"))
            self.next_update += 60.0
        super().advance(end - self.now)

    def apply(self) -> None:
        super().apply()
        row = self.target[KEY].get(77)
        if row is not None and row[1] != "base":
            self.target[KEY][77] = (row[0], "wrong")


def test_a_row_that_changes_all_the_time_is_not_recorded_as_a_match(monkeypatch: pytest.MonkeyPatch) -> None:
    """A real difference on a row DSQL changes every minute. By the re-check replication has
    written newer changes of it, committed after the read, so whether it differs for another
    reason than lag is not known: nothing is recorded, neither a match (a last-known-good over a
    wrong row) nor a mismatch. The old re-check took the moved watermark for lag and recorded a
    match. Once the row is quiet, the next pass records the mismatch."""
    world = WrongNoteWorld({f"s{i}": lag(0.5) for i in range(4)}, seed=11)
    world.patch(monkeypatch)
    world.baseline(range(1, 101))
    world.advance(65)
    assert world.target[KEY][77][1] == "wrong"
    busy = Round(world, monkeypatch).run()
    assert busy.recorded == []
    assert busy.fields(NOT_KNOWN) == {"table": KEY, "differences": 1, "rechecked": 1, "cleared": 0,
                                      "changed_again": 1, "held": 0, "not_rechecked": 0}
    assert FOUND not in busy.messages() and CLEARED not in busy.messages()
    world.next_update = float("inf")                                       # the row goes quiet
    world.advance(120)
    quiet = Round(world, monkeypatch).run()
    [(kind, _, detail, _)] = quiet.recorded
    assert kind == "mismatch" and detail["samples"] == ["77 (different: note)"]


def test_a_watermark_removed_by_gc_during_the_recheck_has_not_moved(monkeypatch: pytest.MonkeyPatch) -> None:
    """Watermark GC deletes old watermarks range by range and can reach a key the pass counted
    while the re-check waits. Replication only ever writes newer watermarks, so one that is gone
    has not moved: the difference stays. The old re-check took it for lag and recorded a match."""
    world = World({f"s{i}": lag(1) for i in range(4)}, seed=9)
    world.patch(monkeypatch)
    world.baseline(range(1, 301))
    world.commit(100, (7, "replicated"))
    world.advance(30)
    world.target[KEY][100] = (8, "edited")                               # behind the replicator's back
    real = world.load_progress

    def gc_then_checkpoint(db: Any) -> dict[str, ShardProgress]:
        world.marks.pop((KEY, canonical_pk([100])), None)
        return real(db)

    monkeypatch.setattr(checkpoint_mod, "load_progress", gc_then_checkpoint)
    done = Round(world, monkeypatch).run()
    [(kind, key, detail, _)] = done.recorded
    assert (kind, key) == ("mismatch", KEY)
    assert detail["samples"] == ["100 (different: qty, note)"] and detail["cleared"] == 0
    assert CLEARED not in done.messages()


def test_a_newer_change_held_by_a_unique_conflict_is_not_recorded(monkeypatch: pytest.MonkeyPatch) -> None:
    """Row 60's newer change arrived and is held (a UNIQUE conflict): it is not applied and the
    watermark does not move until the conflict clears, or the hold times out into the dead-letter
    queue. Which one is not known yet: nothing is recorded. The old re-check confirmed it."""
    world = World({f"s{i}": lag(1) for i in range(4)}, seed=12)
    world.patch(monkeypatch)
    world.baseline(range(1, 101))
    world.advance(30)
    world.dsql[KEY][60] = (6, "held")                                     # delivered, then held
    world.holds.add((KEY, canonical_pk([60])))
    world.advance(30)
    done = Round(world, monkeypatch).run()
    assert done.recorded == []
    assert done.fields(NOT_KNOWN)["held"] == 1
    assert FOUND not in done.messages()


def test_the_recheck_waits_for_a_shard_that_gets_there_late(monkeypatch: pytest.MonkeyPatch) -> None:
    """A shard is stuck until after the re-check's due time and then catches up within the
    timeout: the re-check reads the watermarks only then, and the rows it held are lag."""
    def slow(t: float) -> float:
        return min(t - 1, START + 50) if t < START + 550 else t

    world = World({**{f"s{i}": lag(1) for i in range(7)}, "slow": slow}, seed=11)
    world.patch(monkeypatch)
    world.baseline(range(1, 501))
    world.advance(60)
    load(world, 20, range(0), 2, insert_from=9_100_000, shard="slow")
    done = Round(world, monkeypatch, lagging=lambda: False).run()
    assert done.kinds() == [("match", KEY)], done.recorded
    assert FOUND not in done.messages()
    due = datetime.fromisoformat(done.fields(RECHECKS)["recheck_at"]).timestamp()
    assert due < START + 550 <= done.at(CLEARED) < due + ContinuousVerifier.RECHECK_TIMEOUT_SECONDS


class IdleTimeoutDb(Db):
    """A target connection the server (or a NAT on the way) drops after ``limit`` idle seconds."""

    def __init__(self, world: World, limit: float) -> None:
        super().__init__()
        self.world, self.limit, self.used, self.dropped = world, limit, world.now, False

    def use(self) -> None:
        if self.dropped or self.world.now - self.used > self.limit:
            self.dropped = True
            raise OSError("server closed the connection unexpectedly")
        self.used = self.world.now

    def execute(self, sql: str, params: Any = ()) -> int:
        self.use()
        return super().execute(sql, params)

    def rollback(self) -> None:
        self.use()
        super().rollback()

    def commit(self) -> None:
        self.use()
        super().commit()

    def fetchone(self, sql: str, params: Any = ()) -> tuple[int]:
        self.use()
        return super().fetchone(sql, params)


def test_the_target_connection_is_kept_in_use_while_the_recheck_waits(monkeypatch: pytest.MonkeyPatch) -> None:
    """The re-check waits minutes, and the round's target connection must work afterwards: it
    reads the checkpoint, records the result and, when the waiting differences reach
    ``MAX_WAITING_SUSPECTS``, compares the next table. This one is dropped after 90 idle seconds.
    The old re-check slept the whole delay at once: the round failed and came back to the same
    table, which failed the same way."""
    def round_with(bound: Optional[int]) -> Round:
        if bound is not None:
            monkeypatch.setattr(ContinuousVerifier, "MAX_WAITING_SUSPECTS", bound)
        world = World({**{f"s{i}": lag(5) for i in range(7)}, "slow": lag(150)}, seed=2, tables=(KEY, OTHER))
        world.patch(monkeypatch)
        world.baseline(range(1, 501), (KEY, OTHER))
        load(world, 200, range(0), 20, insert_from=9_100_000)
        return Round(world, monkeypatch, open_target=lambda: IdleTimeoutDb(world, 90.0)).run()

    # The round's one wait, at its end: app.other is compared and recorded while app.items waits.
    at_the_end = round_with(None)
    assert at_the_end.kinds() == [("match", OTHER), ("match", KEY)], at_the_end.recorded
    assert at_the_end.fields(RECHECKS)["missing"] > 50
    # At the bound the round waits before its next pass, which then uses the connection.
    before_a_pass = round_with(1)
    assert before_a_pass.kinds() == [("match", KEY), ("match", OTHER)], before_a_pass.recorded


def test_the_state_names_the_table_whose_differences_wait_for_the_recheck(monkeypatch: pytest.MonkeyPatch) -> None:
    """For minutes the round seems stuck on one table; ``status`` says it waits for a re-check."""
    world = World({**{f"s{i}": lag(5) for i in range(7)}, "slow": lag(150)}, seed=2)
    world.patch(monkeypatch)
    world.baseline(range(1, 501))
    load(world, 200, range(0), 20, insert_from=9_100_000)
    done = Round(world, monkeypatch)
    seen: list[Any] = []

    def sleep(seconds: float) -> None:
        seen.append(done.verifier.state()["rechecking"])
        world.advance(seconds)

    monkeypatch.setattr(done.verifier, "_sleep", sleep)
    done.run()
    recheck = done.fields(RECHECKS)
    assert seen and all(s == {"table": KEY, "recheck_at": recheck["recheck_at"], "keys": recheck["keys"],
                              "tables": 1} for s in seen)
    assert done.verifier.state()["rechecking"] is None


# =========================================================================== tables set aside for their re-check

TABLES = tuple(f"app.t{i}" for i in range(1, 8))
DELAY = ContinuousVerifier.RECHECK_DELAY_SECONDS


def test_a_round_re_checks_its_tables_together_after_one_delay(monkeypatch: pytest.MonkeyPatch) -> None:
    """The retest of 2026-12-23: 6 of 7 tables differed, and the round waited for each one's
    re-check in turn, 31 minutes for about 1m 20s of comparing (this world: 1,866 s). Set aside,
    the six wait once, together. Each re-check line still comes at its pass's end with its own
    time, and the results come together after one delay. Meanwhile the state names the table due
    last and counts the six, which are still tables left; no table is being compared."""
    world = World({f"s{i}": lag(1) for i in range(4)}, seed=13, tables=TABLES)
    world.patch(monkeypatch)
    world.baseline(range(1, 301), TABLES)
    for name in TABLES[1:]:
        world.target[name][100] = (8, "edited")                         # behind the replicator's back
    done = Round(world, monkeypatch)
    seen: list[dict[str, Any]] = []

    def sleep(seconds: float) -> None:
        state = done.verifier.state()
        seen.append({k: state[k] for k in ("rechecking", "round_tables_left", "current_table", VERIFY_CURRENT)})
        world.advance(seconds)

    monkeypatch.setattr(done.verifier, "_sleep", sleep)
    start = world.now
    done.run()
    assert done.kinds() == [("match", "app.t1"), *[("mismatch", t) for t in TABLES[1:]]], done.recorded
    rechecks = [(f, t) for m, f, _, t in done.events if m == RECHECKS]
    assert [f["table"] for f, _ in rechecks] == list(TABLES[1:])
    for fields, at in rechecks:
        assert at < done.at(FOUND)
        due = datetime.fromisoformat(fields["recheck_at"]).timestamp()
        assert 0 <= at + DELAY - due <= 5                                # its own: its pass's end + the delay
    compared = rechecks[-1][1] - start
    took = done.at("verification round completed") - start
    assert DELAY <= took < compared + DELAY + 120                       # one delay, not six
    last = rechecks[-1][0]
    waiting = {"rechecking": {"table": "app.t7", "recheck_at": last["recheck_at"], "keys": 1, "tables": 6},
               "round_tables_left": 6, "current_table": None, VERIFY_CURRENT: None}
    assert seen and all(s == waiting for s in seen), seen[:2]
    assert done.fields("verification round completed") == {"tables": 7, "mismatching": 6}


class SlowWorld(World):
    """A world where each chunk of the tables in ``slow`` takes that many seconds to read from DSQL."""

    def __init__(self, progress: dict[str, Callable[[float], float]], *, seed: int, tables: tuple[str, ...],
                 slow: dict[str, float]) -> None:
        super().__init__(progress, seed=seed, tables=tables)
        self.slow = slow

    def read_chunk(self, dsql: Any, info: Any, cursor: Optional[list[str]], limit: int) -> dsql_rows.Chunk:
        self.advance(self.slow.get(info.key, 0.0))
        return super().read_chunk(dsql, info, cursor, limit)


def test_a_difference_is_recorded_between_two_chunks_of_a_long_pass(monkeypatch: pytest.MonkeyPatch) -> None:
    """The decision of 2026-12-24: a set-aside table whose delay is over is re-checked between two
    chunks of the table being compared, once that chunk's reads have ended, not only after the
    table. Its difference is recorded about RECHECK_DELAY_SECONDS after its pass, however long
    the next pass is: app.other takes 10 minutes. Re-checked only between tables, app.items
    would be recorded after app.other. The re-check's wait (a shard 20 s behind) is not counted
    as time in app.other's pass: the round's rate is the passes' (other6)."""
    zz = "app.zz"
    world = SlowWorld({**{f"s{i}": lag(1) for i in range(3)}, "slow": lag(20)}, seed=14, tables=(KEY, OTHER, zz),
                      slow={OTHER: 30.0})
    world.patch(monkeypatch)
    world.baseline(range(1, 301), (KEY, zz))
    world.baseline(range(1, 2001), (OTHER,))
    world.target[KEY][100] = (8, "edited")                              # behind the replicator's back
    done = Round(world, monkeypatch, chunk_rows=100)
    during: list[Any] = []
    recorded = verify_log.record_mismatch                               # Round's

    def record_mismatch(db: Any, key: str, detail: Any) -> None:
        during.append(done.verifier.state()[VERIFY_CURRENT])
        recorded(db, key, detail)

    monkeypatch.setattr(verify_log, "record_mismatch", record_mismatch)
    closed: list[bool] = []
    held = [0.0]
    between = done.verifier._between_chunks

    def between_chunks(dsql: Any, target: Any) -> None:
        closed.append(target.view is None)                              # no transaction of the pass open
        before = world.now
        between(dsql, target)
        held[0] += world.now - before

    monkeypatch.setattr(done.verifier, "_between_chunks", between_chunks)
    done.run()
    assert done.kinds() == [("mismatch", KEY), ("match", OTHER), ("match", zz)], done.recorded
    due = datetime.fromisoformat(done.fields(RECHECKS)["recheck_at"]).timestamp()
    assert due + 20 <= done.at(FOUND) < due + 60                        # a chunk is 30 s, a shard 20 s behind
    [current] = during
    assert current["table"] == OTHER and 0 < current["rows"] < 2000     # in the middle of app.other's pass
    assert closed and all(closed)
    took = done.at("verification round completed") - done.at("verification round started")
    assert held[0] >= 15 and abs(done.verifier._active + held[0] - took) < 1
    assert done.fields("verification round completed") == {"tables": 3, "mismatching": 1}


def test_kept_differences_at_max_waiting_suspects_are_re_checked_before_the_next_pass(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """Memory: the set-aside tables keep about MAX_WAITING_SUSPECTS differences at most. At the
    bound the round re-checks them before it compares the next table, and then goes on."""
    monkeypatch.setattr(ContinuousVerifier, "MAX_WAITING_SUSPECTS", 5)
    world = World({f"s{i}": lag(1) for i in range(4)}, seed=15, tables=(KEY, OTHER))
    world.patch(monkeypatch)
    world.baseline(range(1, 301), (KEY, OTHER))
    for name in (KEY, OTHER):
        for i in range(10, 16):
            world.target[name][i] = (8, "edited")                        # 6 kept: at the bound
    done = Round(world, monkeypatch).run()
    assert done.kinds() == [("mismatch", KEY), ("mismatch", OTHER)], done.recorded
    assert [(m, f["table"]) for m, f, _, _ in done.events if m in (RECHECKS, FOUND)] == [
        (RECHECKS, KEY), (FOUND, KEY), (RECHECKS, OTHER), (FOUND, OTHER)]
    assert done.fields("verification round completed") == {"tables": 2, "mismatching": 2}


# =========================================================================== nothing recorded


def test_a_table_that_stays_inconclusive_is_a_warning_from_the_second_round(monkeypatch: pytest.MonkeyPatch) -> None:
    """Nothing recorded round after round shows only as ``verify_stale`` a day later: from the
    second round in a row that records nothing for a table, the log warns. A recorded result
    starts the count again."""
    world = World({**{f"s{i}": lag(1) for i in range(7)}, "stuck": lambda t: START + 30}, seed=6)
    world.patch(monkeypatch)
    world.baseline(range(1, 501))
    world.advance(60)
    load(world, 25, range(0), 2, insert_from=9_100_000, shard="stuck")
    rounds = Round(world, monkeypatch, lagging=lambda: False)
    rounds.run()
    assert INCONCLUSIVE in rounds.messages() and STAYS not in rounds.messages()
    rounds.run()
    [(fields, level)] = [(f, level) for m, f, level, _ in rounds.events if m == STAYS]
    assert level == logging.WARNING and fields == {"table": KEY, "rounds": 2, "differences": 50}
    world.progress["stuck"] = lambda t: t
    rounds.run()
    assert rounds.kinds() == [("match", KEY)]
    world.progress["stuck"] = lambda t: START + 30
    load(world, 5, range(0), 2, insert_from=9_200_000, shard="stuck")
    rounds.run()
    assert [m for m in rounds.messages() if m == STAYS] == [STAYS]           # counted from 1 again


def test_an_inconclusive_pass_still_says_why_extra_rows_were_not_searched(monkeypatch: pytest.MonkeyPatch) -> None:
    """``extra_rows_not_checked`` (``verify_incomplete``) does not depend on the differences: a pass
    that records nothing still did, or could not do, the extra-row search. Before, a table whose
    passes kept ending inconclusive was never listed."""
    why = "id: a key that does not map back"

    def no_round_trip(mapping: Any, engine: str) -> Callable[[Any], Any]:
        def decode(key: Any) -> Any:
            raise target_rows.KeyRoundTripError(why)
        return decode

    monkeypatch.setattr(verify_mod.target_rows, "key_decoder", no_round_trip)
    world = World({**{f"s{i}": lag(1) for i in range(7)}, "stuck": lambda t: START + 30}, seed=6)
    world.patch(monkeypatch)
    world.baseline(range(1, 501))
    world.advance(60)
    load(world, 25, range(0), 2, insert_from=9_100_000, shard="stuck")
    world.canary_on = False             # with the canary on, nothing writes it: the wait ends unknown
    unknown = Round(world, monkeypatch, lagging=lambda: False).run()
    assert unknown.fields(INCONCLUSIVE) == {"table": KEY, "differences": 50}
    assert unknown.verifier.state()["extra_rows_not_checked"] == {KEY: why}
    rechecked = Round(world, monkeypatch, lagging=lambda: False, canary=False).run()
    assert rechecked.fields(INCONCLUSIVE)["shards_behind"] == ["stuck"]
    assert rechecked.verifier.state()["extra_rows_not_checked"] == {KEY: why}
    assert rechecked.recorded == []



# =========================================================================== checkpoint.applied_through


T0 = datetime(2026, 11, 12, 0, 40, tzinfo=timezone.utc)


def shard(shard_id: str, *, parents: tuple[str, ...] = (), arrival: Optional[int] = None,
          caught_up: Optional[int] = None, closed: bool = False) -> ShardProgress:
    return ShardProgress(shard_id, parents, sequence_number="1" if arrival is not None else None,
                         last_arrival_at=T0 + timedelta(seconds=arrival) if arrival is not None else None,
                         caught_up_at=T0 + timedelta(seconds=caught_up) if caught_up is not None else None,
                         closed=closed)


def progress_of(*shards: ShardProgress) -> dict[str, ShardProgress]:
    return {s.shard_id: s for s in shards}


def test_applied_through_is_the_earliest_position_of_the_open_shards() -> None:
    applied_through = checkpoint_mod.applied_through
    # A shard's position is the later of its last applied arrival and its last read at the tip.
    two = progress_of(shard("a", arrival=50, caught_up=30), shard("b", caught_up=40))
    assert applied_through(two) == T0 + timedelta(seconds=40)
    # Split: the closed parent was applied in full; its children carry what came after.
    split = progress_of(shard("p", arrival=10, closed=True), shard("c1", parents=("p",), arrival=70),
                        shard("c2", parents=("p",), caught_up=65), shard("x", arrival=90))
    assert applied_through(split) == T0 + timedelta(seconds=65)
    # Merge: two closed parents, one child.
    merge = progress_of(shard("p1", arrival=10, closed=True), shard("p2", arrival=20, closed=True),
                        shard("m", parents=("p1", "p2"), arrival=80, caught_up=85))
    assert applied_through(merge) == T0 + timedelta(seconds=85)
    assert checkpoint_mod.behind(split, T0 + timedelta(seconds=68)) == ["c2"]
    assert applied_through({}) is None


def test_closed_parent_without_listed_children_and_unread_child_are_unknown() -> None:
    """Right after a split the children may not be in the checkpoint yet (discover adds them
    within a minute), and a child is not read before its parent is done: the records written
    after the split may be anywhere, so nothing is known. A reset shard is the same."""
    applied_through = checkpoint_mod.applied_through
    no_children = progress_of(shard("p", arrival=10, closed=True), shard("x", arrival=90))
    assert applied_through(no_children) is None
    assert checkpoint_mod.behind(no_children, T0) == ["p"]
    unread_child = progress_of(shard("p", arrival=10), shard("c", parents=("p",)), shard("x", arrival=90))
    assert applied_through(unread_child) is None
    assert checkpoint_mod.behind(unread_child, T0 + timedelta(seconds=5)) == ["c"]
    reset = progress_of(shard("r"), shard("x", arrival=90))
    assert applied_through(reset) is None
    only_closed = progress_of(shard("p", arrival=10, closed=True), shard("c", parents=("p",), arrival=20,
                                                                         closed=True))
    assert applied_through(only_closed) is None                         # c has no children listed
