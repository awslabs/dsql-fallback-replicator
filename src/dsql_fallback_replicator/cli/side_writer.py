# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Applying records outside ``run``: ``admin checkpoint replay`` and ``admin dlq replay`` (8-7, 19-16).

Records go through the normal path (``build_batch`` and the ``Applier``), so last-writer-wins
decides as it does in ``run`` and a replay never overwrites a newer change. The batches are
detached: no checkpoint moves. The applier takes no lease, only checks the freeze, so this
works next to a running ``run`` (like ``admin resync``, design §12).

The transaction ledger is only updated for transactions it still tracks as unfinished:
replaying records of a transaction that completed and was cleaned up long ago must not open it
again (it would time out as ``incomplete``); under the batch's lock too, so a row gc deletes
meanwhile is not opened again (``ledger.send_open(open_missing=False)``, a batch without a
lease owner). Transactions above the large-transaction limit
count records without their ids, so a replay could count one twice; they are left alone.
"""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, replace
from typing import Any, Optional

from ..apply.applier import Applier, ApplyResult, RetryPolicy
from ..apply.batch import Batch, BufferedRecord, build_batch, detach
from ..apply.encoding import EncodePolicy
from ..apply.replication import load_catalogs
from ..config.model import ReplicatorConfig
from ..mapping.model import MappingSet
from ..meta import lease, schema
from ..meta.ledger import LARGE_TRANSACTION
from ..services import Services
from ..target.db import TargetDb
from ..target.pool import TargetPool, settings_for


@dataclass
class Totals:
    batches: int = 0
    rows: int = 0
    applied: int = 0
    lww_skipped: int = 0
    held: int = 0
    dead_letters: int = 0
    fragments: int = 0
    ledger_completed: int = 0
    ledger_skipped: int = 0         # deltas left out (untracked or large transactions)

    def add(self, result: ApplyResult) -> None:
        self.batches += 1
        self.rows += result.rows
        self.applied += result.winners
        self.lww_skipped += result.lww_skipped
        self.held += result.held
        self.dead_letters += result.dlq
        self.fragments += result.fragments
        self.ledger_completed += result.ledger_completed

    def as_json(self) -> dict[str, int]:
        return dict(self.__dict__)


@dataclass
class SideWriter:
    cfg: ReplicatorConfig
    db: TargetDb                    # a plain connection for reads
    mappings: MappingSet
    applier: Applier
    policy: EncodePolicy

    def batch(self, shard_id: str, entries: Sequence[BufferedRecord]) -> Batch:
        return build_batch(shard_id, entries, self.mappings, self.policy,
                           on_unknown_column=self.cfg.mapping.on_unknown_column)

    def apply(self, batch: Batch, totals: Totals) -> ApplyResult:
        """Detached, with the ledger limited to transactions still tracked as unfinished."""
        tracked = self._tracked(batch.ledger)
        totals.ledger_skipped += len(batch.ledger) - len(tracked)
        result = self.applier.apply(replace(detach(batch), ledger=tracked))
        totals.add(result)
        return result

    def _tracked(self, ledger: Any) -> dict[str, Any]:
        if not ledger:
            return {}
        ids = sorted(ledger)
        rows = self.db.fetchall(f"SELECT tx_id, total_records FROM {self.db.dialect.meta('tx_ledger')} "
                                f"WHERE status <> 'complete' AND tx_id IN ({', '.join(['%s'] * len(ids))})", ids)
        self.db.rollback()
        keep = {str(r[0]) for r in rows if int(r[1]) <= LARGE_TRANSACTION}
        return {tx: delta for tx, delta in ledger.items() if tx in keep}


@contextmanager
def side_writer(cfg: ReplicatorConfig, services: Services) -> Iterator[SideWriter]:
    db = services.open_target(cfg)
    pool: Optional[TargetPool] = None
    try:
        schema.require_current(db)
        # The applier refuses a frozen target at commit; say so before the trigger guard does: on a
        # MySQL target rollback re-created the triggers, and the guard says to run init and start
        # run again, which is the very thing not to do there (D95).
        state = lease.read_state(db)
        db.rollback()
        if state.frozen_at is not None:
            raise lease.frozen_error(state)
        mappings = load_catalogs(cfg, db).mappings       # refuses triggers that would fire (D35)
        pool = TargetPool(lambda: services.open_target(cfg),
                          settings_for(cfg.target.engine, cfg.policy.zero_date), size=2)
        applier = Applier(pool, None, lambda: mappings,
                          retry=RetryPolicy(cfg.retry.base_seconds, cfg.retry.cap_seconds, cfg.retry.max_retries),
                          dlq_threshold=None,     # a run safety stop; these commands report dead letters
                          hold_timeout_seconds=cfg.policy.hold_timeout_seconds,
                          kill_point=services.kill_point)
        yield SideWriter(cfg, db, mappings, applier,
                         EncodePolicy.of(cfg.policy))
    finally:
        if pool is not None:
            pool.close()
        db.close()
