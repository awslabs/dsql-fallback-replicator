# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The rare admin commands that change data preview first and ask for a word (D14, D35, H22).

``admin dlq purge``, ``admin dlq replay``, ``admin transactions ack`` and ``admin state reset``,
``drop`` and ``unfreeze``: in a terminal they show what they would do and go on only when
``yes`` is typed; without one they show it with ``dry run: nothing changed``, name the same
command with ``--yes`` and exit 2; ``--yes`` asks nothing, as scripts use them. ``transactions
ack`` had no preview at all, and ``dlq replay`` replayed at once.
"""

from __future__ import annotations

import io
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Iterator, Optional

import pytest

from dsql_fallback_replicator import activity
from dsql_fallback_replicator.cli import admin_dlq, admin_mapping, admin_meta, ledger_cmd
from dsql_fallback_replicator.cli.output import NO_TERMINAL, cells, copy_marker
from dsql_fallback_replicator.cli.side_writer import Totals
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.meta.ledger import LedgerRow

from .runnable_checks import problems, rendered_problems
from .test_frozen_target import NOW, Target, config, lease
from .test_prompt import Terminal
from .test_state_drop import Dsql, Meta
from .test_state_drop import config as drop_config
from .test_unfreeze import FROZEN
from .test_unfreeze import Db as LogDb

# Without a terminal (or with --json) they preview and exit 2: they exited 0 (S5), which SSM showed
# as Success (the benchmark review of 2026-12-09, rank 10). A word not typed stays 0.
PREVIEWED = ExitCode.CONFIG_ERROR


def terminal(typed: str) -> tuple[Terminal, Terminal]:
    """A keyboard that types ``typed`` and the screen it answers on."""
    return Terminal(typed), Terminal()


def pipe() -> tuple[io.StringIO, io.StringIO]:
    """< /dev/null, | tee: not a terminal."""
    return io.StringIO(""), io.StringIO()


@pytest.fixture(autouse=True)
def _notes(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    notes: list[str] = []
    monkeypatch.setattr(activity, "note", notes.append)
    monkeypatch.delenv("DFR_NO_PROMPT", raising=False)
    return notes


def _checked(text: str, *, verdict: str, with_yes: str) -> None:
    """A preview without a terminal: line 1 the dry run and why (the 2026-12-18 skeleton), the
    verdict under it, next: the command with --yes."""
    assert text.startswith(f"{NO_TERMINAL}\n"), text
    assert " ".join(text.split("\n", 1)[1].split()).startswith(" ".join(verdict.split())), text
    assert f"\n    {with_yes}" in text or text.endswith(f"\n    {with_yes}\n"), text
    assert "Type yes" not in text
    assert rendered_problems(text) == [], text

def cancelled(got: str, word: str, again: str) -> str:
    """The end of a screen whose question did not get its word (the 2026-12-18 skeleton): what it
    got, then the same command to run again."""
    return (f"cancelled: nothing changed ({got}, not {word})\n\n"
            f"next: [host] to go ahead after all, run it again:\n    {again}\n")


def got(typed: str) -> str:
    """What a cancel says it got for ``typed``."""
    line = typed.rstrip("\n")
    return "got no answer" if not typed else "got an empty line" if not line else f'got "{line}"'



# --------------------------------------------------------------------------- dlq purge


class PurgeDb:
    """_dfr_meta.dlq in memory: (id, status[, table_key, ts_ns]) rows; what the purge reads, locks
    and deletes, and the purge record it writes into status_cache (``meta/dlq_purge``) in the
    same transaction: ``committed`` is what a commit left, ``fail_record`` makes the record's
    write fail."""

    def __init__(self, rows: list[tuple[Any, ...]], *, fail_record: bool = False) -> None:
        self.rows = [tuple(r) + (None,) * (4 - len(r)) for r in rows]
        self.dialect = SimpleNamespace(is_mysql=True, meta=lambda n: f"`_dfr_meta`.`{n}`", now="UTC_TIMESTAMP(6)")
        self.deleted: list[int] = []
        self.cache: dict[str, str] = {}
        self.fail_record = fail_record
        self.committed: Optional[tuple[list[tuple[Any, ...]], dict[str, str]]] = None
        self._before = (list(self.rows), dict(self.cache))

    def _matching(self, sql: str, params: Any) -> list[tuple[Any, ...]]:
        if "WHERE id IN" in sql:
            return [r for r in self.rows if r[0] in params]
        if "status = 'replayed'" in sql:
            return [r for r in self.rows if r[1] == "replayed"]
        return list(self.rows)

    def fetchall(self, sql: str, params: Any = ()) -> list[tuple[Any, ...]]:
        if sql.startswith("SELECT id, status, table_key, ts_ns FROM"):
            return self._matching(sql, params)
        assert sql.startswith("SELECT id, status, table_key FROM"), sql
        return [r[:3] for r in self._matching(sql, params)]

    def fetchone(self, sql: str, params: Any = ()) -> Optional[tuple[Any, ...]]:
        if "catalog_cache" in sql:
            return None                      # no stored catalogs: the record says "*"
        if sql == "SELECT UTC_TIMESTAMP(6)":
            return (NOW.replace(tzinfo=None),)
        assert "status_cache" in sql and params == ("dlq_purges",), sql
        value = self.cache.get("dlq_purges")
        return (value,) if value is not None else None

    def execute(self, sql: str, params: Any = ()) -> int:
        if "status_cache" in sql:
            if self.fail_record:
                raise RuntimeError("the record could not be written")
            if "'{}'" in sql:
                self.cache.setdefault(params[0], "{}")
            else:
                self.cache[params[0]] = params[1]
            return 1
        assert sql.startswith("DELETE FROM"), sql
        self.deleted += list(params)
        self.rows = [r for r in self.rows if r[0] not in params]
        return len(params)

    def commit(self) -> None:
        self.committed = (list(self.rows), dict(self.cache))
        self._before = self.committed

    def rollback(self) -> None:
        self.rows, self.cache = list(self._before[0]), dict(self._before[1])

    def close(self) -> None:
        pass


def purge(monkeypatch: pytest.MonkeyPatch, db: PurgeDb, ends: tuple[Any, Any], *, yes: bool = False,
          frozen: bool = False, **choice: Any) -> tuple[int, str]:
    monkeypatch.setattr(admin_dlq.schema, "require_current", lambda db: None)
    monkeypatch.setattr(admin_dlq.lease, "read_state", lambda db, **_: lease(frozen=frozen))
    stdin, out = ends
    options = {"ids": [], "purge_all": False, "replayed": False, **choice}
    services = SimpleNamespace(open_target=lambda cfg, admin=False: db)
    code = admin_dlq.run_purge(config(), services,  # type: ignore[arg-type]
                               yes=yes, out=out, stdin=stdin, **options)
    return code, out.getvalue()


REPLAYED = [(3, "replayed"), (4, "replayed"), (5, "replayed")]


def test_dlq_purge_in_a_terminal_deletes_once_purge_is_typed(monkeypatch: pytest.MonkeyPatch) -> None:
    """Its word is purge (batch B's D18), replayed-only purges too; a replayed one records nothing."""
    db = PurgeDb(REPLAYED)
    code, text = purge(monkeypatch, db, terminal("purge\n"), replayed=True)
    assert code == ExitCode.OK and db.deleted == [3, 4, 5]
    assert text == ("dlq purge would delete 3 replayed dead letters (ids 3 to 5)\n"
                    "\n"
                    "Type purge to delete them (Enter cancels): done: 3 dead letters deleted (3 replayed, none "
                    "pending)\n")
    assert db.committed is not None and db.committed[1] == {}           # no purge record


@pytest.mark.parametrize("typed", ["yes\n", "no\n", "y\n", "\n", ""])
def test_dlq_purge_in_a_terminal_changes_nothing_without_the_word(monkeypatch: pytest.MonkeyPatch, typed: str,
                                                                 _notes: list[str]) -> None:
    db = PurgeDb(REPLAYED)
    code, text = purge(monkeypatch, db, terminal(typed), replayed=True)
    assert code == ExitCode.OK and db.deleted == [] and len(db.rows) == 3
    assert text.endswith(cancelled(got(typed), "purge", "dfr admin dlq purge --replayed"))
    assert _notes == ["declined at the prompt"]


def test_dlq_purge_without_a_terminal_previews_and_names_the_command_with_yes(monkeypatch: pytest.MonkeyPatch) -> None:
    db = PurgeDb(REPLAYED)
    code, text = purge(monkeypatch, db, pipe(), replayed=True)
    assert code == PREVIEWED and db.deleted == []
    assert text == (f"{NO_TERMINAL}\n"
                    "dlq purge would delete 3 replayed dead letters (ids 3 to 5)\n"
                    "\n"
                    "next: [host] delete them:\n"                     # the offer alone: a dry run (G06)
                    "    dfr admin dlq purge --replayed --yes\n")
    _checked(text, verdict="dlq purge would delete 3", with_yes="dfr admin dlq purge --replayed --yes")


def test_dlq_purge_with_yes_asks_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    db = PurgeDb(REPLAYED)
    code, text = purge(monkeypatch, db, terminal(""), yes=True, replayed=True)
    assert code == ExitCode.OK and db.deleted == [3, 4, 5]
    assert text == "done: 3 dead letters deleted (3 replayed, none pending)\n"


def test_a_pending_dead_letter_in_a_purge_needs_a_look_with_its_replay(monkeypatch: pytest.MonkeyPatch) -> None:
    """A pending dead letter is a change the target never got: the preview says so, with the
    replay that applies it first (or, frozen, the list that has each record)."""
    db = PurgeDb([(3, "replayed"), (8, "pending")])
    code, text = purge(monkeypatch, db, pipe(), purge_all=True)
    assert code == PREVIEWED and db.deleted == []
    assert text.splitlines()[:7] == [
        NO_TERMINAL,
        "dlq purge would delete 2 dead letters (ids 3, 8): 1 pending, 1 replayed",
        "  ! pending  1 pending (id 8): changes the target never got; once older than",
        "             the Kinesis retention, the only copy; after the purge, a",
        "             rollback reads every table as not verified until it is verified",
        "             again or reloaded",
        "             → replay them first:"]
    # The replay to run first is a person's command (S4); the purge's own, in next:, is confirmed.
    assert "    dfr admin dlq replay --id 8\n" in text and "    dfr admin dlq purge --all --yes\n" in text
    assert rendered_problems(text, tolerate=()) == []
    _, frozen = purge(monkeypatch, PurgeDb([(8, "pending")]), pipe(), frozen=True, ids=[8])
    assert "→ a frozen target refuses replays: review them first:\n    dfr admin dlq --json --raw\n" in frozen
    assert "dfr admin dlq purge --id 8 --yes" in frozen and "replay" not in frozen.split("→")[1].split("\n")[1]


def test_a_purge_by_id_sends_only_its_own_pending_ones_to_replay(monkeypatch: pytest.MonkeyPatch) -> None:
    """More than five pending: --all would replay (with --yes, at once) dead letters this purge
    does not touch; the ids typed are replayed instead. A purge --all replays --all."""
    rows = [(i, "pending") for i in range(20, 27)] + [(30, "pending")]
    ids = [i for i in range(20, 27)]
    _, text = purge(monkeypatch, PurgeDb(rows), pipe(), ids=ids)
    joined = " ".join(text.replace(" \\\n", " ").split())
    # The replay is the last command of its block (between copy markers: wrapped, it is 2 lines),
    # right before the purge's next: (R-A).
    to_here = copy_marker(None, indent=2).strip()
    assert "dfr admin dlq replay " + " ".join(f"--id {i}" for i in ids) + f" {to_here} next:" in joined, text
    assert "replay --all" not in joined and rendered_problems(text, tolerate=()) == []
    _, text = purge(monkeypatch, PurgeDb(rows), pipe(), purge_all=True)
    assert "    dfr admin dlq replay --all\n" in text


def test_nothing_to_purge_asks_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    code, text = purge(monkeypatch, PurgeDb([]), terminal("yes\n"), replayed=True)
    assert (code, text) == (ExitCode.OK, "nothing to do: no dead letter matches\n")


# --------------------------------------------------------------------------- dlq replay


@dataclass(frozen=True)
class Batch:
    entries: Any
    writes: tuple[Any, ...] = ()


@dataclass
class Replay:
    """The side writer: pending dead letters, and what was applied."""

    pending: list[admin_dlq.Letter]
    applied: list[int] = field(default_factory=list)


def _letter(id_: int) -> admin_dlq.Letter:
    # Received 4 minutes before now, not before the import: the screen counts from the clock.
    received = datetime.now(timezone.utc) - timedelta(minutes=4)
    return admin_dlq.Letter(id_, "shard-0", "49", "shop.orders", str(id_), None, "{}", "permanent", "3819",
                            "check constraint", 1, received, "pending", None)


def replay(monkeypatch: pytest.MonkeyPatch, state: Replay, ends: tuple[Any, Any], *, yes: bool = False,
           as_json: bool = False, **choice: Any) -> tuple[int, str]:
    class Writer:
        db = SimpleNamespace(fetchone=lambda sql, params=(): (99,), rollback=lambda: None,
                             dialect=SimpleNamespace(meta=lambda n: n))

        def batch(self, shard: str, entries: Any) -> Any:
            return Batch(entries)

        def apply(self, batch: Any, totals: Totals) -> None:
            state.applied.append(len(state.applied))
            totals.applied += 1

    @contextmanager
    def side_writer(cfg: Any, services: Any) -> Iterator[Writer]:
        yield Writer()

    def letters(db: Any, *, status: str = "pending", table: Any = None, ids: Any = (), limit: Any = None) -> Any:
        return [x for x in state.pending if not ids or x.id in ids]

    monkeypatch.setattr(admin_dlq, "side_writer", side_writer)
    monkeypatch.setattr(admin_dlq, "letters", letters)
    monkeypatch.setattr(admin_dlq, "table_names", lambda cfg, db: admin_dlq.Names({"shop.orders": "app.orders"},
                                                                                  {"shop.orders": ("id",)}))
    stdin, out = ends
    options = {"ids": [], "replay_all": False, **choice}
    code = admin_dlq.run_replay(config(), SimpleNamespace(), yes=yes, out=out, stdin=stdin,  # type: ignore[arg-type]
                                as_json=as_json, **options)
    return code, out.getvalue()


def test_dlq_replay_in_a_terminal_replays_once_yes_is_typed(monkeypatch: pytest.MonkeyPatch) -> None:
    state = Replay([_letter(12), _letter(13)])
    code, text = replay(monkeypatch, state, terminal("yes\n"), replay_all=True)
    assert code == ExitCode.OK and len(state.applied) == 2
    lines = text.splitlines()
    assert lines[:2] == ["dlq replay would apply 2 pending dead letters again (ids 12, 13);",
                         "if a row changed again since, the newer change is kept"]
    assert lines[2].startswith("  #12  app.orders  id=12  · received 4m") and lines[3].startswith("  #13  ")
    assert "Type yes to replay them (Enter cancels): done: 2 applied · 0 still failing\n" in text


@pytest.mark.parametrize("typed", ["no\n", "\n", ""])
def test_dlq_replay_in_a_terminal_changes_nothing_without_the_word(monkeypatch: pytest.MonkeyPatch,
                                                                  typed: str) -> None:
    state = Replay([_letter(12)])
    code, text = replay(monkeypatch, state, terminal(typed), ids=[12])
    assert code == ExitCode.OK and state.applied == []
    assert "Type yes to replay it (Enter cancels): " in text
    assert text.endswith(cancelled(got(typed), "yes", "dfr admin dlq replay --id 12"))


def test_dlq_replay_without_a_terminal_previews_and_names_the_command_with_yes(monkeypatch: pytest.MonkeyPatch) -> None:
    """It replayed at once: the scripts that relied on that get the --yes command to run."""
    state = Replay([_letter(12)])
    code, text = replay(monkeypatch, state, pipe(), table="app.orders")
    assert code == PREVIEWED and state.applied == []
    _checked(text, verdict="dlq replay would apply 1 pending dead letter again (id 12)",
             with_yes="dfr admin dlq replay --table app.orders --yes")
    # --json without --yes: the preview as a document, never a question.
    import json

    code, text = replay(monkeypatch, state, terminal("yes\n"), as_json=True, ids=[12])
    document = json.loads(text)
    assert code == PREVIEWED and state.applied == [] and document["data"]["would_replay"] == [12]
    assert document["verdict"].startswith("dry run: nothing changed; dlq replay would apply 1")
    assert document["next"]["commands"] == [{"text": "dfr admin dlq replay --id 12 --yes", "where": "host",
                                             "confirmed": True}]                 # on purpose (S4)


def test_dlq_replay_preview_names_the_ids_that_are_not_pending(monkeypatch: pytest.MonkeyPatch) -> None:
    state = Replay([_letter(12)])
    code, text = replay(monkeypatch, state, pipe(), ids=[12, 99])
    assert code == PREVIEWED and state.applied == []
    assert "  not pending (already replayed, or no such id): 99\n" in text
    assert "    dfr admin dlq replay --id 12 --id 99 --yes\n" in text


def test_dlq_replay_with_yes_asks_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    state = Replay([_letter(12)])
    code, text = replay(monkeypatch, state, terminal(""), yes=True, replay_all=True)
    assert code == ExitCode.OK and len(state.applied) == 1
    assert text.startswith("done: 1 applied")
    code, text = replay(monkeypatch, Replay([]), terminal("yes\n"), replay_all=True)
    assert text == "nothing to do: no pending dead letters\n"          # nothing to ask about


def test_the_dlq_previews_take_the_color_decision(monkeypatch: pytest.MonkeyPatch) -> None:
    """purge and replay paint their previews as every other screen (R-A 2, R-C, R-D 2): the ! item
    yellow on each line of its row (decision C of 2026-12-20), next: bold cyan, the commands bold;
    the plain text is the same (the review of 2026-12-08, F1, F2)."""
    from dsql_fallback_replicator.cli.output import plain

    screens = {}
    for color in (False, True):
        _, purged = purge(monkeypatch, PurgeDb([(3, "replayed"), (8, "pending")]), pipe(), purge_all=True,
                          color=color)
        _, replayed = replay(monkeypatch, Replay([_letter(12)]), pipe(), replay_all=True, color=color)
        screens[color] = (purged, replayed)
    commands = ("dfr admin dlq purge --all --yes", "dfr admin dlq replay --all --yes")
    for text, colored, command in zip(screens[False], screens[True], commands):
        assert "\x1b" not in text and f"\n    {command}\n" in text, text
        assert "\x1b[1;36mnext:\x1b[0m" in colored and f"    \x1b[1m{command}\x1b[0m\n" in colored, colored
        assert plain(colored) == text
    purged = screens[True][0]
    assert "  \x1b[33m! pending  1 pending (id 8)" in purged and "    \x1b[1mdfr admin dlq replay --id 8\x1b[0m" in purged, purged
    # Its row's further lines yellow too, the remedy under it as it was.
    row = purged.split("\n")[2:6]
    assert all(line.lstrip(" ").startswith("\x1b[33m") and line.endswith("\x1b[0m") for line in row), row
    assert "→ replay them first:" in purged and "\x1b[33m           →" not in purged


# --------------------------------------------------------------------------- transactions ack


def _tx(tx_id: str, tables: tuple[str, ...] = ("app.orders",)) -> LedgerRow:
    first = NOW - timedelta(hours=2)
    return LedgerRow(tx_id, 3, 2, tables, first, first, first, "incomplete")


def ack(monkeypatch: pytest.MonkeyPatch, rows: list[LedgerRow], ends: tuple[Any, Any], *, yes: bool = False,
        **choice: Any) -> tuple[int, str, list[Any]]:
    acked: list[Any] = []

    def do_ack(db: Any, tx_ids: Any) -> int:
        acked.append(tx_ids)
        return len(tx_ids) if tx_ids is not None else len(rows)

    monkeypatch.setattr(ledger_cmd.schema, "require_current", lambda db: None)
    monkeypatch.setattr(ledger_cmd.ledger, "show", lambda db, statuses, limit: list(rows))
    monkeypatch.setattr(ledger_cmd.ledger, "ack", do_ack)
    db = SimpleNamespace(rollback=lambda: None, commit=lambda: None, close=lambda: None)
    stdin, out = ends
    options = {"tx_ids": [], "ack_all": False, **choice}
    code = ledger_cmd.run_ledger_ack(config(), SimpleNamespace(open_target=lambda cfg: db),  # type: ignore[arg-type]
                                     yes=yes, out=out, stdin=stdin, **options)
    return code, out.getvalue(), acked


def test_transactions_ack_previews_the_missing_records_and_their_replays(monkeypatch: pytest.MonkeyPatch) -> None:
    """A preview at last: ack hides from status records that never arrived."""
    code, text, acked = ack(monkeypatch, [_tx("tx-1"), _tx("tx-2", ("app.lines",))], pipe(), ack_all=True)
    assert code == PREVIEWED and acked == []
    since = (NOW - timedelta(hours=2, minutes=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
    assert text.splitlines()[:3] == [
        NO_TERMINAL,
        "transactions ack would acknowledge 2 incomplete transactions",
        "  ! missing  2 records of these transactions never arrived; acknowledged,"]
    # The first table's replay on the screen (one step: the 2026-12-18 skeleton); every table's
    # in the full rendering.
    # --since keeps its value on its line (runnable._VALUED): the break comes before the option.
    assert f"    dfr admin checkpoint replay --table app.lines \\\n      --since {since}\n" in text
    assert "--table app.orders" not in text
    assert "  tx-1  2 of 3 records · first arrived " in text
    # Each row fits 76 columns: its tables on a line of their own, as admin transactions lists them (S27).
    assert "        tables: app.lines\n" in text and "        tables: app.orders\n" in text
    assert rendered_problems(text, strict_width=True, tolerate=()) == []
    _checked(text, verdict="transactions ack would acknowledge 2", with_yes="dfr admin transactions ack --all --yes")


def test_the_transactions_ack_preview_wraps_long_rows_within_76_columns(monkeypatch: pytest.MonkeyPatch) -> None:
    """A long transaction id and many tables: the row wraps under its text, the tables under theirs."""
    tables = tuple(f"app.table_with_a_long_name_{n}" for n in range(4))
    rows = [_tx("0123456789abcdef0123456789abcdef", tables), _tx("tx-2")]
    code, text, acked = ack(monkeypatch, rows, pipe(), ack_all=True)
    assert code == PREVIEWED and acked == []
    assert rendered_problems(text, strict_width=True, tolerate=()) == []
    assert "  0123456789abcdef0123456789abcdef  2 of 3 records · first arrived" in text
    assert "  tx-2                              2 of 3 records · first arrived" in text


def test_transactions_ack_in_a_terminal_acknowledges_the_ones_shown(monkeypatch: pytest.MonkeyPatch) -> None:
    rows = [_tx("tx-1"), _tx("tx-2")]
    code, text, acked = ack(monkeypatch, rows, terminal("yes\n"), tx_ids=["tx-1"])
    assert code == ExitCode.OK and acked == [["tx-1"]]
    assert "Type yes to acknowledge it (Enter cancels): done: 1 incomplete transaction acknowledged\n" in text
    code, text, acked = ack(monkeypatch, rows, terminal("ok\n"), tx_ids=["tx-1"])
    assert code == ExitCode.OK and acked == []
    assert text.endswith(cancelled('got "ok"', "yes", "dfr admin transactions ack --tx tx-1"))
    code, text, acked = ack(monkeypatch, rows, terminal(""), yes=True, ack_all=True)
    assert code == ExitCode.OK and acked == [None] and text == "done: 2 incomplete transactions acknowledged\n"
    code, text, acked = ack(monkeypatch, rows, pipe(), tx_ids=["nope"])
    assert acked == [] and text == "nothing to do: no such incomplete transaction\n"


# --------------------------------------------------------------------------- state reset


@pytest.fixture
def reset(monkeypatch: pytest.MonkeyPatch) -> Any:
    def run(ends: tuple[Any, Any], *, yes: bool = False, running: bool = False,
            states: Optional[list[Any]] = None) -> tuple[Any, str, list[str]]:
        from .test_frozen_target import FakeDb

        target = Target(states=states or [lease(running=running)])
        monkeypatch.setattr(admin_meta.schema, "require_current", lambda db: None)
        monkeypatch.setattr(admin_meta.lease, "read_state", target.read_state)
        monkeypatch.setattr(admin_meta.lease, "queue_ahead_of_batches", lambda db: None)
        monkeypatch.setattr(admin_meta.dlq, "pending_count", lambda db: 2)
        monkeypatch.setattr(admin_meta.hold, "count", lambda db: (0, None))
        monkeypatch.setattr(admin_meta.ledger, "counts", lambda db: {"incomplete": 1})
        monkeypatch.setattr(admin_meta.checkpoint, "load_progress", lambda db: {"s1": None, "s2": None})
        stdin, out = ends
        services = SimpleNamespace(open_target=lambda cfg, admin=False: FakeDb(target))
        try:
            code: Any = admin_meta.run_reset(config(), services,  # type: ignore[arg-type]
                                             yes=yes, out=out, stdin=stdin)
        except Exception as err:  # noqa: BLE001 - the refusal is the result
            code = err
        return code, out.getvalue(), [s for s in target.sql if s.startswith("TRUNCATE")]
    return run


RESET_PREVIEW = [
    "  deleted for good: 2 pending dead letters, 0 held records, 1 incomplete",
    "    transaction: changes the target never got, kept nowhere else",
    "  forgotten: the position of 2 shards, every row's last-writer-wins",
    "    watermark, the cached catalogs and the verification record; the next",
    "    init is a first init (--confirm-migration-complete and the baseline",
    "    check)",
    "  kept: saved trigger definitions, the rollback log"]


def test_state_reset_without_a_terminal_previews_what_it_empties(reset: Any) -> None:
    code, text, truncated = reset(pipe())
    assert code == PREVIEWED and truncated == []
    assert text.splitlines() == [NO_TERMINAL, "admin state reset would empty the replication state",
                                 *RESET_PREVIEW, "", "next: [host] empty it:",
                                 "    dfr admin state reset --yes"]
    assert rendered_problems(text, strict_width=True, tolerate=()) == []


def test_state_reset_in_a_terminal_empties_once_yes_is_typed(reset: Any) -> None:
    code, text, truncated = reset(terminal("yes\n"))
    assert code == ExitCode.OK and truncated
    assert text.splitlines()[:8] == ["admin state reset would empty the replication state", *RESET_PREVIEW]
    assert "Type yes to empty it (Enter cancels): done: the replication state is empty\n" in text
    code, text, truncated = reset(terminal("yes please\n"))
    assert code == ExitCode.OK and truncated == []
    assert text.endswith(cancelled('got "yes please"', "yes", "dfr admin state reset"))
    code, text, truncated = reset(terminal(""), yes=True)
    assert code == ExitCode.OK and truncated and text.startswith("done: the replication state is empty\n")


def test_state_reset_refuses_while_replication_is_on_before_any_preview(reset: Any) -> None:
    refused, text, truncated = reset(terminal("yes\n"), running=True)
    assert "refused: replication is on" in refused.what and text == "" and truncated == []


@pytest.mark.parametrize(("after", "refusal"), [(lease(running=True), "refused: replication is on"),
                                                (lease(frozen=True), "the freeze changed while you were asked")])
def test_state_reset_refuses_when_replication_started_or_a_rollback_froze_it_while_asked(reset: Any, after: Any,
                                                                                        refusal: str) -> None:
    """The lease is read again after yes: a terminal can wait at the question for minutes."""
    refused, text, truncated = reset(terminal("yes\n"), states=[lease(), after])
    assert refusal in refused.what and truncated == [] and "Type yes to empty it (Enter cancels): " in text


# --------------------------------------------------------------------------- state drop


@pytest.fixture
def drop(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Any:
    from .test_state_drop import _drop

    def run(meta: Meta, dsql: Dsql, ends: tuple[Any, Any], *, states: Optional[list[Any]] = None,
            **flags: Any) -> tuple[Any, str, list[str]]:
        stdin, out = ends
        return _drop(monkeypatch, meta, dsql, drop_config(), out=out, stdin=stdin, states=states,
                     state_dir=tmp_path, **flags)
    return run


def test_state_drop_in_a_terminal_drops_everything_it_listed_once_yes_is_typed(drop: Any) -> None:
    """yes confirms what the preview listed: the freeze record and the unrestored definitions
    with _dfr_meta, as the command it names with --drop-freeze --force would."""
    from .test_state_drop import AUDIT, NOW as DROP_NOW, SavedTrigger

    meta = Meta(frozen=True, saved=[SavedTrigger("app.orders_audit", "app.orders", AUDIT, "", DROP_NOW, None)])
    dsql = Dsql()
    code, text, statements = drop(meta, dsql, terminal("yes\n"), yes=False)
    assert code == ExitCode.OK and statements == ["DROP DATABASE `_dfr_meta`"] and "dfr" not in dsql.schemas
    assert text.startswith(admin_meta.DROP_FROZEN_WARNING + "\nadmin state drop would drop _dfr_meta and the DSQL "
                           "canary\n")
    assert "Type yes to drop all of it (Enter cancels): " in text
    # Line 1 what went (the 2026-12-18 skeleton); what went with _dfr_meta, in its longer form when
    # it fits, else the record's.
    assert text.endswith("Type yes to drop all of it (Enter cancels): done: _dfr_meta and the DSQL canary dropped\n")


@pytest.mark.parametrize("typed", ["no\n", "\n", ""])
def test_state_drop_in_a_terminal_changes_nothing_without_the_word(drop: Any, typed: str) -> None:
    meta, dsql = Meta(), Dsql()
    code, text, statements = drop(meta, dsql, terminal(typed), yes=False)
    assert code == ExitCode.OK and statements == [] and dsql.sql == [] and meta.exists
    assert "Type yes to drop them (Enter cancels): " in text
    assert text.endswith(cancelled(got(typed), "yes", "dfr admin state drop"))


def test_state_drop_refuses_when_replication_started_while_asked(drop: Any) -> None:
    """As reset: the lease is read again after yes, here the replicator holds it by then."""
    meta, dsql = Meta(), Dsql()
    refused, text, statements = drop(meta, dsql, terminal("yes\n"), yes=False,
                                     states=[lease(), lease(running=True)])
    assert "refused: replication is on" in refused.what and statements == [] and dsql.sql == [] and meta.exists
    assert "Type yes to drop them (Enter cancels): " in text


def test_state_drop_without_a_terminal_previews_and_names_the_command_with_every_flag(drop: Any) -> None:
    from .test_state_drop import AUDIT, NOW as DROP_NOW, SavedTrigger

    meta = Meta(saved=[SavedTrigger("app.orders_audit", "app.orders", AUDIT, "", DROP_NOW, None)])
    code, text, statements = drop(meta, Dsql(), pipe(), yes=False)
    assert code == PREVIEWED and statements == [] and meta.exists
    _checked(text, verdict="admin state drop would drop _dfr_meta and the DSQL canary",
             with_yes="dfr admin state drop --yes --force")
    # --yes asks nothing and refuses as before: the definitions need --force.
    refused, text, statements = drop(meta, Dsql(), terminal("yes\n"), yes=True)
    assert refused.what.startswith("1 saved trigger definition was never restored") and statements == []


# --------------------------------------------------------------------------- state unfreeze


def unfreeze(monkeypatch: pytest.MonkeyPatch, ends: tuple[Any, Any], *, yes: bool = False,
             reason: Optional[str] = None) -> tuple[int, str, LogDb]:
    db = LogDb()
    monkeypatch.setattr(admin_meta.schema, "require_current", lambda db: None)
    monkeypatch.setattr(admin_meta.lease, "read_state", lambda db, **_: FROZEN)
    monkeypatch.setattr(admin_meta.lease, "unfreeze", lambda db, record: (record(FROZEN), FROZEN)[1])
    monkeypatch.setenv("DFR_BY", "ssm-user")
    services = SimpleNamespace(open_target=lambda cfg, admin=False: db, identity=SimpleNamespace(owner_id="i-0abc:1:2"))
    stdin, out = ends
    code = admin_meta.run_unfreeze(config(), services, yes=yes, out=out, reason=reason,  # type: ignore[arg-type]
                                   stdin=stdin)
    return code, out.getvalue(), db


def test_state_unfreeze_in_a_terminal_asks_yes_then_the_reason(monkeypatch: pytest.MonkeyPatch) -> None:
    import json

    code, text, db = unfreeze(monkeypatch, terminal("yes\n\nDSQL is back\n"))
    assert code == ExitCode.OK and [r["kind"] for r in db.rows] == ["unfreeze"]
    assert json.loads(db.rows[0]["report_json"])["reason"] == "DSQL is back"
    # The target named (qw11 of the 2026-12-09 CLI benchmark): its id, Region and account.
    assert text.startswith(admin_meta.UNFREEZE_WARNING + "\nadmin state unfreeze would lift the freeze on db\n"
                           "(ap-northeast-2, account 111122223333): replication could start again\n  frozen at ")
    # The question one line (conventions §4): the target is named on the preview's line above it.
    assert "\nType yes to lift the freeze (Enter cancels): " in text
    # Who froze it as a person reads it, not the lease's owner id; "reason:" says what the
    # parenthesis left to guess (the 2026-12-07 output review, finding F24).
    assert "  frozen at 2026-12-03 10:00 UTC by dba on i-0abc; reason: DSQL incident\n    INC-1\n" in text
    assert "i-0abc:1:2" not in text
    # An empty reason is asked again (ask_line), then the recipe back to DSQL.
    assert text.count(f"{admin_meta.REASON_QUESTION}: ") == 2
    # The result's screen is unfreeze_report's (the way back to DSQL; test_unfreeze pins it).
    assert f"{admin_meta.REASON_QUESTION}: done: unfrozen; replication may resume only after a resync from " \
           "DSQL\n" in text


def test_state_unfreeze_in_a_terminal_changes_nothing_without_the_word_or_a_reason(
        monkeypatch: pytest.MonkeyPatch, _notes: list[str]) -> None:
    code, text, db = unfreeze(monkeypatch, terminal("no\n"))
    assert code == ExitCode.OK and db.rows == [] and text.endswith(cancelled('got "no"', "yes",
                                                                             "dfr admin state unfreeze"))
    code, text, db = unfreeze(monkeypatch, terminal("yes\n\n\n\n"))
    assert code == ExitCode.OK and db.rows == []
    assert text.endswith(cancelled("got an empty line", "a reason", "dfr admin state unfreeze"))
    assert _notes == ["declined at the prompt", "declined at the prompt"]
    # A reason given with --reason is not asked again.
    code, text, db = unfreeze(monkeypatch, terminal("yes\n"), reason="DSQL is back")
    assert code == ExitCode.OK and len(db.rows) == 1 and admin_meta.REASON_QUESTION not in text


def test_state_unfreeze_without_a_terminal_names_the_command_with_yes_and_a_reason(
        monkeypatch: pytest.MonkeyPatch) -> None:
    code, text, db = unfreeze(monkeypatch, pipe())
    assert code == PREVIEWED and db.rows == []
    preview = text.removeprefix(admin_meta.UNFREEZE_WARNING + "\n")
    _checked(preview, verdict="admin state unfreeze would lift the freeze",
             with_yes='dfr admin state unfreeze --yes --reason "<why you unfreeze>"')
    _, text, _ = unfreeze(monkeypatch, pipe(), reason="DSQL is back")
    assert "    dfr admin state unfreeze --yes --reason 'DSQL is back'\n" in text \
        or '    dfr admin state unfreeze --yes --reason "DSQL is back"\n' in text
    code, text, db = unfreeze(monkeypatch, terminal(""), yes=True, reason="DSQL is back")
    assert code == ExitCode.OK and len(db.rows) == 1 and "Type yes" not in text


# --------------------------------------------------------------------------- every --yes command runs as printed


def test_the_commands_the_previews_name_run_as_printed() -> None:
    """The --yes command of every preview, as each builds it: parses, has --yes (and unfreeze
    --reason), one of its choices, and no placeholder but the reason's."""
    names = admin_dlq.Names({"shop.orders": "app.orders"}, {"shop.orders": ("id",)})
    asks = [admin_dlq.replay_preview([_letter(12)], names, selection=sel, now=NOW)[1]
            for sel in (("--id", "12"), ("--table", "app.orders"), ("--all",))]
    asks += [admin_dlq.purge_preview([(3, "replayed"), (8, "pending")], selection=sel, frozen=frozen)[1]
             for sel in (("--id", "3", "--id", "8"), ("--replayed",), ("--all",)) for frozen in (True, False)]
    asks += [ledger_cmd.ack_preview([_tx("tx-1")], tx_ids=tx_ids, every=every, now=NOW)[1]
             for tx_ids, every in ((["tx-1"], False), ([], True))]
    reports = [admin_dlq.purge_preview([(8, "pending")], selection=("--id", "8"), frozen=False)[0],
               ledger_cmd.ack_preview([_tx("tx-1")], tx_ids=["tx-1"], every=False, now=NOW)[0]]
    # The question's commands with their flag, as preview_then_ask prints them: confirmed (S4).
    flagged = [replace(c, confirmed=True) for ask in asks for c in ask.with_flag]
    # Every other command they print is a person's: it shows and asks, so it carries no --yes.
    person = [c for r in reports for k in r.checks for c in k.commands]
    person += [ledger_cmd.ack_command([f"tx-{i}" for i in range(n)], every=False) for n in (1, 6)]
    assert flagged and person and problems([*flagged, *person], tolerate=()) == []
    assert all("--yes" in c.text for c in flagged)
    assert not any("--yes" in c.text for c in person)


# --------------------------------------------------------------------------- mapping refresh (§7.5)


@dataclass
class Refresh:
    """What a refresh changed: the catalogs it stored and the statements it sent."""

    saved: list[str] = field(default_factory=list)
    target: Any = None


def refresh(monkeypatch: pytest.MonkeyPatch, ends: tuple[Any, Any], *, yes: bool = False, as_json: bool = False,
            states: Optional[list[Any]] = None) -> tuple[int, str, Refresh]:
    """``admin mapping refresh`` with a new DSQL table, the gate built as the CLI builds it."""
    from dsql_fallback_replicator.cli import admin_mapping, prompt
    from dsql_fallback_replicator.mapping.model import Classification, MappingSet, TableMapping
    from dsql_fallback_replicator.target.catalog import CatalogSnapshot

    from .test_frozen_target import FakeDb

    seen = Refresh(target=Target(states=list(states) if states else [lease()]))
    empty = CatalogSnapshot(side="dsql", engine="aurora-dsql", taken_at=NOW, tables={})
    before = MappingSet("aurora-mysql", {"app.orders": TableMapping("app.orders", "app.orders", Classification.OK)},
                        NOW, NOW, NOW)
    after = MappingSet("aurora-mysql", {
        "app.new": TableMapping("app.new", "app.new", Classification.UNMAPPED_NEW),
        "app.orders": TableMapping("app.orders", "app.orders", Classification.OK)}, NOW, NOW, NOW)
    derived = iter([before, after])
    monkeypatch.setattr(admin_mapping, "_cached", lambda cfg, db: empty)
    monkeypatch.setattr(admin_mapping.lease, "read_state", seen.target.read_state)
    monkeypatch.setattr(admin_mapping, "collect_dsql_catalog", lambda db, cid: empty)
    monkeypatch.setattr(admin_mapping, "load_catalog", lambda db, side: empty)
    live = CatalogSnapshot(side="target", engine="aurora-mysql", taken_at=NOW, tables={})
    monkeypatch.setattr(admin_mapping, "collect_target_catalog", lambda db, schemas: live)
    monkeypatch.setattr(admin_mapping, "_derive", lambda cfg, dsql, target, excluded=(): next(derived))
    monkeypatch.setattr(admin_mapping, "diff_catalogs", lambda *a: [])
    monkeypatch.setattr(admin_mapping, "save_catalog", lambda db, c: seen.saved.append(c.side))
    services = SimpleNamespace(open_target=lambda cfg, admin=False: FakeDb(seen.target),
                               open_dsql=lambda cfg: FakeDb(seen.target))
    stdin, out = ends
    gate = prompt.gate_for(yes=yes, stdin=stdin, out=out, environ={})
    code = admin_mapping.run_refresh(config(), services, out=out, as_json=as_json, gate=gate)  # type: ignore[arg-type]
    return code, out.getvalue(), seen


def _asked_run(seen: Refresh) -> bool:
    return any("status_cache" in s and s.startswith("INSERT") for s in seen.target.sql)


def test_mapping_refresh_without_a_terminal_shows_what_would_change_and_writes_nothing(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """S5: it cached the catalogs at once before this change; now the preview, exit 2."""
    code, text, seen = refresh(monkeypatch, pipe())
    assert code == 2 and seen.saved == [] and not _asked_run(seen)
    _checked(text, verdict="mapping refresh would cache the catalogs: 1 table changed; the replicator reads it "
                           "when it starts", with_yes="dfr admin mapping refresh --yes")
    # The question's offer alone (G06): line 1 already says it is a dry run.
    assert "\nnext: [host] cache them and apply the new mapping:\n" in text and ", confirmed" not in text
    assert rendered_problems(text, strict_width=True, tolerate=()) == []


def test_mapping_refresh_in_a_terminal_caches_them_once_yes_is_typed(monkeypatch: pytest.MonkeyPatch,
                                                                     _notes: list[str]) -> None:
    code, text, seen = refresh(monkeypatch, terminal("no\n"))
    assert code == ExitCode.OK and seen.saved == [] and not _asked_run(seen)
    # The question one line of at most 70 cells with its colon (conventions §4): 65 here.
    assert "Type yes to cache them and apply the new mapping (Enter cancels): " in text
    assert cells(admin_mapping._refresh_ask(False).question + ":") == 65
    assert text.endswith(cancelled('got "no"', "yes", "dfr admin mapping refresh"))
    assert _notes == ["declined at the prompt"]
    code, text, seen = refresh(monkeypatch, terminal("yes\n"))
    assert code == ExitCode.OK and seen.saved == ["dsql", "target"] and _asked_run(seen)
    assert text.startswith("mapping refresh would cache the catalogs: 1 table changed")
    # The keyboard does not echo here: the result follows the question on its line.
    assert ("the new mapping (Enter cancels): done: 1 table changed; the replicator reads it when it starts\n"
            in text), text


def test_mapping_refresh_with_yes_asks_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    code, text, seen = refresh(monkeypatch, terminal(""), yes=True)
    assert code == ExitCode.OK and seen.saved == ["dsql", "target"] and _asked_run(seen)
    assert "Type yes" not in text and text.startswith("done: 1 table changed")


def test_mapping_refresh_json_without_yes_is_the_preview(monkeypatch: pytest.MonkeyPatch) -> None:
    import json

    code, text, seen = refresh(monkeypatch, terminal(""), as_json=True)
    document = json.loads(text)
    assert code == 2 and seen.saved == [] and document["previewed"] is True and document["exit_code"] == 2
    assert document["next"]["commands"] == [{"text": "dfr admin mapping refresh --yes", "where": "host",
                                             "confirmed": True}]


def test_mapping_refresh_on_a_frozen_target_asks_only_to_cache_them(monkeypatch: pytest.MonkeyPatch) -> None:
    code, text, seen = refresh(monkeypatch, terminal("yes\n"), states=[lease(frozen=True)])
    assert code == ExitCode.OK and seen.saved == ["dsql", "target"] and not _asked_run(seen)
    assert "Type yes to cache them (Enter cancels): " in text and "new mapping" not in text


def test_mapping_refresh_does_not_ask_run_once_a_rollback_froze_it_while_asked(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """The lease is read again after yes: a frozen target takes no new mapping (D42, D95)."""
    code, _, seen = refresh(monkeypatch, terminal("yes\n"), states=[lease(), lease(frozen=True)])
    assert code == ExitCode.OK and seen.saved == ["dsql", "target"] and not _asked_run(seen)


# --------------------------------------------------------------------------- checkpoint replay (§7.5)


@dataclass
class Replayed:
    applied: list[list[str]] = field(default_factory=list)       # the sequence numbers of each batch applied
    reads: int = 0


def checkpoint_replay(monkeypatch: pytest.MonkeyPatch, ends: tuple[Any, Any], *, yes: bool = False,
                      as_json: bool = False, records: int = 3,
                      in_dlq: tuple[str, ...] = (), held: int = 0,
                      dead: int = 0) -> tuple[int, str, Replayed]:
    """``admin checkpoint replay --shard s1 --from 1 --to N`` over ``records`` fake records (and one
    past the range); ``in_dlq``: the sequence numbers already dead-lettered; ``held``, ``dead``: of
    each batch applied, how many the writer holds and dead-letters."""
    from dsql_fallback_replicator.cli import admin_checkpoint, prompt

    seen = Replayed()

    class Writer:
        db = SimpleNamespace(rollback=lambda: None, dialect=SimpleNamespace(meta=lambda n: n),
                             fetchall=lambda sql, params: [(s,) for s in params[1:] if s in in_dlq])

        def batch(self, shard_id: str, entries: list[Any]) -> list[Any]:
            return entries

        def apply(self, batch: list[Any], totals: Totals) -> None:
            seen.applied.append([e.sequence_number for e in batch])
            totals.applied += len(batch) - held - dead
            totals.held += held
            totals.dead_letters += dead

    @contextmanager
    def writer(cfg: Any, services: Any) -> Iterator[Writer]:
        yield Writer()

    def read(kinesis: Any, shard: str, position: Any, should_stop: Any = None) -> Iterator[Any]:
        seen.reads += 1
        for n in range(1, records + 2):
            yield SimpleNamespace(sequence_number=str(n), arrival=NOW, data=b"{}")

    monkeypatch.setattr(admin_checkpoint, "side_writer", writer)
    monkeypatch.setattr(admin_checkpoint.scan, "read", read)
    services = SimpleNamespace(kinesis=lambda cfg: None)
    stdin, out = ends
    gate = prompt.gate_for(yes=yes, stdin=stdin, out=out, environ={})
    code = admin_checkpoint.run_replay(config(), services, shard="s1", from_seq="1",  # type: ignore[arg-type]
                                       to_seq=str(records), table=None, pk=[], since=None, out=out, as_json=as_json,
                                       gate=gate)
    return code, out.getvalue(), seen


def test_checkpoint_replay_without_a_terminal_counts_what_it_would_apply_and_applies_nothing(
        monkeypatch: pytest.MonkeyPatch) -> None:
    code, text, seen = checkpoint_replay(monkeypatch, pipe(), in_dlq=("2",))
    assert code == 2 and seen.applied == [] and seen.reads == 1
    _checked(text, verdict="checkpoint replay would apply 2 records again (shard s1 1 … 3); checkpoints stay",
             with_yes="dfr admin checkpoint replay --shard s1 --from 1 --to 3 --yes")
    # What is left out is a note: the full rendering's (the 2026-12-18 skeleton).
    assert "already dead-lettered" not in text
    from dsql_fallback_replicator.cli import admin_checkpoint
    from dsql_fallback_replicator.cli.report import render_text

    preview = admin_checkpoint.replay_preview({"read": 3, "matched": 3, "already_dead_lettered": 1,
                                               "chunked_skipped": 0, "would_apply": 2},
                                              scope="shard s1 1 … 3", by_key=False, keyed=False)
    assert "1 already dead-lettered: not replayed here" in " ".join(render_text(preview, verbose=True).split())
    assert rendered_problems(text, strict_width=True, tolerate=()) == []


def test_checkpoint_replay_in_a_terminal_applies_them_once_yes_is_typed(monkeypatch: pytest.MonkeyPatch,
                                                                         _notes: list[str]) -> None:
    code, text, seen = checkpoint_replay(monkeypatch, terminal("\n"))
    assert code == ExitCode.OK and seen.applied == [] and _notes == ["declined at the prompt"]
    assert "Type yes to apply them again (Enter cancels): " in text
    assert text.endswith(cancelled("got an empty line", "yes", "dfr admin checkpoint replay --shard s1 --from 1 --to 3"))
    code, text, seen = checkpoint_replay(monkeypatch, terminal("yes\n"))
    assert code == ExitCode.OK and seen.applied == [["1", "2", "3"]] and seen.reads == 2     # read again to apply
    assert text.startswith("checkpoint replay would apply 3 records again (shard s1 1 … 3);\n"   # … is 2 cells
                           "checkpoints stay\n\n")
    assert text.endswith("cancels): done: 3 records applied again of 3 read; checkpoints unchanged\n")
    # The stand-in terminal does not echo the answer's newline: the question's line runs on.
    assert rendered_problems(text.replace("cancels): ", "cancels):\n"), strict_width=True, tolerate=()) == []


def test_checkpoint_replay_with_yes_asks_nothing_and_reads_once(monkeypatch: pytest.MonkeyPatch) -> None:
    code, text, seen = checkpoint_replay(monkeypatch, terminal(""), yes=True)
    assert code == ExitCode.OK and seen.applied == [["1", "2", "3"]] and seen.reads == 1 and "Type yes" not in text


def test_checkpoint_replay_s_end_screen_is_its_line_and_what_needs_a_look(monkeypatch: pytest.MonkeyPatch) -> None:
    """The 2026-12-18 skeleton: line 1 the result, a ! row for what was held or dead-lettered, one
    next:; the scope and every count stay in the record (the full rendering)."""
    from dsql_fallback_replicator import activity

    code, text, seen = checkpoint_replay(monkeypatch, terminal(""), yes=True)
    assert code == ExitCode.OK and text == "done: 3 records applied again of 3 read; checkpoints unchanged\n"
    code, text, seen = checkpoint_replay(monkeypatch, terminal(""), yes=True, held=1, dead=1)
    assert code == ExitCode.OK
    assert text == ("done: 1 record applied again of 3 read; checkpoints unchanged\n"
                    "  ! 1 record held (a UNIQUE value is taken; the replicator retries them)\n"
                    "  ! 1 record in the dead-letter queue\n"
                    "\n"
                    "next: [host] see them:\n"
                    "    dfr status --verbose\n")
    kept = activity.kept_text()
    assert "  shard s1 1 … 3\n" in kept and "held / dead letter" in kept and "1 / 1" in kept
    assert kept.endswith("next: [host] see them:\n    dfr status --verbose\n")
    assert rendered_problems(text, strict_width=True, tolerate=()) == []
    code, text, seen = checkpoint_replay(monkeypatch, terminal(""), yes=True, dead=1)
    assert text.endswith("  ! 1 record in the dead-letter queue\n\nnext: [host] see the dead letters:\n"
                         "    dfr admin dlq\n")


def test_checkpoint_replay_with_nothing_to_apply_asks_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    code, text, seen = checkpoint_replay(monkeypatch, terminal("yes\n"), in_dlq=("1", "2", "3"))
    assert code == ExitCode.OK and seen.applied == [] and "Type yes" not in text
    # The records left out are said, with where they are replayed from.
    # Line 1 one line, a lead (the 2026-12-18 skeleton); the scope, which can be long, under it.
    assert text == ("nothing to do: no record to apply again (3 records read)\n"
                    "  shard s1 1 … 3\n"
                    "  3 already dead-lettered: they are replayed from the DLQ (dfr admin dlq\n"
                    "    shows them)\n")
    assert rendered_problems(text, strict_width=True, tolerate=()) == []


def test_checkpoint_replay_json_without_yes_is_the_preview(monkeypatch: pytest.MonkeyPatch) -> None:
    import json

    code, text, seen = checkpoint_replay(monkeypatch, pipe(), as_json=True)
    document = json.loads(text)
    assert code == 2 and seen.applied == [] and document["previewed"] is True and document["would_apply"] == 3
    assert document["next"]["commands"][0]["text"] == "dfr admin checkpoint replay --shard s1 --from 1 --to 3 --yes"


def test_the_replay_command_re_types_what_was_given() -> None:
    from dsql_fallback_replicator.cli import admin_checkpoint

    by_key = admin_checkpoint.replay_command(shard=None, from_seq=None, to_seq=None, table="app.orders",
                                             pk=["5", "a b"], since="2026-11-27T07:59:00Z")
    assert by_key.text == ('dfr admin checkpoint replay --table app.orders --pk 5 --pk "a b" --since '
                           "2026-11-27T07:59:00Z")
    assert problems([by_key], tolerate=()) == []


def test_a_table_replay_takes_the_time_as_dfr_shows_it_and_refuses_one_with_no_timezone(
        monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    """STYLE rule 38 (the benchmark review of 2026-12-09, other10 and other11): --since had no type,
    and run_replay took ISO only, its refusal ``needs a timezone`` with a November example. Now
    dfr's form too, kept as typed for the --yes line; a time with no timezone is refused as the
    words are parsed, with the same command in UTC and without --yes; exit 2."""
    from dsql_fallback_replicator.cli import admin_checkpoint
    from dsql_fallback_replicator.cli.main import main, parse_args

    shown = "2026-12-03 04:59 UTC"
    args = parse_args(["c.yaml", "admin", "checkpoint", "replay", "--table", "app.orders", "--since", shown])
    assert args.since == shown
    again = admin_checkpoint.replay_command(shard=None, from_seq=None, to_seq=None, table="app.orders", pk=[],
                                            since=args.since, yes=True)
    assert again.text == f'dfr admin checkpoint replay --table app.orders --since "{shown}" --yes'

    monkeypatch.setenv("DFR_WRAPPER", "1")
    monkeypatch.setenv("NO_COLOR", "1")
    monkeypatch.setattr(admin_checkpoint, "run_replay", lambda *a, **k: pytest.fail("the replay ran"))
    with pytest.raises(SystemExit) as caught:
        main(["c.yaml", "admin", "checkpoint", "replay", "--table", "app.orders", "--pk", "5", "--since",
              "2026-12-03T04:59", "--yes"])
    err = capsys.readouterr().err
    assert caught.value.code == 2 and "usage:" not in err and rendered_problems(err, strict_width=True) == []
    assert err.startswith("error: --since 2026-12-03T04:59 has no timezone\n\n"
                          "next: [host] if it is UTC as on dfr's screens (else give its offset):\n")
    assert ('dfr admin checkpoint replay --table app.orders --pk 5 --since "2026-12-03 04:59 UTC" --'
            in " ".join(err.replace("\\\n", "").split()))      # the command, without --yes, wrapped
    with pytest.raises(SystemExit) as caught:
        main(["c.yaml", "admin", "checkpoint", "replay", "--table", "app.orders", "--since", "yesterday"])
    assert caught.value.code == 2 and capsys.readouterr().err == (
        "error: --since yesterday is not a time dfr reads\n\n"
        "next: give a date and a time, e.g. 2026-12-03 04:59 UTC\n")


def test_an_in_process_table_replay_refuses_a_time_with_no_timezone_before_any_aws_call() -> None:
    from dsql_fallback_replicator.cli import admin_checkpoint
    from dsql_fallback_replicator.errors import ConfigError

    with pytest.raises(ConfigError) as refused:
        admin_checkpoint.run_replay(config(), SimpleNamespace(), shard=None, from_seq=None,  # type: ignore[arg-type]
                                    to_seq=None, table="app.orders", pk=["5"], since="2026-12-03 04:59",
                                    out=io.StringIO())
    assert refused.value.what == '--since "2026-12-03 04:59" has no timezone'
    assert [c.text for c in refused.value.commands] == [
        'dfr admin checkpoint replay --table app.orders --pk 5 --since "2026-12-03 04:59 UTC"']
