# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``dfr verify`` as it runs and as it ends (the 2026-12-18 redesign, G08).

It asks nothing, in a terminal or without one (decision 2; no-terminal decision (b)). While it
compares, one live line on stderr (``  ◌ comparing app.orders (2 of 3), 1m 5s of about 11m ·
safe to Ctrl-C``), erased at the end. The screen is line 1, a ``✗`` row a table, and one
``next:``; the full rendering (each table's line, its details, the facts) is what ``--verbose``
prints and the activity record keeps. It exits 0 when every table matches, 1 when one differs, 3
when one could not be verified and none differs (D15); a Ctrl-C re-raises after its stop screen.
"""

from __future__ import annotations

import inspect
import io
import json
import signal
import time
from collections.abc import Callable
from types import SimpleNamespace
from typing import Any, Optional

import pytest

from dsql_fallback_replicator import activity
from dsql_fallback_replicator.apply.encoding import EncodePolicy
from dsql_fallback_replicator.cli import prompt, verify_cmd
from dsql_fallback_replicator.cli.output import cells, copy_marker, paint, plain, role_color
from dsql_fallback_replicator.cli.prompt import GO, Gate
from dsql_fallback_replicator.config.model import MappingConfig
from dsql_fallback_replicator.mapping.derive import derive_mappings
from dsql_fallback_replicator.supervisor import verify as verify_mod
from dsql_fallback_replicator.supervisor.verify import RowReport, TableReport

from .catalog_builders import col, snapshot, table
from .runnable_checks import problems, rendered_problems

PG = "aurora-postgresql"
TS = 10**18
KEYS = ["app.categories", "app.orders", "app.refunds"]


class Clock:
    def __init__(self) -> None:
        self.t = 0.0

    def __call__(self) -> float:
        return self.t


class Conn:
    answers = True

    def rollback(self) -> None:
        pass

    def fetchone(self, sql: str, params: Any = ()) -> tuple[int]:
        if not self.answers:
            raise OSError("server closed the connection unexpectedly")
        return (1,)


class Tty(io.StringIO):
    def isatty(self) -> bool:
        return True


def match(key: str, rows: int = 1204) -> TableReport:
    return TableReport(key, key, dsql_rows=rows, rows_checked=rows, complete=True, as_of_ts_ns=TS, extra_searched=True)


def differs(key: str) -> TableReport:
    return TableReport(key, key, dsql_rows=1_000_004, rows_checked=1_000_004, complete=True, as_of_ts_ns=TS,
                       extra_searched=True, missing=3, different=1, columns={"status": 1},
                       samples=["9000001 (missing)", "9000002 (missing)", "9000003 (missing)",
                                "42 (different: status)"])


Script = dict[str, Callable[[Any], TableReport]]


class World:
    """The tables, and what comparing each does (``script``: a report, or raise)."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, script: Script, keys: list[str] = KEYS) -> None:
        self.clock = Clock()
        self.session = self._session(keys)
        self.compared: list[str] = []
        self.recorded: list[str] = []
        self.script = script
        world = self

        class FakeVerifier:
            def __init__(self, *, info: Any, on_chunk: Any = None, **_: Any) -> None:
                self.key, self.on_chunk = info.key, on_chunk

            def run(self, chunk_rows: int, *, counts: bool = False, reverse: bool = True) -> TableReport:
                world.compared.append(self.key)
                return world.script[self.key](self)

        monkeypatch.setattr(verify_mod, "TableVerifier", FakeVerifier)
        monkeypatch.setattr(verify_mod, "record", lambda db, report: self.recorded.append(report.table))
        monkeypatch.setattr(verify_cmd, "open_session", lambda cfg, services: self.session)
        monkeypatch.setattr(verify_cmd, "_origin_context", lambda db, reports: verify_cmd.OriginContext())

    @staticmethod
    def _session(keys: list[str]) -> Any:
        infos = [table(k, [col("id", "int8", nullable=False)], ("id",)) for k in keys]
        dsql = snapshot("dsql", "aurora-dsql", *infos)
        mappings = derive_mappings(dsql, snapshot("target", PG, *infos), MappingConfig(), PG)
        return SimpleNamespace(dsql=Conn(), db=Conn(), dsql_catalog=dsql, mappings=mappings, policy=EncodePolicy(),
                               close=lambda: None)

    def verify(self, *, tables: Optional[str] = None, out: Optional[io.StringIO] = None, progress: bool = False,
               **options: Any) -> tuple[int, str]:
        out = out if out is not None else io.StringIO()
        cfg = SimpleNamespace(verify=SimpleNamespace(source_rps=5.0, chunk_rows=5000),
                              target=SimpleNamespace(engine=PG))
        arguments: dict[str, Any] = {"chunk_rows": None, "rps": None, "as_of_replicated": False, "extra": True,
                                     **options}
        code = verify_cmd.run_verify(cfg, SimpleNamespace(), tables=tables, out=out,  # type: ignore[arg-type]
                                     progress=progress, clock=self.clock, **arguments)
        return code, out.getvalue()


def taking(seconds: float, report: Callable[[], TableReport], clock: Clock) -> Callable[[Any], TableReport]:
    def run(verifier: Any) -> TableReport:
        clock.t += seconds
        return report()
    return run


def scripted(monkeypatch: pytest.MonkeyPatch, refunds: Callable[[Any], TableReport]) -> World:
    world = World(monkeypatch, {})
    world.script.update({"app.categories": taking(2, lambda: match("app.categories"), world.clock),
                         "app.orders": taking(312, lambda: differs("app.orders"), world.clock),
                         "app.refunds": refunds})
    return world


def lost(verifier: Any) -> TableReport:
    raise OSError("the connection to DSQL was lost")


ECOMMERCE = ["ecommerce.categories", "ecommerce.inventory", "ecommerce.order_items", "ecommerce.orders",
             "ecommerce.product_media", "ecommerce.products", "ecommerce.users"]
ORDERS = "ecommerce.orders"


def orders(**fields: Any) -> TableReport:
    """G08's ecommerce.orders: 572 of 573 rows differ in shipping_address."""
    base: dict[str, Any] = dict(dsql_rows=573, rows_checked=573, complete=True, as_of_ts_ns=TS, extra_searched=True,
                                different=572, written_checked=1, columns={"shipping_address": 572},
                                samples=["1 (different: shipping_address)", "10 (different: shipping_address)",
                                         "100 (different: shipping_address)"])
    base.update(fields)
    return TableReport(ORDERS, ORDERS, **base)


def one_table(monkeypatch: pytest.MonkeyPatch, report: Callable[[], TableReport]) -> World:
    return World(monkeypatch, {ORDERS: lambda v: report()}, [ORDERS])


def matching(monkeypatch: pytest.MonkeyPatch, keys: list[str] = KEYS) -> World:
    return World(monkeypatch, {k: (lambda key: lambda v: match(key))(k) for k in keys}, keys)


@pytest.fixture(autouse=True)
def _fresh() -> Any:
    activity.reset()
    prompt.reset()
    yield
    activity.reset()
    prompt.reset()


NEVER_WROTE = ["differs: 1 table, only in rows replication never wrote",
               "  ✗ ecommerce.orders  572 of 573 rows differ in shipping_address",
               "",
               "next: [host] decide which side is right; read how:",
               "    dfr help verify_mismatch"]


# --------------------------------------------------------------------------- the screens


def test_a_difference_in_rows_replication_never_wrote_is_line_1_a_row_and_one_next(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """Canonical 4 (G08-verify-differs-never-written, the walkthrough's step 17): the provable
    fact on line 1, one ✗ row, the next: that reads how to decide; no details: line, no More:."""
    monkeypatch.setattr(activity, "holds_detail", lambda settings=None: True)
    code, text = one_table(monkeypatch, orders).verify(tables=ORDERS)
    assert code == 1
    assert text.splitlines() == NEVER_WROTE
    assert activity.said_text() == NEVER_WROTE[0]
    assert rendered_problems(text, strict_width=True) == []
    # One wording on every screen (canonical 4): status and the rollback dry run import these.
    assert NEVER_WROTE[0].endswith(f", {verify_cmd.NEVER_WROTE}")
    assert NEVER_WROTE[3:] == [f"next: [host] {verify_cmd.DECIDE}:", f"    {verify_cmd.DECIDE_HELP.text}"]


def test_the_record_keeps_the_full_rendering_that_verbose_prints(monkeypatch: pytest.MonkeyPatch) -> None:
    """G08-verify-verbose and -log-record: state first, then each table's line and details, the
    facts, next: last; the record holds the same lines (no second run needed to see them)."""
    world = one_table(monkeypatch, orders)
    world.session.db = Estimating501()
    _, short = world.verify(tables=ORDERS)
    kept = activity.kept_text()
    activity.reset()
    _, verbose = world.verify(tables=ORDERS, verbose=True)
    assert short.splitlines() == NEVER_WROTE
    assert kept == verbose
    assert verbose.splitlines() == [
        *NEVER_WROTE[:2],
        "",
        "  ecommerce.orders  0 missing · 572 different · 0 extra · 573 rows · 0s",
        "    differing columns: shipping_address (572)",
        "    sample keys (3 of 572; different: shipping_address): 1, 10, 100",
        "    rows replication wrote: 1, and it matches",
        "",
        "  recorded    each table's result: status and the rollback trust a match",
        "  estimate    about 501 rows, 1s (the target's statistics)",
        "  rate        at most 5 DSQL queries per second (verify.source_rps)",
        "  chunks      5,000 rows per comparison",
        "  reads       compared without waiting for replication: a row changed in",
        "              DSQL within the replication lag shows as a difference",
        "  watermarks  complete: a key without one was never written by replication",
        "",
        *NEVER_WROTE[3:]]
    assert "More:" not in verbose and "details:" not in verbose
    assert activity.said_text() == NEVER_WROTE[0]


def test_verbose_has_no_title(monkeypatch: pytest.MonkeyPatch) -> None:
    """The JSON keeps the configuration; the text has no title line."""
    world = scripted(monkeypatch, lost)
    monkeypatch.setattr(verify_cmd, "_config_label", lambda cfg: "/etc/dsql-fallback-replicator/config.yaml")
    _, text = world.verify(verbose=True)
    assert "config.yaml" not in text and not any(line.startswith("dfr ") for line in text.splitlines())
    _, raw = scripted(monkeypatch, lost).verify(as_json=True)
    assert json.loads(raw)["config"] == "/etc/dsql-fallback-replicator/config.yaml"


@pytest.mark.parametrize(("context", "fields", "screen"), [
    (verify_cmd.OriginContext(), {"written_checked": 2, "written_differ": 1},
     ["differs: 1 table, including 1 row replication wrote",
      "  ✗ ecommerce.orders  572 of 573 rows differ in shipping_address",
      "",
      "next: [host] once DSQL has had no writes for 5 minutes, compare it again:",
      "    dfr verify --tables ecommerce.orders --wait-for-replication",
      "",
      "details: dfr logs --activity --grep verify -n 1 --output"]),
    (verify_cmd.OriginContext(False), {},
     ["differs: 1 table, in rows replication may have written",
      "  ✗ ecommerce.orders  572 of 573 rows differ in shipping_address",
      "",
      "next: [host] once DSQL has had no writes for 5 minutes, compare it again:",
      "    dfr verify --tables ecommerce.orders --wait-for-replication",
      "",
      "details: dfr logs --activity --grep verify -n 1 --output"]),
    (verify_cmd.OriginContext(True, {ORDERS: (2, 0)}), {},
     ["differs: 1 table, and 2 of its changes are not applied yet",
      "  ✗ ecommerce.orders  572 of 573 rows differ in shipping_address",
      "",
      "next: [host] see the changes not applied yet:",
      "    dfr admin dlq"]),
], ids=["replication-wrote", "may-have-written", "pending"])
def test_where_the_difference_is_decides_line_1_and_the_next(monkeypatch: pytest.MonkeyPatch, context: Any,
                                                             fields: dict[str, Any], screen: list[str]) -> None:
    """G08-verify-differs-replicator-wrote and -pending: a row replication wrote (or may have:
    watermarks may be gone) may be the lag, so compare it again waiting for replication; changes
    still pending come first, and their next: shows them."""
    monkeypatch.setattr(activity, "holds_detail", lambda settings=None: True)
    world = one_table(monkeypatch, lambda: orders(**fields))
    monkeypatch.setattr(verify_cmd, "_origin_context", lambda db, reports: context)
    code, text = world.verify(tables=ORDERS)
    assert code == 1 and text.splitlines() == screen
    assert "details:" not in activity.kept_text()                # the terminal's only


@pytest.mark.parametrize(("fields", "screen"), [
    ({"written_checked": 0, "waited": True},
     NEVER_WROTE),
    ({"written_checked": 2, "written_differ": 1, "waited": True},
     ["differs: still 1 table, including 1 row replication wrote",
      "  ✗ ecommerce.orders  572 of 573 rows differ in shipping_address",
      "",
      "next: [host] read what to do:",
      "    dfr help verify_mismatch",
      "",
      "details: dfr logs --activity --grep verify -n 1 --output"]),
    ({"written_checked": 2, "written_differ": 1, "lag_unknown": True},
     ["differs: 1 table, including 1 row replication wrote",
      "  ✗ ecommerce.orders  572 of 573 rows differ in shipping_address",
      "  ! it could not wait for replication (no recent canary)",
      "",
      "next: [host] once replication is current, compare it again:",
      "    dfr verify --tables ecommerce.orders --wait-for-replication",
      "",
      "details: dfr logs --activity --grep verify -n 1 --output"]),
], ids=["never-wrote", "still-differs", "no-canary"])
def test_with_wait_for_replication(monkeypatch: pytest.MonkeyPatch, fields: dict[str, Any],
                                   screen: list[str]) -> None:
    """G08-verify-wait-for-replication: the lag is ruled out, so a difference that stays is
    ``still``; without a recent canary it could not wait, and says so."""
    monkeypatch.setattr(activity, "holds_detail", lambda settings=None: True)
    code, text = one_table(monkeypatch, lambda: orders(**fields)).verify(tables=ORDERS, as_of_replicated=True)
    assert code == 1 and text.splitlines() == screen


def _different(key: str, n: int, m: int, column: str) -> Callable[[Any], TableReport]:
    return lambda v: TableReport(key, key, dsql_rows=m, rows_checked=m, complete=True, as_of_ts_ns=TS,
                                 extra_searched=True, different=n, columns={column: n},
                                 samples=[f"{i} (different: {column})" for i in (1, 2, 3)])


ECOMMERCE_SCRIPT: Script = {
    "ecommerce.categories": lambda v: match("ecommerce.categories", 12),
    "ecommerce.inventory": _different("ecommerce.inventory", 200, 200, "warehouse_location"),
    "ecommerce.order_items": _different("ecommerce.order_items", 1500, 1500, "discount"),
    "ecommerce.orders": _different("ecommerce.orders", 572, 573, "shipping_address"),
    "ecommerce.product_media": _different("ecommerce.product_media", 400, 400, "content"),
    "ecommerce.products": _different("ecommerce.products", 200, 200, "status"),
    "ecommerce.users": lambda v: match("ecommerce.users", 50)}


def test_several_tables_that_differ_are_a_row_each_in_one_column(monkeypatch: pytest.MonkeyPatch) -> None:
    """G08-verify-all-differ: ``5 of 7 tables``; the names in one column."""
    code, text = World(monkeypatch, dict(ECOMMERCE_SCRIPT), ECOMMERCE).verify()
    assert code == 1
    assert text.splitlines() == [
        "differs: 5 of 7 tables, only in rows replication never wrote",
        "  ✗ ecommerce.inventory      200 of 200 rows differ in warehouse_location",
        "  ✗ ecommerce.order_items    1,500 of 1,500 rows differ in discount",
        "  ✗ ecommerce.orders         572 of 573 rows differ in shipping_address",
        "  ✗ ecommerce.product_media  400 of 400 rows differ in content",
        "  ✗ ecommerce.products       200 of 200 rows differ in status",
        "",
        "next: [host] decide which side is right; read how:",
        "    dfr help verify_mismatch"]


def test_more_than_ten_tables_that_differ_end_with_how_many_more(monkeypatch: pytest.MonkeyPatch) -> None:
    keys = [f"app.t{i:02}" for i in range(13)]
    world = World(monkeypatch, {k: (lambda key: lambda v: differs(key))(k) for k in keys}, keys)
    _, text = world.verify()
    lines = text.splitlines()
    assert lines[0] == "differs: 13 tables, only in rows replication never wrote"
    assert lines[1] == "  ✗ app.t00  1 row differs in status, 3 rows missing on the target"
    assert lines[10:12] == ["  ✗ app.t09  1 row differs in status, 3 rows missing on the target",
                            "  ✗ and 3 more tables"]


def test_the_counts_of_a_row_read_in_the_singular_at_1() -> None:
    """test_plurals' rule: ``1 of 1 row``, never ``1 of 1 rows``; above 1 the screens read as
    G08 has them (``5 of 7 tables``, ``572 of 573 rows``)."""
    one = TableReport("app.orders", "app.orders", dsql_rows=1, different=1, columns={"status": 1},
                      extra_searched=True)
    assert verify_cmd._differs_text(one, 60) == "1 of 1 row differs in status"
    many = TableReport("app.orders", "app.orders", dsql_rows=573, different=572, columns={"shipping_address": 572},
                       extra_searched=True)
    assert verify_cmd._differs_text(many, 60) == "572 of 573 rows differ in shipping_address"
    assert (verify_cmd._subject(1, 1), verify_cmd._subject(5, 7), verify_cmd._subject(1, 2)) == (
        "1 table", "5 of 7 tables", "1 of 2 tables")


@pytest.mark.parametrize(("keys", "options", "line"), [
    (ECOMMERCE, {}, "done: 7 tables match DSQL"),
    (["ecommerce.categories"], {"tables": "ecommerce.categories"}, "done: 1 table matches DSQL"),
])
def test_a_clean_verify_is_one_line(monkeypatch: pytest.MonkeyPatch, keys: list[str], options: dict[str, Any],
                                    line: str) -> None:
    """G08-verify-all-match: line 1 alone; the record keeps each table's line and the facts."""
    monkeypatch.setattr(activity, "holds_detail", lambda settings=None: True)
    code, text = matching(monkeypatch, keys).verify(**options)
    assert code == 0 and text == line + "\n"
    kept = activity.kept_text().splitlines()
    assert kept[0] == line and any(row.split() == [keys[0], "match", "·", "1,204", "rows", "·", "0s"] for row in kept)
    assert "  reads       compared without waiting for replication" in kept


def test_without_the_extra_row_search_no_match_is_recorded(monkeypatch: pytest.MonkeyPatch) -> None:
    def quick(key: str) -> Callable[[Any], TableReport]:
        return lambda v: TableReport(key, key, dsql_rows=5, rows_checked=5, complete=True, as_of_ts_ns=TS,
                                     extra_searched=False)

    world = World(monkeypatch, {k: quick(k) for k in ECOMMERCE}, ECOMMERCE)
    code, text = world.verify(extra=False)
    assert code == 0 and text == "done: 7 tables have no missing or different rows; no match is recorded\n"


def test_a_difference_and_cannot_tell_are_red_and_a_match_green(monkeypatch: pytest.MonkeyPatch) -> None:
    """A difference is not all good (exit 1): ``differs:`` is painted as cannot tell is; one row's
    (``--pk``) too."""
    code, text = one_table(monkeypatch, orders).verify(tables=ORDERS, gate=Gate("go", color=True))
    assert code == 1 and text.startswith(paint("differs:", role_color("fail"), enabled=True) + " 1 table, ")
    assert plain(text).splitlines() == NEVER_WROTE
    code, text = matching(monkeypatch).verify(gate=Gate("go", color=True))
    assert code == 0 and text == paint("done:", role_color("ok"), enabled=True) + " 3 tables match DSQL\n"
    world = World(monkeypatch, {"app.categories": lambda v: match("app.categories"), "app.orders": lost,
                                "app.refunds": lambda v: match("app.refunds")})
    code, text = world.verify(gate=Gate("go", color=True))
    assert code == 3 and text.startswith(paint("cannot tell:", role_color("fail"), enabled=True))
    report = RowReport(ORDERS, "1", True, True, ["status"], None, False, 0, [])
    code, text = _row(monkeypatch, report, color=True)
    assert code == 1 and text.startswith(paint("differs:", role_color("fail"), enabled=True) + " ecommerce.orders key 1;")


def test_tables_that_differ_and_one_that_cannot_be_searched_read_differs(monkeypatch: pytest.MonkeyPatch) -> None:
    """A difference was found (exit 1): line 1 counts the tables that differ, and the one whose
    target rows DSQL lacks cannot be searched for is a row under them."""
    unsearched = TableReport("app.refunds", "app.refunds", dsql_rows=5, rows_checked=5, complete=True, as_of_ts_ns=TS,
                             extra_searched=False, reverse_skipped="a key does not map back")
    world = World(monkeypatch, {"app.categories": lambda v: match("app.categories"),
                                "app.orders": lambda v: differs("app.orders"), "app.refunds": lambda v: unsearched})
    code, text = world.verify()
    assert code == 1
    assert text.splitlines()[:3] == [
        "differs: 1 of 3 tables, only in rows replication never wrote",
        "  ✗ app.orders   1 row differs in status, 3 rows missing on the target",
        "  ✗ app.refunds  extra rows not checked: a key does not map back"]


# --------------------------------------------------------------------------- the live line


class Estimating501(Conn):
    """A target whose statistics say 501 rows (G08-verify-verbose's estimate)."""

    dialect = SimpleNamespace(is_mysql=False)

    def fetchall(self, sql: str, params: Any = ()) -> list[tuple[str, str, int]]:
        return [("ecommerce", "orders", 501)]


def frames(err: io.StringIO) -> list[str]:
    return [part for part in err.getvalue().split("\r\x1b[K") if part]


def test_a_terminal_shows_the_live_line_on_stderr_and_erases_it(monkeypatch: pytest.MonkeyPatch) -> None:
    """G08-verify-prompt and -progress: the first write on stderr is the live line; it is erased
    before line 1, and stdout has no frame."""
    monkeypatch.setattr(verify_cmd, "TICK_SECONDS", 10**9)        # only the repaints the run asks for
    world = World(monkeypatch, {}, ["app.orders"])

    def chunks(verifier: Any) -> TableReport:
        report = TableReport("app.orders", "app.orders", dsql_rows=1_000_000)
        for rows in range(1, 4):
            world.clock.t += 3
            report.rows_checked = rows * 40_000
            verifier.on_chunk(report)
        return match("app.orders", 1_000_000)

    world.script["app.orders"] = chunks
    err = Tty()
    code, text = world.verify(out=Tty(), progress=True, err=err)
    assert code == 0 and text == "done: 1 table matches DSQL\n"
    assert err.getvalue().startswith("\r\x1b[K  ◌ comparing app.orders, 0s · safe to Ctrl-C")
    assert frames(err) == ["  ◌ comparing app.orders, 0s · safe to Ctrl-C"] * 2 + [
        "  ◌ comparing app.orders, 3s · safe to Ctrl-C", "  ◌ comparing app.orders, 6s · safe to Ctrl-C",
        "  ◌ comparing app.orders, 9s · safe to Ctrl-C"]
    assert err.getvalue().endswith("\r\x1b[K")                    # erased before the screen


def _frame(keys: list[str], key: str, at: float, rows: Optional[dict[str, int]], *, waiting: bool = False) -> str:
    clock = Clock()
    live = verify_cmd._Progress(io.StringIO(), keys, enabled=False, clock=clock, rate=5.0, chunk_rows=5000,
                                extra=True, rows=rows, color=False)
    live.start()
    live.table(key)
    live.waiting = waiting
    clock.t = at
    try:
        return live.line.text()
    finally:
        live.clear()


def test_the_live_line_gives_the_place_the_run_s_time_and_its_estimate() -> None:
    """G08-verify-progress: ``(i of n)`` among 2 or more tables, the run's elapsed time ``of
    about`` the estimate (the target's statistics; each table's DSQL count once known); over 76
    cells `` · safe to Ctrl-C`` goes first, then ``of about``; the place and the time never."""
    one = {"ecommerce.orders": 4_120_000}                                       # about 11m
    assert _frame([ORDERS], ORDERS, 5, one) == "  ◌ comparing ecommerce.orders, 5s of about 11m · safe to Ctrl-C"
    assert _frame([ORDERS], ORDERS, 65, one) == (
        "  ◌ comparing ecommerce.orders, 1m 5s of about 11m · safe to Ctrl-C")
    seven = {k: 0 for k in ECOMMERCE}
    seven[ORDERS] = 5_200_000                                                   # about 14m
    assert _frame(ECOMMERCE, ORDERS, 8, seven) == (
        "  ◌ comparing ecommerce.orders (4 of 7), 8s of about 14m · safe to Ctrl-C")
    assert _frame(ECOMMERCE, ORDERS, 68, seven) == "  ◌ comparing ecommerce.orders (4 of 7), 1m 8s of about 14m"
    assert _frame(ECOMMERCE, "ecommerce.product_media", 800, seven) == (
        "  ◌ comparing ecommerce.product_media (5 of 7), 13m 20s of about 14m")
    assert _frame(ECOMMERCE, ORDERS, 72, seven, waiting=True) == (
        "  ◌ comparing ecommerce.orders (4 of 7), waiting for replication, 1m 12s")
    # Past the estimate, and for a run under a minute, no "of about"; without statistics, none.
    assert _frame([ORDERS], ORDERS, 700, one) == "  ◌ comparing ecommerce.orders, 11m 40s · safe to Ctrl-C"
    assert _frame([ORDERS], ORDERS, 1, {ORDERS: 501}) == "  ◌ comparing ecommerce.orders, 1s · safe to Ctrl-C"
    assert _frame(ECOMMERCE, "ecommerce.categories", 1, None) == (
        "  ◌ comparing ecommerce.categories (1 of 7), 1s · safe to Ctrl-C")
    # A long name is cut; the place and the time stay.
    long = ["app." + "x" * 70, "app.b"]
    line = _frame(long, long[0], 3, None)
    assert cells(line) <= 76 and line.endswith("… (1 of 2), 3s") and line.startswith("  ◌ comparing app.xxx")


def test_the_live_line_follows_each_table_s_dsql_count(monkeypatch: pytest.MonkeyPatch) -> None:
    clock = Clock()
    live = verify_cmd._Progress(io.StringIO(), [ORDERS], enabled=False, clock=clock, rate=5.0, chunk_rows=5000,
                                extra=True, rows={ORDERS: 4_120_000}, color=False)
    live.start()
    live.table(ORDERS)
    live.chunk(TableReport(ORDERS, ORDERS, dsql_rows=100))
    clock.t = 5
    assert live.line.text() == "  ◌ comparing ecommerce.orders, 5s · safe to Ctrl-C"     # under a minute now
    live.clear()


def test_without_a_terminal_there_is_no_live_line(monkeypatch: pytest.MonkeyPatch) -> None:
    world = World(monkeypatch, {}, ["app.orders"])

    def chunks(verifier: Any) -> TableReport:
        report = TableReport("app.orders", "app.orders", dsql_rows=1_000_000)
        world.clock.t += 3
        verifier.on_chunk(report)
        return match("app.orders", 1_000_000)

    world.script["app.orders"] = chunks
    err = io.StringIO()
    code, text = world.verify(err=err)
    assert code == 0 and err.getvalue() == "" and "\r" not in text and "comparing" not in text


def test_one_row_is_a_row(monkeypatch: pytest.MonkeyPatch) -> None:
    """No "1 rows" (STYLE rule 3): the table's line in the full rendering."""
    world = World(monkeypatch, {"app.orders": lambda v: match("app.orders", 1)}, ["app.orders"])
    code, text = world.verify(verbose=True)
    assert code == 0 and "  app.orders  match · 1 row · 0s" in text.splitlines() and "1 rows" not in text


# --------------------------------------------------------------------------- a long run (G08-verify-long-preview)


class Large(Conn):
    """A target whose row estimates make a comparison of about 24 minutes at 5 queries a second."""

    dialect = SimpleNamespace(is_mysql=False)

    def fetchall(self, sql: str, params: Any = ()) -> list[tuple[str, str, int]]:
        assert "pg_class" in sql
        return [("app", "categories", 1_204), ("app", "orders", 9_000_000), ("app", "refunds", 50)]


LONG = "  ! about 25m: closing this tab stops it, tmux does not; Ctrl-C is safe"


def _long_run(monkeypatch: pytest.MonkeyPatch, **options: Any) -> tuple[World, int, str, str]:
    monkeypatch.setattr(verify_cmd, "TICK_SECONDS", 10**9)
    world = matching(monkeypatch)
    world.session.db = Large()
    for key in KEYS:
        world.script[key] = taking(497, (lambda k: lambda: match(k))(key), world.clock)
    err = Tty()
    code, text = world.verify(err=err, **{"progress": True, **options})
    return world, code, text, err.getvalue()


def test_a_run_estimated_over_15_minutes_says_so_once_then_runs(monkeypatch: pytest.MonkeyPatch) -> None:
    """D40, the tmux decision (a): one ! row before the live line, kept above the result, which
    follows after one blank line; no question, no install command (the runbook has it)."""
    monkeypatch.delenv("TMUX", raising=False)
    monkeypatch.delenv("STY", raising=False)
    world, code, text, err = _long_run(monkeypatch)
    assert code == 0 and world.compared == KEYS
    assert err.startswith(LONG + "\n\r\x1b[K  ◌ comparing app.categories (1 of 3), 0s of about 25m")
    assert text == "\ndone: 3 tables match DSQL (24m 51s)\n"
    assert "tmux attach" not in err and "dnf" not in err
    assert "  estimate    about 9.0 M rows, 24m 2s (the target's statistics)" in activity.kept_text().splitlines()


@pytest.mark.parametrize("where", ["TMUX", "STY", "no terminal", "json"])
def test_inside_tmux_without_a_terminal_or_with_json_there_is_no_long_row(monkeypatch: pytest.MonkeyPatch,
                                                                          where: str) -> None:
    monkeypatch.delenv("TMUX", raising=False)
    monkeypatch.delenv("STY", raising=False)
    options: dict[str, Any] = {}
    if where in ("TMUX", "STY"):
        monkeypatch.setenv(where, "/tmp/tmux-1000/default,1,0")
    elif where == "no terminal":
        options["progress"] = False
    else:
        options["as_json"] = True
        options["progress"] = False
    _, code, text, err = _long_run(monkeypatch, **options)
    assert code == 0 and "about 25m:" not in err and not text.startswith("\n")


def test_a_shorter_run_and_one_without_estimates_have_no_long_row() -> None:
    """The limit is more than 15 minutes, not 15 itself; without estimates there is none."""
    assert verify_cmd.LONG_VERIFY_SECONDS == 900
    assert verify_cmd.long_verify_line((10_000, 900.0)) is None
    assert verify_cmd.long_verify_line(None) is None
    assert verify_cmd.long_verify_line((10_000, 901.0)) == (
        "about 15m: closing this tab stops it, tmux does not; Ctrl-C is safe")
    assert verify_cmd.long_verify_line((10_000, 3_725.0)).startswith("about 1h: ")   # type: ignore[union-attr]


# --------------------------------------------------------------------------- errors, Ctrl-C, exit codes


CANNOT_TELL = ["cannot tell: 1 table could not be compared",
               "  ✗ ecommerce.orders  the connection to DSQL was lost",
               "",
               "next: [host] compare it again:",
               "    dfr verify --tables ecommerce.orders"]


def test_a_table_that_cannot_be_compared_is_cannot_tell(monkeypatch: pytest.MonkeyPatch) -> None:
    """G08-verify-cannot-tell: the cause once, in the ✗ row; the dim details: line names verify
    (on the terminal only, when the record holds the full rendering)."""
    world = World(monkeypatch, {ORDERS: lost}, [ORDERS])
    code, text = world.verify(tables=ORDERS)
    assert code == verify_cmd.NOT_VERIFIED == 3 and text.splitlines() == CANNOT_TELL
    assert "  ecommerce.orders  could not be verified: the connection to DSQL was lost" in (
        activity.kept_text().splitlines())
    activity.reset()
    monkeypatch.setattr(activity, "holds_detail", lambda settings=None: True)
    _, text = World(monkeypatch, {ORDERS: lost}, [ORDERS]).verify(tables=ORDERS)
    assert text.splitlines() == [*CANNOT_TELL, "", "details: dfr logs --activity --grep verify -n 1 --output"]
    assert "details:" not in activity.kept_text()


def test_a_table_that_cannot_be_compared_lets_the_rest_go_on(monkeypatch: pytest.MonkeyPatch) -> None:
    world = World(monkeypatch, {"app.categories": lambda v: match("app.categories"), "app.orders": lost,
                                "app.refunds": lambda v: match("app.refunds")})
    code, text = world.verify()
    assert world.compared == KEYS and world.recorded == ["app.categories", "app.refunds"]
    assert code == 3 and text.splitlines()[0] == "cannot tell: 1 of 3 tables could not be compared"


def test_when_tables_also_differ_line_1_is_still_cannot_tell(monkeypatch: pytest.MonkeyPatch) -> None:
    """G08-verify-cannot-tell's safety: the failed tables first, then the differing ones, in one
    column; next: compares the failed ones again; exit 1, as a difference was found."""
    code, text = scripted(monkeypatch, lost).verify()
    assert code == 1
    assert text.splitlines() == [
        "cannot tell: 1 of 3 tables could not be compared (5m 14s)",
        "  ✗ app.refunds  the connection to DSQL was lost",
        "  ✗ app.orders   1 row differs in status, 3 rows missing on the target",
        "",
        "next: [host] compare it again:",
        "    dfr verify --tables app.refunds"]


def test_a_connection_that_stops_answering_ends_the_run_and_names_the_rest(monkeypatch: pytest.MonkeyPatch) -> None:
    world = World(monkeypatch, {**ECOMMERCE_SCRIPT, "ecommerce.categories": lost}, ECOMMERCE)
    world.session.dsql.answers = False
    code, text = world.verify()
    assert world.compared == ["ecommerce.categories"] and code == 3
    assert text.splitlines() == [
        "cannot tell: 7 tables could not be compared",
        "  ✗ ecommerce.categories  the connection to DSQL was lost",
        "  ✗ 6 more were not compared: the connection stopped answering",
        "",
        "next: [host] compare them again:",
        copy_marker(3, indent=2),
        "    dfr verify --tables ecommerce.categories,ecommerce.inventory \\",
        "      --tables ecommerce.order_items,ecommerce.orders \\",
        "      --tables ecommerce.product_media,ecommerce.products,ecommerce.users",
        copy_marker(None, indent=2)]
    assert rendered_problems(text, strict_width=True) == []


def _psycopg_lost(verifier: Any) -> TableReport:
    import psycopg

    raise psycopg.OperationalError("consuming input failed: server closed the connection unexpectedly")


def test_a_lost_connection_is_the_user_s_words_and_the_driver_s_stay_in_the_record(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """G09's record and G08-verify-cannot-tell (F2): the ✗ row and the table's line say the
    connection to DSQL was lost; the driver's words are the record's own line under it, at
    indent 4; the JSON keeps the driver's words."""
    world = World(monkeypatch, {ORDERS: _psycopg_lost}, [ORDERS])
    world.session.dsql.answers = False
    code, text = world.verify(tables=ORDERS)
    assert code == 3
    assert text.splitlines()[:2] == ["cannot tell: 1 table could not be compared",
                                     "  ✗ ecommerce.orders  the connection to DSQL was lost"]
    kept = activity.kept_text().splitlines()
    at = kept.index("  ecommerce.orders  could not be verified: the connection to DSQL was lost")
    # At indent 4, wrapped within 76 cells.
    assert kept[at + 1:at + 3] == ["    consuming input failed: server closed the connection",
                                   "    unexpectedly (pg:connection)"]
    assert all(cells(line) <= 76 for line in [*text.splitlines(), *kept])
    activity.reset()
    world = World(monkeypatch, {ORDERS: _psycopg_lost}, [ORDERS])
    world.session.dsql.answers = False
    _, raw = world.verify(tables=ORDERS, as_json=True)
    document = json.loads(raw)
    assert document["tables"][0]["error"] == ("consuming input failed: server closed the connection unexpectedly "
                                              "(pg:connection)")
    assert document["items"][0]["text"].startswith("could not be verified: consuming input failed")


def test_a_lost_connection_while_both_still_answer_keeps_the_driver_s_words(monkeypatch: pytest.MonkeyPatch) -> None:
    """Both connections answer after the error: it is the driver's own error, said as it is."""
    world = World(monkeypatch, {ORDERS: _psycopg_lost}, [ORDERS])
    _, text = world.verify(tables=ORDERS)
    assert text.splitlines()[1].startswith("  ✗ ecommerce.orders  consuming input failed: server closed")
    assert cells(text.splitlines()[1]) <= 76


def test_a_lost_target_connection_names_the_target(monkeypatch: pytest.MonkeyPatch) -> None:
    world = World(monkeypatch, {ORDERS: _psycopg_lost}, [ORDERS])
    world.session.db.answers = False
    _, text = world.verify(tables=ORDERS)
    assert text.splitlines()[1] == "  ✗ ecommerce.orders  the connection to the target was lost"


def _unsearched(key: str) -> Callable[[Any], TableReport]:
    return lambda v: TableReport(key, key, dsql_rows=4, rows_checked=4, complete=True, as_of_ts_ns=TS,
                                 reverse_skipped="code: target value 'x ' does not map back to one DSQL value")


def _no_continuation(text: str) -> None:
    """Every row is one line (conventions §2): no line starts with spaces and no mark."""
    for line in text.splitlines():
        stripped = line.lstrip(" ")
        assert not line.startswith("  ") or stripped[:1] in ("✗", "!", "✓", "·", "◌", "d", "-"), line
        assert cells(line) <= 76, line


def test_a_table_that_cannot_be_searched_is_one_row(monkeypatch: pytest.MonkeyPatch) -> None:
    """G08-F4: alone, line 1 says it cannot be searched, so the row says why, on one line; next
    to a table that differs, the row says what it is, cut to its line. The full sentence is the
    record's."""
    world = World(monkeypatch, {"app.codes": _unsearched("app.codes")}, ["app.codes"])
    code, text = world.verify()
    assert code == 3
    assert text.splitlines()[:2] == [
        "cannot tell: 1 table cannot be searched for target rows DSQL lacks",
        "  ✗ app.codes  code: target value 'x ' does not map back to one DSQL value"]
    _no_continuation(text)
    assert rendered_problems(text, strict_width=True) == []
    kept = activity.kept_text()
    assert "target rows DSQL lacks cannot be searched for: code: target value" in " ".join(kept.split())
    activity.reset()
    world = World(monkeypatch, {"app.codes": _unsearched("app.codes"), "app.orders": lambda v: differs("app.orders")},
                  ["app.codes", "app.orders"])
    code, text = world.verify()
    assert code == 1
    assert text.splitlines()[1:3] == [
        "  ✗ app.orders  1 row differs in status, 3 rows missing on the target",
        "  ✗ app.codes   extra rows not checked: code: target value 'x ' does not m…"]
    _no_continuation(text)
    assert rendered_problems(text, strict_width=True) == []


def test_tables_that_are_not_replicated_are_named_on_line_1(monkeypatch: pytest.MonkeyPatch) -> None:
    """G08-F3: line 1 names the table (the why stays off the default screen), the next: is
    imperative; verify --pk says the same next:."""
    from dsql_fallback_replicator.cli.output import format_error
    from dsql_fallback_replicator.errors import ReplicatorError

    label = "next: [host] see the replicated tables and how each maps to the target:"
    world = World(monkeypatch, {}, [ORDERS])
    with pytest.raises(ReplicatorError) as refused:
        world.verify(tables="ecommerce.nope")
    text = format_error(refused.value)
    assert text.splitlines() == ["error: 1 table is not replicated: ecommerce.nope", "", label,
                                 "    dfr status --tables --verbose"]
    assert all(cells(line) <= 76 for line in text.splitlines())
    names = "ecommerce.customer_addresses,ecommerce.customer_payment_methods,ecommerce.archive_one,ecommerce.b"
    with pytest.raises(ReplicatorError) as refused:
        world.verify(tables=names)
    text = format_error(refused.value)
    assert text.splitlines()[0] == "error: 4 tables are not replicated: ecommerce.customer_addresses … 3 more"
    assert text.splitlines()[2] == label and all(cells(line) <= 76 for line in text.splitlines())
    cfg = SimpleNamespace(verify=SimpleNamespace(source_rps=5.0, chunk_rows=5000), target=SimpleNamespace(engine=PG))
    with pytest.raises(ReplicatorError) as refused:
        verify_cmd.run_verify_row(cfg, SimpleNamespace(), table="ecommerce.nope", pk=["1"],  # type: ignore[arg-type]
                                  show_values=False, out=io.StringIO())
    text = format_error(refused.value)
    assert text.splitlines()[0] == "error: ecommerce.nope is not a replicated DSQL table"
    assert text.splitlines()[2] == label and all(cells(line) <= 76 for line in text.splitlines())


def interrupted(verifier: Any) -> TableReport:
    raise KeyboardInterrupt


def test_ctrl_c_says_what_was_done_and_what_is_left_then_stops(monkeypatch: pytest.MonkeyPatch) -> None:
    """G08-verify-interrupted: the stop screen, the rest as repeated --tables; main adds nothing
    (``prompt.told``) and exits 130 (the KeyboardInterrupt goes on)."""
    world = World(monkeypatch, {**ECOMMERCE_SCRIPT, ORDERS: interrupted}, ECOMMERCE)
    world.script["ecommerce.inventory"] = lambda v: match("ecommerce.inventory")
    world.script["ecommerce.order_items"] = _different("ecommerce.order_items", 3, 3, "discount")
    world.script["ecommerce.categories"] = _different("ecommerce.categories", 3, 12, "name")
    out = io.StringIO()
    with pytest.raises(KeyboardInterrupt):
        world.verify(out=out)
    assert world.compared == ECOMMERCE[:4] and world.recorded == ECOMMERCE[:3]
    assert out.getvalue().splitlines() == [
        "stopped (Ctrl-C) at ecommerce.orders",
        "  done   3 of 7 tables compared: 1 matches DSQL, 2 differ",
        "  to do  ecommerce.orders and 3 more tables",
        "",
        "next: [host] compare the 4 tables left:",
        copy_marker(2, indent=2),
        "    dfr verify --tables ecommerce.orders,ecommerce.product_media \\",
        "      --tables ecommerce.products,ecommerce.users",
        copy_marker(None, indent=2)]
    assert prompt.told and activity.said_text() == "stopped (Ctrl-C) at ecommerce.orders"
    kept = activity.kept_text().splitlines()            # the record: the tables done, when it stopped
    at = kept.index("stopped (Ctrl-C) at ecommerce.orders after 0s; not compared:")
    assert kept[at + 1:at + 3] == ["  ecommerce.orders, ecommerce.product_media, ecommerce.products,",
                                   "  ecommerce.users"]
    assert any(line.startswith("  ecommerce.categories     0 missing · 3 different") for line in kept)


def test_ctrl_c_keeps_the_options_given(monkeypatch: pytest.MonkeyPatch) -> None:
    world = World(monkeypatch, {"app.categories": lambda v: differs("app.categories"), "app.orders": interrupted,
                                "app.refunds": lambda v: match("app.refunds")})
    out = io.StringIO()
    with pytest.raises(KeyboardInterrupt):
        world.verify(rps=2.0, chunk_rows=100, out=out)
    assert out.getvalue().splitlines()[-4:] == [
        copy_marker(2, indent=2),
        "    dfr verify --tables app.orders,app.refunds --chunk-rows 100 \\",
        "      --max-dsql-qps 2",
        copy_marker(None, indent=2)]


def test_ctrl_c_before_the_first_table_ends_leaves_it_to_main(monkeypatch: pytest.MonkeyPatch) -> None:
    """Nothing compared yet: main says ``stopped (Ctrl-C): nothing compared yet``."""
    world = World(monkeypatch, {"app.categories": interrupted})
    out = io.StringIO()
    with pytest.raises(KeyboardInterrupt):
        world.verify(out=out)
    assert out.getvalue() == "" and not prompt.told and world.recorded == []


def test_a_hangup_names_its_signal(monkeypatch: pytest.MonkeyPatch) -> None:
    from dsql_fallback_replicator.cli.main import Hangup

    def hung(verifier: Any) -> TableReport:
        raise Hangup(signal.SIGHUP)

    world = World(monkeypatch, {"app.categories": lambda v: match("app.categories"), "app.orders": hung,
                                "app.refunds": lambda v: match("app.refunds")})
    out = io.StringIO()
    with pytest.raises(Hangup):
        world.verify(out=out)
    assert out.getvalue().splitlines()[:3] == ["stopped at app.orders: hung up (SIGHUP)",
                                               "  done   1 of 3 tables compared: 1 matches DSQL",
                                               "  to do  app.orders and 1 more table"]


@pytest.mark.parametrize(("script", "code"), [
    ({"app.categories": "match", "app.orders": "match", "app.refunds": "match"}, 0),
    ({"app.categories": "match", "app.orders": "differs", "app.refunds": "match"}, 1),
    ({"app.categories": "lost", "app.orders": "match", "app.refunds": "match"}, 3),
    ({"app.categories": "lost", "app.orders": "differs", "app.refunds": "match"}, 1),
])
def test_the_exit_codes(monkeypatch: pytest.MonkeyPatch, script: dict[str, str], code: int) -> None:
    makers: dict[str, Callable[[str], Callable[[Any], TableReport]]] = {
        "match": lambda k: (lambda v: match(k)), "differs": lambda k: (lambda v: differs(k)),
        "lost": lambda k: lost}
    world = World(monkeypatch, {k: makers[what](k) for k, what in script.items()})
    assert world.verify()[0] == code


def test_the_json_keeps_its_keys_and_names_a_table_that_could_not_be_verified(monkeypatch: pytest.MonkeyPatch) -> None:
    """rollback --verify reads the tables: one that could not be compared is never ok there."""
    world = World(monkeypatch, {"app.categories": lambda v: match("app.categories"), "app.orders": lost,
                                "app.refunds": lambda v: match("app.refunds")})
    code, text = world.verify(as_json=True)
    document = json.loads(text)
    assert code == 3 and document["schema_version"] == 1 and document["ok"] is False
    assert [t["table"] for t in document["tables"]] == KEYS
    failed = document["tables"][1]
    assert (failed["ok"], failed["complete"], failed["error"]) == (False, False, "the connection to DSQL was lost")
    assert document["verdict"] == "verify cannot tell: 1 table could not be verified"
    assert "comparing" not in text and "done:" not in text


def test_every_command_it_prints_runs_as_printed() -> None:
    options = verify_cmd.Options(chunk_rows=100, rps=2.5, as_of_replicated=True, extra=False)
    commands = [options.command(KEYS), options.command(None, "--verbose"), options.command(["app.t"], wait=False),
                verify_cmd.Options().command(ECOMMERCE)]
    assert [c.text for c in commands] == [
        "dfr verify --tables app.categories,app.orders,app.refunds --chunk-rows 100 --max-dsql-qps 2.5 "
        "--wait-for-replication --skip-extra-rows",
        "dfr verify --chunk-rows 100 --max-dsql-qps 2.5 --wait-for-replication --skip-extra-rows --verbose",
        "dfr verify --tables app.t --chunk-rows 100 --max-dsql-qps 2.5 --skip-extra-rows",
        # A group a line (G08-verify-all-differ's widths: 50 characters on the first line, 59
        # on the others): repeated --tables, never one cut.
        "dfr verify --tables ecommerce.categories,ecommerce.inventory "
        "--tables ecommerce.order_items,ecommerce.orders "
        "--tables ecommerce.product_media,ecommerce.products,ecommerce.users"]
    assert problems(commands) == []


def test_a_driver_error_is_one_line_with_its_code() -> None:
    import psycopg

    class Lost(psycopg.OperationalError):
        sqlstate = "08006"

    assert verify_cmd.error_text(Lost("server closed the connection unexpectedly\nDETAIL: …")) == (
        "server closed the connection unexpectedly (pg:08006)")
    assert verify_cmd.error_text(RuntimeError("")) == "RuntimeError"


def test_ctrl_c_with_json_writes_the_tables_done_and_still_stops_the_caller(monkeypatch: pytest.MonkeyPatch) -> None:
    """rollback --verify reads the JSON: a Ctrl+C must stop it, not hand it the tables done as if
    they were every table (it would go on to a rollback on a partial verification)."""
    world = World(monkeypatch, {"app.categories": lambda v: match("app.categories"), "app.orders": interrupted,
                                "app.refunds": lambda v: match("app.refunds")})
    out = io.StringIO()
    with pytest.raises(KeyboardInterrupt):
        world.verify(as_json=True, out=out)
    document = json.loads(out.getvalue())
    assert document["interrupted"] is True and document["ok"] is False
    assert [t["table"] for t in document["tables"]] == ["app.categories"]
    assert document["not_compared"] == ["app.orders", "app.refunds"]


def test_a_caller_s_own_screen_gets_only_the_record(monkeypatch: pytest.MonkeyPatch) -> None:
    """G08-verify-yes-or-in-rollback: ``screen=False`` prints nothing on ``out``; the record
    keeps the full rendering; line 1 stays the caller's."""
    world = one_table(monkeypatch, orders)
    code, text = world.verify(tables=ORDERS, screen=False)
    assert code == 1 and text == ""
    assert activity.kept_text().splitlines()[:2] == NEVER_WROTE[:2]
    assert activity.said_text() is None


# --------------------------------------------------------------------------- no question (decision 2)


class Estimating(Conn):
    """A target that answers the row estimates (pg_class), as estimated_rows reads them."""

    dialect = SimpleNamespace(is_mysql=False)

    def fetchall(self, sql: str, params: Any = ()) -> list[tuple[str, str, int]]:
        assert "pg_class" in sql
        return [("app", "categories", 1_204), ("app", "orders", 2_100_000), ("app", "refunds", 50)]


@pytest.mark.parametrize("gate", [Gate("ask", Tty("\n"), Tty()), Gate("ask", Tty("verify\n"), Tty()),
                                  Gate("preview"), GO], ids=["terminal-newline", "terminal-word", "no-terminal", "yes"])
def test_verify_asks_nothing_and_compares_at_once(monkeypatch: pytest.MonkeyPatch, gate: Gate) -> None:
    """In a terminal no preview and no question (a newline pasted after the command waits for
    the shell); without one it runs too (decision (b)); --yes changes nothing."""
    world = matching(monkeypatch)
    world.session.db = Estimating()
    code, text = world.verify(gate=gate)
    assert code == 0 and world.compared == KEYS and world.recorded == KEYS
    assert text == "done: 3 tables match DSQL\n"
    assert gate.mode != "ask" or gate.input.read() in ("\n", "verify\n")      # never read


def test_json_without_yes_compares(monkeypatch: pytest.MonkeyPatch) -> None:
    world = matching(monkeypatch)
    code, raw = world.verify(gate=Gate("preview"), as_json=True)
    document = json.loads(raw)
    assert code == 0 and world.compared == KEYS and document["ok"] is True and "previewed" not in raw


def test_run_verify_has_no_question_left() -> None:
    """The gate's default is GO (rollback's calls); run_verify calls no question of prompt."""
    assert inspect.signature(verify_cmd.run_verify).parameters["gate"].default is GO
    source = inspect.getsource(verify_cmd)
    assert "Type verify" not in source and "preview_then_ask" not in source and "_ask_first" not in source


# --------------------------------------------------------------------------- one row (--pk, G08-verify-pk)


def _row(monkeypatch: pytest.MonkeyPatch, report: RowReport, **options: Any) -> tuple[int, str]:
    World(monkeypatch, {}, [ORDERS])
    monkeypatch.setattr(verify_mod, "check_row", lambda **kw: report)
    cfg = SimpleNamespace(verify=SimpleNamespace(source_rps=5.0, chunk_rows=5000), target=SimpleNamespace(engine=PG))
    out = io.StringIO()
    code = verify_cmd.run_verify_row(cfg, SimpleNamespace(), table=ORDERS, pk=[report.key],  # type: ignore[arg-type]
                                     show_values=options.pop("show_values", False), out=out, **options)
    return int(code), out.getvalue()


NOW_NS = time.time_ns()


@pytest.mark.parametrize(("report", "code", "screen"), [
    (RowReport(ORDERS, "1", True, True, ["shipping_address"], None, False, 0, []), 1,
     ["differs: ecommerce.orders key 1; replication never wrote this row",
      "  ✗ column shipping_address differs",
      "",
      "next: [host] decide which side is right; read how:",
      "    dfr help verify_mismatch"]),
    (RowReport(ORDERS, "7", True, True, ["status"], (NOW_NS, False), False, 1, []), 1,
     [f"differs: ecommerce.orders key 7; replication wrote it at {verify_cmd._when(NOW_NS)}",
      "  ✗ column status differs",
      "  ! 1 later change of this row waits as a dead letter",
      "",
      "next: [host] see the changes not applied yet:",
      "    dfr admin dlq"]),
    (RowReport(ORDERS, "8", True, True, ["status", "total"], (NOW_NS, False), False, 0, []), 1,
     [f"differs: ecommerce.orders key 8; replication wrote it at {verify_cmd._when(NOW_NS)}",
      "  ✗ columns status, total differ",
      "",
      "next: [host] read what to do:",
      "    dfr help verify_mismatch"]),
    (RowReport(ORDERS, "5", True, False, [], None, True, 0, []), 1,
     ["differs: ecommerce.orders key 5; replication never wrote this row",
      "  ✗ the target lacks this row",
      "  ! a later change of this row is held, not applied yet",
      "",
      "next: [host] see the changes not applied yet:",
      "    dfr status"]),
    (RowReport(ORDERS, "900001", True, True, [], (NOW_NS, False), False, 0, []), 0,
     ["done: ecommerce.orders key 900001 matches DSQL"]),
    (RowReport(ORDERS, "404", False, False, [], None, False, 0, []), 0,
     ["done: ecommerce.orders key 404 is in neither DSQL nor the target"]),
], ids=["never-wrote", "dead-letter", "columns", "held", "match", "neither"])
def test_one_row_is_line_1_a_row_and_one_next(monkeypatch: pytest.MonkeyPatch, report: RowReport, code: int,
                                              screen: list[str]) -> None:
    got, text = _row(monkeypatch, report)
    assert (got, text.splitlines()) == (code, screen)
    assert activity.said_text() == screen[0]


def test_one_row_with_verbose_adds_its_table_and_values_stay_off_the_record(monkeypatch: pytest.MonkeyPatch) -> None:
    report = RowReport(ORDERS, "1", True, True, ["id"], None, False, 0, [("id", 1, 2)])
    table = ["  ecommerce.orders → ecommerce.orders  key 1",
             "  DSQL        present",
             "  target      present",
             "  watermark   none (never replicated)",
             "  hold        no · dead letters pending: 0",
             "  columns     differ: id"]
    _, text = _row(monkeypatch, report, verbose=True)
    assert text.splitlines()[2:10] == ["", *table, "  result      differs"]
    activity.reset()
    _, text = _row(monkeypatch, report, show_values=True)
    assert any(line.startswith("    id ") and "DSQL→target 1" in line for line in text.splitlines())
    kept = activity.kept_text()
    assert "DSQL→target" not in kept and "  columns     differ: id" in kept.splitlines()


def test_one_row_asks_nothing() -> None:
    """verify --pk only reads: its function takes no gate, and its handler refuses --yes."""
    from dsql_fallback_replicator.cli.main import parse_args
    from dsql_fallback_replicator.errors import ReplicatorError

    assert "gate" not in inspect.signature(verify_cmd.run_verify_row).parameters
    args = parse_args(["c.yaml", "verify", "--tables", "app.t", "--pk", "1", "--yes"])
    with pytest.raises(ReplicatorError) as refused:
        args.handler(args)
    assert "--yes" in f"{refused.value.what} {refused.value.why}"
