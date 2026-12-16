# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``dfr verify`` as it runs and as it ends (§3.9, D15, D34).

One line per table as it ends; in a terminal the table being compared every 5 s; a table that
could not be compared is one item and the others go on; Ctrl+C reports the tables done and names
the rest. By default the report is the verdict and the tables that need a look, each with its
command; ``--verbose`` adds the tables that match and the facts. It exits 0 when every table
matches, 1 when one differs, 3 when one could not be verified and none differs, 130 on Ctrl+C.
"""

from __future__ import annotations

import inspect
import io
import json
from collections.abc import Callable
from types import SimpleNamespace
from typing import Any, Optional

import pytest

from dsql_fallback_replicator import activity
from dsql_fallback_replicator.apply.encoding import EncodePolicy
from dsql_fallback_replicator.cli import verify_cmd
from dsql_fallback_replicator.cli.output import copy_marker, paint, plain, role_color
from dsql_fallback_replicator.cli.prompt import GO, Gate
from dsql_fallback_replicator.config.model import MappingConfig
from dsql_fallback_replicator.mapping.derive import derive_mappings
from dsql_fallback_replicator.supervisor import verify as verify_mod
from dsql_fallback_replicator.supervisor.verify import TableReport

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


# --------------------------------------------------------------------------- the screens


def test_the_default_screen_is_the_tables_lines_the_verdict_and_what_to_do(monkeypatch: pytest.MonkeyPatch) -> None:
    code, text = scripted(monkeypatch, lost).verify()
    assert code == 1                                            # a table differs: 1, whatever else (D15)
    assert text.splitlines() == [
        "verify: 3 tables, at most 5 DSQL queries per second (verify.source_rps)",
        "  app.categories  match · 1,204 rows · 2s",
        "  app.orders      3 missing · 1 different · 0 extra · 1,000,004 rows ·",
        "                  5m 12s",
        "  app.refunds     could not be verified: the connection to DSQL was lost",
        # An answer, not a failure (re-test Q-68); no count that is 0, and whether the replicator
        # wrote any of those rows, on the default screen (re-test P-13).
        "verify found 1 table that differs from DSQL, 1 could not be verified",
        "  ✗ app.orders   3 missing · 1 different (columns: status) · sample keys:",
        "                 9000001, …; none on a row the replicator wrote",
        "                 → if DSQL is right, make the target equal to it (the",
        "                   target's values are overwritten, NULLs included):",
        "    dfr admin resync --tables app.orders",
        "  ✗ app.refunds  could not be verified: the connection to DSQL was lost",
        "                 → run it again for this table:",
        "    dfr verify --tables app.refunds",
        "  · lag          a row changed in DSQL within the replication lag shows as",
        "                 a difference",
        "                 → to rule that out, compare it again, each read waiting",
        "                   for replication to catch up:",
        "    dfr verify --tables app.orders --wait-for-replication",
        "",
        "More: dfr verify --verbose (1 table matched)"]


def test_verbose_adds_the_tables_that_match_their_details_and_the_facts(monkeypatch: pytest.MonkeyPatch) -> None:
    code, text = scripted(monkeypatch, lost).verify(verbose=True)
    lines = text.splitlines()
    assert "  ✓ app.categories  match · 1,204 rows" in lines
    assert "                    differing columns: status (1)" in lines
    assert any(line.strip().startswith("sample keys (4 of 4): 9000001 (missing)") for line in lines)
    assert lines[-5:] == ["  rate        at most 5 DSQL queries per second (verify.source_rps)",
                          "  chunks      5,000 rows per comparison",
                          "  reads       compared without waiting for replication",
                          "  watermarks  complete: a key without one was never written by",
                          "              the replicator"]
    assert "More:" not in text


def test_verbose_has_no_title(monkeypatch: pytest.MonkeyPatch) -> None:
    """The title came after the tables' lines, right above the verdict (re-test P-18): verify's
    text has none. The JSON keeps the configuration."""
    world = scripted(monkeypatch, lost)
    monkeypatch.setattr(verify_cmd, "_config_label", lambda cfg: "/etc/dsql-fallback-replicator/config.yaml")
    _, text = world.verify(verbose=True)
    assert "config.yaml" not in text and not any(line.startswith("dfr ") for line in text.splitlines())
    _, raw = scripted(monkeypatch, lost).verify(as_json=True)
    assert json.loads(raw)["config"] == "/etc/dsql-fallback-replicator/config.yaml"


def test_the_default_item_says_whether_the_replicator_wrote_those_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    """Before an irreversible resync the default screen gave no ground for "which side is right":
    that no difference is on a row the replicator wrote was shown only with --verbose (re-test
    P-13, Q-69). Its paragraph stays 2 lines and fits 76 at the item's hang."""
    world = World(monkeypatch, {"app.orders": lambda v: TableReport(
        "app.orders", "app.orders", dsql_rows=573, rows_checked=573, complete=True, as_of_ts_ns=TS,
        extra_searched=True, different=572, written_checked=1, columns={"shipping_address": 572},
        samples=["1 (different: shipping_address)"])}, ["app.orders"])
    _, text = world.verify()
    lines = text.splitlines()
    at = next(i for i, line in enumerate(lines) if line.startswith("  ✗ app.orders"))
    assert lines[at:at + 2] == ["  ✗ app.orders  572 different (columns: shipping_address) · sample keys: 1,",
                                "                …; none on a row the replicator wrote"]
    assert lines[at + 2].strip().startswith("→ if DSQL is right, make the target equal to it")
    assert all(len(line) <= 76 for line in lines)
    assert text.count("none on a row the replicator wrote") == 1
    _, verbose = World(monkeypatch, world.script, ["app.orders"]).verify(verbose=True)
    assert verbose.count("none on a row the replicator wrote") == 1 and "never wrote" not in verbose


def test_a_clean_verify_is_one_line_per_table_and_the_verdict(monkeypatch: pytest.MonkeyPatch) -> None:
    world = World(monkeypatch, {k: (lambda v, k=k: match(k)) for k in KEYS})
    code, text = world.verify()
    assert code == 0
    assert text.splitlines()[-2:] == ["verify passed: 3 tables match DSQL",
                                      "More: dfr verify --verbose (3 tables matched)"]      # tables, not checks (S23)


# --------------------------------------------------------------------------- progress


def test_a_terminal_shows_the_table_being_compared_every_5_seconds(monkeypatch: pytest.MonkeyPatch) -> None:
    world = World(monkeypatch, {}, ["app.orders"])

    def chunks(verifier: Any) -> TableReport:
        report = TableReport("app.orders", "app.orders", dsql_rows=1_000_000)
        for rows in range(1, 9):                     # a chunk every 3 s
            world.clock.t += 3
            report.rows_checked = rows * 40_000
            verifier.on_chunk(report)
        return match("app.orders", 1_000_000)

    world.script["app.orders"] = chunks
    out = Tty()
    code, text = world.verify(out=out, progress=True)
    assert code == 0
    shown = [part for part in text.split("\r\x1b[K") if "comparing" in part]
    assert shown == ["  app.orders  comparing… 80,000 of about 1.0 M rows · 6s",       # at most every 5 s
                     "  app.orders  comparing… 160,000 of about 1.0 M rows · 12s",
                     "  app.orders  comparing… 240,000 of about 1.0 M rows · 18s",
                     "  app.orders  comparing… 320,000 of about 1.0 M rows · 24s"]
    # The table's line takes the progress line's place.
    assert "\r\x1b[K  app.orders  match · 1,000,000 rows · 24s\n" in text


def test_the_live_line_gives_the_table_s_place_and_its_time_left(monkeypatch: pytest.MonkeyPatch) -> None:
    """other6 of the 2026-12-09 CLI benchmark (D22): among several tables the line says which one
    it is (``[2/3]``), and once the table has taken a minute (and 10,000 rows) how long it has
    left at its rate, rounded up to 5 minutes: 520,000 rows in 65 s, 3.48 M left, 435 s, 10m."""
    keys = ["app.a", "app.orders", "app.z"]
    world = World(monkeypatch, {k: (lambda key: lambda v: match(key))(k) for k in keys}, keys)

    def chunks(verifier: Any) -> TableReport:
        report = TableReport("app.orders", "app.orders", dsql_rows=4_000_000)
        for rows in range(1, 14):                    # a chunk every 5 s, 40,000 rows each
            world.clock.t += 5
            report.rows_checked = rows * 40_000
            verifier.on_chunk(report)
        return match("app.orders", 4_000_000)

    world.script["app.orders"] = chunks
    code, text = world.verify(out=Tty(), progress=True)
    shown = [part for part in text.split("\r\x1b[K") if part.startswith("  app.orders  [2/3]  ")]
    assert len(shown) == 13
    assert shown[0] == "  app.orders  [2/3]  comparing… 40,000 of about 4.0 M rows · 5s"
    assert shown[-3] == "  app.orders  [2/3]  comparing… 440,000 of about 4.0 M rows · 55s"        # not before 60 s
    # Over 76 columns with the time left: comparing… goes first.
    assert shown[-1] == "  app.orders  [2/3]  520,000 of about 4.0 M rows · 1m 5s · about 10m left"


def test_a_long_name_drops_the_time_left_before_the_line_is_cut() -> None:
    screen = verify_cmd._Screen(io.StringIO(), ["app.order_items_reg", "app.b"], enabled=True, terminal=True,
                                clock=lambda: 0.0)
    screen.start("app.order_items_reg")
    line = screen.line(TableReport("t", "t", dsql_rows=4_000_000, rows_checked=1_200_000), 190.0)
    assert len(line) <= 76 and "left" not in line and line.endswith("3m 10s") and "comparing… " in line


def test_one_row_is_a_row(monkeypatch: pytest.MonkeyPatch) -> None:
    """No "1 rows" on a screen (STYLE rule 3, the 2026-12-07 output review): the table's line,
    the progress line (its noun agrees with the total) and the item with --verbose."""
    world = World(monkeypatch, {}, ["app.orders"])

    def chunks(verifier: Any) -> TableReport:
        report = TableReport("app.orders", "app.orders", dsql_rows=1)
        world.clock.t += 6
        verifier.on_chunk(report)
        return match("app.orders", 1)

    world.script["app.orders"] = chunks
    out = Tty()
    code, text = world.verify(out=out, progress=True, verbose=True)
    assert code == 0
    assert "  app.orders  comparing… 0 of about 1 row · 6s" in text.split("\r\x1b[K")
    assert "\r\x1b[K  app.orders  match · 1 row · 6s\n" in text and "  ✓ app.orders  match · 1 row\n" in text
    assert "1 rows" not in text


def test_without_a_terminal_there_is_no_progress_line(monkeypatch: pytest.MonkeyPatch) -> None:
    world = World(monkeypatch, {}, ["app.orders"])

    def chunks(verifier: Any) -> TableReport:
        report = TableReport("app.orders", "app.orders", dsql_rows=1_000_000)
        for rows in range(1, 9):
            world.clock.t += 3
            report.rows_checked = rows * 40_000
            verifier.on_chunk(report)
        return match("app.orders", 1_000_000)

    world.script["app.orders"] = chunks
    code, text = world.verify(progress=False)
    assert "comparing" not in text and "\r" not in text


# --------------------------------------------------------------------------- errors, Ctrl+C, exit codes


def test_a_table_that_cannot_be_compared_lets_the_rest_go_on(monkeypatch: pytest.MonkeyPatch) -> None:
    world = World(monkeypatch, {"app.categories": lambda v: match("app.categories"), "app.orders": lost,
                                "app.refunds": lambda v: match("app.refunds")})
    code, text = world.verify()
    assert world.compared == KEYS and world.recorded == ["app.categories", "app.refunds"]
    assert code == verify_cmd.NOT_VERIFIED == 3                        # none differs (D15)
    assert "verify cannot tell: 1 table could not be verified" in text.splitlines()


def test_a_difference_is_an_answer_and_only_cannot_tell_is_painted(monkeypatch: pytest.MonkeyPatch) -> None:
    """A difference is what verify is for (exit 1): its verdict has no outcome phrase, and its ✗
    items are red (``verify failed`` painted it a failure, re-test Q-68). Exit 3, which could not
    tell, is ``verify cannot tell:`` (STYLE rule 5), painted a failure."""
    world = World(monkeypatch, {"app.categories": lambda v: match("app.categories"),
                                "app.orders": lambda v: differs("app.orders"),
                                "app.refunds": lambda v: match("app.refunds")})
    code, text = world.verify(gate=Gate("go", color=True))
    assert code == 1 and "verify found 1 table that differs from DSQL" in text.splitlines()      # unpainted
    world = World(monkeypatch, {"app.categories": lambda v: match("app.categories"), "app.orders": lost,
                                "app.refunds": lambda v: match("app.refunds")})
    code, text = world.verify(gate=Gate("go", color=True))
    painted = f"verify {paint('cannot tell', role_color('fail'), enabled=True)}: 1 table could not be verified"
    assert code == 3 and painted in text.splitlines()
    assert "verify cannot tell: 1 table could not be verified" in plain(text).splitlines()


def test_a_connection_that_stops_answering_ends_the_run_and_names_the_rest(monkeypatch: pytest.MonkeyPatch) -> None:
    world = World(monkeypatch, {"app.categories": lost, "app.orders": lambda v: match("app.orders"),
                                "app.refunds": lambda v: match("app.refunds")})
    world.session.dsql.answers = False
    code, text = world.verify()
    assert world.compared == ["app.categories"] and code == 3
    lines = text.splitlines()
    assert "verify cannot tell: 3 tables could not be verified" in lines
    assert lines[6:10] == ["  ✗ not verified    2 tables not compared: a connection stopped answering",
                           "                    after the error on app.categories",
                           "                    → verify them once DSQL and the target answer:",
                           "    dfr verify --tables app.orders,app.refunds"]


def test_ctrl_c_reports_the_tables_done_and_names_the_rest(monkeypatch: pytest.MonkeyPatch) -> None:
    def interrupted(verifier: Any) -> TableReport:
        raise KeyboardInterrupt

    world = World(monkeypatch, {"app.categories": lambda v: differs("app.categories"), "app.orders": interrupted,
                                "app.refunds": lambda v: match("app.refunds")})
    code, text = world.verify(rps=2.0, chunk_rows=100)
    assert code == 130 and world.compared == ["app.categories", "app.orders"]
    lines = text.splitlines()
    assert "interrupted: 1 of 3 tables done" in lines
    assert "    dfr admin resync --tables app.categories" in lines       # what it found still counts
    # The rest with the options given, so the same check goes on: wrapped, one block to copy (R-A).
    assert lines[-7:-1] == ["", "next: verify the rest:",
                            copy_marker(2, indent=2),
                            "    dfr verify --tables app.orders,app.refunds --chunk-rows 100 \\",
                            "      --max-dsql-qps 2",
                            copy_marker(None, indent=2)]
    assert lines[-1] == "More: dfr verify --chunk-rows 100 --max-dsql-qps 2 --verbose"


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
    assert "verify:" not in text                                      # no progress lines in the JSON


def test_every_command_it_prints_runs_as_printed() -> None:
    options = verify_cmd.Options(chunk_rows=100, rps=2.5, as_of_replicated=True, extra=False)
    commands = [options.command(KEYS), options.command(None, "--verbose"), options.command(["app.t"], wait=False)]
    assert [c.text for c in commands] == [
        "dfr verify --tables app.categories,app.orders,app.refunds --chunk-rows 100 --max-dsql-qps 2.5 "
        "--wait-for-replication --skip-extra-rows",
        "dfr verify --chunk-rows 100 --max-dsql-qps 2.5 --wait-for-replication --skip-extra-rows --verbose",
        "dfr verify --tables app.t --chunk-rows 100 --max-dsql-qps 2.5 --skip-extra-rows"]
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
    def interrupted(verifier: Any) -> TableReport:
        raise KeyboardInterrupt

    world = World(monkeypatch, {"app.categories": lambda v: match("app.categories"), "app.orders": interrupted,
                                "app.refunds": lambda v: match("app.refunds")})
    out = io.StringIO()
    with pytest.raises(KeyboardInterrupt):
        world.verify(as_json=True, out=out)
    document = json.loads(out.getvalue())
    assert document["interrupted"] is True and document["ok"] is False
    assert [t["table"] for t in document["tables"]] == ["app.categories"]
    assert document["not_compared"] == ["app.orders", "app.refunds"]


# --------------------------------------------------------------------------- the question (S38, S5)


class Estimating(Conn):
    """A target that answers the row estimates (pg_class), as estimated_rows reads them."""

    dialect = SimpleNamespace(is_mysql=False)

    def fetchall(self, sql: str, params: Any = ()) -> list[tuple[str, str, int]]:
        assert "pg_class" in sql
        return [("app", "categories", 1_204), ("app", "orders", 2_100_000), ("app", "refunds", 50)]


@pytest.fixture
def _no_notes() -> Any:
    yield
    activity._notes.clear()


def matching(monkeypatch: pytest.MonkeyPatch) -> World:
    return World(monkeypatch, {k: (lambda key: lambda v: match(key))(k) for k in KEYS})


def asking(answers: str) -> tuple[Gate, Tty]:
    out = Tty()
    return Gate("ask", Tty(answers), out), out


@pytest.mark.usefixtures("_no_notes")
def test_in_a_terminal_verify_says_what_it_compares_and_asks_verify(monkeypatch: pytest.MonkeyPatch) -> None:
    """§7.4: the tables, the target's row estimate and the time at the rate, what it records, then
    the word; typed, it compares as before."""
    world = matching(monkeypatch)
    world.session.db = Estimating()
    gate, out = asking("verify\n")
    code, _ = world.verify(gate=gate, out=out)
    text = out.getvalue()
    assert code == 0 and world.compared == KEYS and world.recorded == KEYS
    # S14: a record, not a write of the tables, in words without the state's schema; the header
    # that said the same again after the question is gone.
    assert text.startswith(
        "verify: compare 3 tables with DSQL now:\n"                     # at its clause (V2-03)
        "about 2.1 M rows, 5m 38s at 5 DSQL queries per second\n"
        "would change: only the record of each table's result on the target (status\n"
        "  and the rollback trust a match); no table's rows\n"            # under its heading (V2-05)
        "\n"                                                             # before the question (V2-04)
        "Type verify to compare them:   app.categories  match · 1,204 rows · 0s\n")
    assert "_dfr_meta" not in text and "verify: 3 tables, at most" not in text
    # The fake terminal does not echo the answer: the question's line runs on into the first table's.
    assert all(len(line) <= 76 for line in text.splitlines() if not line.startswith("Type verify"))


class Large(Estimating):
    """A target whose row estimates make a comparison of about 24 minutes at 5 queries a second."""

    def fetchall(self, sql: str, params: Any = ()) -> list[tuple[str, str, int]]:
        return [("app", "categories", 1_204), ("app", "orders", 9_000_000), ("app", "refunds", 50)]


# The estimate to the nearest 5 minutes, and the command that starts tmux (D-UX-11).
LONG = ["  ! about 25m for 9.0 M rows: a closed Session Manager tab stops it; run it",
        "    inside tmux, which this starts (runbook, Infrastructure):",
        "    sudo dnf install -y tmux && tmux"]


@pytest.mark.usefixtures("_no_notes")
@pytest.mark.parametrize("terminal", [True, False])
def test_a_verify_estimated_over_15_minutes_says_where_to_run_it(monkeypatch: pytest.MonkeyPatch,
                                                                terminal: bool) -> None:
    """other17 of the 2026-12-09 CLI benchmark (D40): a comparison the estimate puts over 15 minutes
    (verify_cmd.LONG_VERIFY_SECONDS) outlasts a Session Manager tab's trust: one ! line after what it
    records, its time the verdict's, and no question added; the preview without a terminal has it
    too, and the document's sections."""
    world = matching(monkeypatch)
    world.session.db = Large()
    if terminal:
        gate, out = asking("no\n")
        code, _ = world.verify(gate=gate, out=out)
        text = out.getvalue()
        assert code == 0 and text.count("Type verify") == 1
    else:
        code, text = world.verify(gate=Gate("preview"))
        assert code == 2
    lines = text.splitlines()
    assert "about 9.0 M rows, 24m 2s at 5 DSQL queries per second" in lines
    start = lines.index(LONG[0])
    assert lines[start - 1] == "" and lines[start:start + 3] == LONG and lines[start + 3] == ""
    assert lines[start - 2] == "  and the rollback trust a match); no table's rows"
    assert all(len(line) <= 76 for line in lines if not line.startswith("Type verify"))
    assert world.compared == [] and "(runbook, Infrastructure)" in text
    if not terminal:
        _, raw = world.verify(gate=Gate("preview"), as_json=True)
        assert {"title": "", "lines": LONG} in json.loads(raw)["sections"]


@pytest.mark.usefixtures("_no_notes")
def test_a_shorter_verify_and_one_without_estimates_say_nothing_of_it(monkeypatch: pytest.MonkeyPatch) -> None:
    """D40: 5m 38s, and a target without row estimates (the rate only), get no ! line; the limit is
    more than 15 minutes, not 15 itself."""
    world = matching(monkeypatch)
    world.session.db = Estimating()
    _, text = world.verify(gate=Gate("preview"))
    assert "5m 38s" in text and "!" not in text and "tmux" not in text
    world.session.db = Conn()
    _, text = world.verify(gate=Gate("preview"))
    assert "at most 5 DSQL queries per second" in text and "tmux" not in text
    assert verify_cmd.LONG_VERIFY_SECONDS == 900
    assert verify_cmd.long_verify_lines((10_000, 900.0), width=76) == []
    assert verify_cmd.long_verify_lines(None, width=76) == []
    assert verify_cmd.long_verify_lines((10_000, 901.0), width=76)[0].startswith("  ! about 15m for 10,000 rows: ")
    assert verify_cmd.long_verify_lines((10_000, 3_725.0), width=76)[0].startswith("  ! about 1h for 10,000 rows: ")


@pytest.mark.usefixtures("_no_notes")
@pytest.mark.parametrize("answer", ["", "yes", "Verify", "y"])
def test_not_typing_verify_compares_and_records_nothing(monkeypatch: pytest.MonkeyPatch, answer: str) -> None:
    world = matching(monkeypatch)
    gate, out = asking(f"{answer}\n")
    code, _ = world.verify(gate=gate, out=out)
    assert code == 0 and world.compared == [] and world.recorded == []
    assert out.getvalue().endswith("Type verify to compare them: nothing changed: verify was not typed\n")
    assert activity._notes == ["declined at the prompt"]
    gate, out = asking(f"{answer}\n")
    world.verify(tables="app.orders", gate=gate, out=out)          # one table: "it" (S14)
    assert out.getvalue().endswith("Type verify to compare it: nothing changed: verify was not typed\n")


@pytest.mark.usefixtures("_no_notes")
@pytest.mark.parametrize(("tables", "command"), [(None, "dfr verify --yes"),
                                                 ("app.orders", "dfr verify --tables app.orders --yes")])
def test_without_a_terminal_verify_is_previewed_and_exits_2(monkeypatch: pytest.MonkeyPatch, tables: Optional[str],
                                                            command: str) -> None:
    """No terminal and no --yes (S5): the preview, the command with --yes marked confirmed, exit
    2 (it compared without a question before); nothing compared or recorded."""
    world = matching(monkeypatch)
    code, text = world.verify(tables=tables, gate=Gate("preview"))
    assert code == 2 and world.compared == [] and world.recorded == []
    assert text.startswith("dry run: nothing changed; verify:\ncompare ")
    assert text.endswith(f"next: compare {'it' if tables else 'them'}, confirmed:\n    {command}\n")
    assert rendered_problems(text, strict_width=True) == []
    code, raw = world.verify(tables=tables, gate=Gate("preview"), as_json=True)
    document = json.loads(raw)
    assert (code, document["exit_code"], document["data"]) == (2, 2, {"previewed": True})
    assert document["next"]["commands"] == [{"text": command, "where": "host", "confirmed": True}]
    assert world.compared == []


@pytest.mark.usefixtures("_no_notes")
def test_json_in_a_terminal_asks_nothing_and_is_previewed(monkeypatch: pytest.MonkeyPatch) -> None:
    world = matching(monkeypatch)
    gate, out = asking("verify\n")
    code, _ = world.verify(gate=gate, out=out, as_json=True)
    assert code == 2 and world.compared == [] and "Type verify" not in out.getvalue()
    assert json.loads(out.getvalue())["data"] == {"previewed": True}


def test_yes_and_the_rollbacks_own_calls_ask_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    """The gate's default is GO: --yes, and run_verify from rollback (D36's step 2, --verify)."""
    assert inspect.signature(verify_cmd.run_verify).parameters["gate"].default is GO
    world = matching(monkeypatch)
    code, text = world.verify(gate=GO)
    assert code == 0 and world.compared == KEYS and "Type" not in text


def test_one_row_asks_nothing() -> None:
    """verify --pk only reads: its function takes no gate, and its handler refuses --yes."""
    from dsql_fallback_replicator.cli.main import parse_args
    from dsql_fallback_replicator.errors import ReplicatorError

    assert "gate" not in inspect.signature(verify_cmd.run_verify_row).parameters
    args = parse_args(["c.yaml", "verify", "--tables", "app.t", "--pk", "1", "--yes"])
    with pytest.raises(ReplicatorError) as refused:
        args.handler(args)
    assert "--yes" in f"{refused.value.what} {refused.value.why}"
