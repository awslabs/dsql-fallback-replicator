# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""init's two phases against real databases (design S14, S33, §3.5, §7.1).

The check phase writes nothing: a recorder on every connection (the target's admin and run
accounts, the DSQL stand-in and the fake DSQL's canary) sees only reads and session settings, and
the target is as it was. In a terminal, init shows what it would change, the MySQL triggers by
name, before the question, and drops them only after the word; a trigger created while the
question waits changes the digest, and init then writes nothing. The apply phase begins with the
DSQL canary: a DSQL role that cannot create it stops init before anything is written to the
target.
"""

from __future__ import annotations

import io
import re
from collections.abc import Callable, Iterator
from dataclasses import replace
from typing import Any, Optional

import psycopg
import pytest

from dsql_fallback_replicator import readonly, version
from dsql_fallback_replicator.cli.init_cmd import InitOptions, init_report, run_init
from dsql_fallback_replicator.cli.output import NO_TERMINAL
from dsql_fallback_replicator.cli.prompt import Gate
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.meta import schema
from dsql_fallback_replicator.target.db import TargetDb

from . import conftest
from .conftest import DbTarget, FakeAws, FakeDsql, make_services, open_db, with_cutover
from .test_baseline import Setup

pytestmark = pytest.mark.integration

FIRST = InitOptions(forward_cdc_stopped=True)
DROP = {"policy": {"triggers": "drop-and-restore"}}
# What the check phase may send: reads, and the replicator's account's session settings
# (apply_session).
READS = frozenset({"SELECT", "WITH", "SHOW", "EXPLAIN", "TABLE", "VALUES", "DESCRIBE", "DESC", "SET"})
_FIRST_WORD = re.compile(r"[\s(]*([A-Za-z]+)")


def first_keyword(sql: str) -> str:
    """``SELECT`` for ``  (select 1)``; empty when the text starts with no word (the recorder's own:
    TargetDb no longer sorts statements by their first word, s2-readonly-fix)."""
    found = _FIRST_WORD.match(sql)
    return found.group(1).upper() if found else ""


class Recorder:
    """Every statement sent on a TargetDb or the fake DSQL's canary, and every commit with what its
    transaction sent."""

    def __init__(self) -> None:
        self.statements: list[tuple[str, str]] = []
        self.commits: list[tuple[str, frozenset[str]]] = []
        self._open: dict[int, set[str]] = {}

    def sent(self, db: Any, sql: str) -> None:
        self.statements.append((str(getattr(db, "description", "?")), sql))
        self._open.setdefault(id(db), set()).add(first_keyword(sql))

    def committed(self, db: Any) -> None:
        self.commits.append((str(getattr(db, "description", "?")), frozenset(self._open.pop(id(db), set()))))

    def ended(self, db: Any) -> None:
        self._open.pop(id(db), None)

    @property
    def writes(self) -> list[tuple[str, str]]:
        return [(where, sql) for where, sql in self.statements if first_keyword(sql) not in READS]

    @property
    def writing_commits(self) -> list[tuple[str, frozenset[str]]]:
        return [(where, sent) for where, sent in self.commits if not sent <= READS]


@pytest.fixture
def recorder(monkeypatch: pytest.MonkeyPatch) -> Recorder:
    rec = Recorder()
    run, send, commit, rollback = TargetDb._run, TargetDb.send, TargetDb.commit, TargetDb.rollback
    canary_execute, canary_fetchone = conftest.FakeDsqlConnection.execute, conftest.FakeDsqlConnection.fetchone

    def recorded_run(self: TargetDb, sql: str, params: Any, fetch: bool) -> Any:
        rec.sent(self, sql)
        return run(self, sql, params, fetch)

    def recorded_send(self: TargetDb, sql: str, params: Any = (), *, fetch: bool = False) -> Any:
        rec.sent(self, sql)
        return send(self, sql, params, fetch=fetch)

    def recorded_commit(self: Any) -> None:
        rec.committed(self)
        commit(self)

    def recorded_rollback(self: Any) -> None:
        rec.ended(self)
        rollback(self)

    def recorded_canary(self: Any, sql: str, params: Any = ()) -> int:
        rec.sent(self, sql)
        return canary_execute(self, sql, params)

    def recorded_canary_read(self: Any, sql: str, params: Any = ()) -> Any:
        if conftest._canary_sql(sql, params):
            rec.sent(self, sql)
        return canary_fetchone(self, sql, params)

    monkeypatch.setattr(TargetDb, "_run", recorded_run)
    monkeypatch.setattr(TargetDb, "send", recorded_send)
    monkeypatch.setattr(TargetDb, "commit", recorded_commit)
    monkeypatch.setattr(TargetDb, "rollback", recorded_rollback)
    monkeypatch.setattr(conftest.FakeDsqlConnection, "execute", recorded_canary)
    monkeypatch.setattr(conftest.FakeDsqlConnection, "fetchone", recorded_canary_read)
    monkeypatch.setattr(conftest.FakeDsqlConnection, "commit", lambda self: rec.committed(self) or (
        self.real.commit() if self.real is not None else None))
    return rec


@pytest.fixture
def setup(target: DbTarget) -> Iterator[Setup]:
    s = Setup(target)
    before = None
    if target.engine == "aurora-mysql":
        db = open_db(target)
        before = db.fetchone("SELECT @@GLOBAL.log_bin_trust_function_creators")
        db.execute("SET GLOBAL log_bin_trust_function_creators = 1")   # rollback re-creates triggers
        db.close()
    try:
        yield s
    finally:
        s.drop()
        if before is not None:
            db = open_db(target)
            db.execute(f"SET GLOBAL log_bin_trust_function_creators = {int(before[0])}")
            db.close()


def _services(setup: Setup, dsql: Optional[FakeDsql] = None, aws: Optional[FakeAws] = None) -> Any:
    return make_services(setup.target, aws=aws or setup.aws, dsql=dsql or FakeDsql(standin=setup.dsql))


def _config(setup: Setup, **sections: Any) -> Any:
    return with_cutover(setup.target.config(**DROP, **sections))


def _trigger(setup: Setup, name: str = "orders_bi", table: str = "orders") -> None:
    if setup.target.engine == "aurora-mysql":
        setup.target_sql(f"CREATE TRIGGER {{s}}.{name} BEFORE INSERT ON {{s}}.{table} FOR EACH ROW "
                         "SET NEW.qty = NEW.qty + 1000" if table == "orders" else
                         f"CREATE TRIGGER {{s}}.{name} BEFORE UPDATE ON {{s}}.{table} FOR EACH ROW "
                         "SET NEW.name = NEW.name")
    else:
        setup.target_sql("CREATE FUNCTION {s}.bump() RETURNS trigger LANGUAGE plpgsql AS "
                         "$$ BEGIN RETURN NEW; END $$",
                         f"CREATE TRIGGER {name} BEFORE INSERT ON {{s}}.{table} FOR EACH ROW "
                         "EXECUTE FUNCTION {s}.bump()")


def _state(setup: Setup) -> dict[str, Any]:
    """What a write would change: _dfr_meta's version and its status rows, the triggers."""
    db = open_db(setup.target)
    try:
        version_found = schema.schema_version(db)
        db.rollback()
        status = []
        if version_found:
            status = sorted(str(r[0]) for r in db.fetchall(
                f"SELECT cache_key FROM {db.dialect.meta('status_cache')}"))
            db.rollback()
        if setup.target.engine == "aurora-mysql":
            rows = db.fetchall("SELECT trigger_name FROM information_schema.triggers WHERE trigger_schema = %s",
                               (setup.schema,))
        else:
            rows = db.fetchall("SELECT tgname::text FROM pg_trigger t JOIN pg_class c ON c.oid = t.tgrelid "
                               "JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = %s "
                               "AND NOT t.tgisinternal", (setup.schema,))
        db.rollback()
    finally:
        db.close()
    return {"version": version_found, "status": status, "triggers": sorted(str(r[0]) for r in rows)}


def _check_phase(setup: Setup, dsql: FakeDsql, recorder: Recorder) -> Any:
    recorder.statements.clear()
    recorder.commits.clear()
    return init_report(_config(setup), _services(setup, dsql), config_label="t.yaml", options=FIRST, phase="check")


# --------------------------------------------------------------------------- the check phase writes nothing


@pytest.mark.parametrize("state", ["fresh", "prepared", "triggers"])
def test_the_check_phase_writes_nothing(setup: Setup, recorder: Recorder, state: str) -> None:
    dsql = FakeDsql(standin=setup.dsql)
    if state == "prepared":
        report = init_report(_config(setup), _services(setup, dsql), config_label="t.yaml", options=FIRST)
        assert report.exit_code == ExitCode.OK, report.verdict_line
    if state == "triggers":
        _trigger(setup)
    before, canary = _state(setup), dsql.table
    report = _check_phase(setup, dsql, recorder)
    assert report.exit_code == ExitCode.OK and report.data["phase"] == "check", report.verdict_line
    assert report.verdict_line.startswith("init would pass"), report.verdict_line
    assert recorder.statements, "nothing was recorded"
    assert recorder.writes == [] and recorder.writing_commits == []
    assert _state(setup) == before and dsql.table is canary
    changes = [(c["where"], c["what"]) for c in report.data["would_change"]]
    place = setup.target.config().target.place()          # the target as init names it (re-test P-6)
    if state in ("fresh", "triggers"):
        assert ("DSQL", "create the schema dfr and its canary table dfr._dfr_canary") in changes
        assert (place, f"create _dfr_meta (schema version {schema.latest_version()})") in changes
        assert (place, "record the stream identity") in changes
    else:
        assert not any(where == "DSQL" for where, _ in changes)
        assert not any("_dfr_meta" in what for _, what in changes)
    triggers = [c for c in report.data["would_change"] if c["what"].startswith("save and drop")]
    if state == "triggers" and setup.target.engine == "aurora-mysql":
        assert [t["names"] for t in triggers] == [[f"{setup.schema}.orders_bi"]]      # schema.trigger (P-27)
    else:
        assert triggers == []
    assert report.sections[0][0] == "init would change:"


def test_the_check_phase_in_the_read_only_mode_refuses_nothing(setup: Setup) -> None:
    """dfr check runs init's check phase in the read-only mode (S2): read-only sessions, and nothing
    of it is refused, the replicator's account's session settings included (O2 B12)."""
    dsql = FakeDsql(standin=setup.dsql)
    services = _services(setup, dsql)
    version.build_id()                          # main does this before the mode (O2 A1)
    for _ in ("fresh", "prepared"):
        readonly.enter("check")
        try:
            report = init_report(_config(setup), services, config_label="t.yaml", options=FIRST, phase="check")
        finally:
            leave_refusals = list(readonly.refusals)
            readonly.leave()
        assert report.exit_code == ExitCode.OK, report.verdict_line
        assert leave_refusals == []
        assert init_report(_config(setup), services, config_label="t.yaml", options=FIRST).exit_code == 0


# --------------------------------------------------------------------------- the question


class Answer(io.StringIO):
    """A terminal's input: ``before`` runs when init reads the answer (the question waits)."""

    def __init__(self, word: str, before: Callable[[], None] = lambda: None) -> None:
        super().__init__()
        self.word, self.before, self.read = word, before, 0

    def readline(self, *args: Any) -> str:
        self.read += 1
        self.before()
        return self.word + "\n"

    def isatty(self) -> bool:
        return True


def _ask(setup: Setup, answer: Answer, *, aws: Optional[FakeAws] = None) -> tuple[int, str, str]:
    out, screen = io.StringIO(), io.StringIO()
    code = run_init(_config(setup), _services(setup, aws=aws), config_label="t.yaml", out=out,
                    options=InitOptions(), gate=Gate("ask", answer, screen))
    return code, screen.getvalue(), out.getvalue()


def test_the_triggers_are_named_before_the_question_and_dropped_after_the_word(mysql_target: DbTarget) -> None:
    setup = Setup(mysql_target)
    db = open_db(mysql_target)
    trust = db.fetchone("SELECT @@GLOBAL.log_bin_trust_function_creators")
    db.execute("SET GLOBAL log_bin_trust_function_creators = 1")
    db.close()
    try:
        _trigger(setup)
        seen: list[dict[str, Any]] = []
        code, screen, out = _ask(setup, Answer("yes", lambda: seen.append(_state(setup))))
        assert code == ExitCode.OK, screen + out
        flat = " ".join(screen.split())
        assert "init would change:" in screen and "save and drop 1 MySQL trigger (a rollback creates it again)" in flat
        assert f"{setup.schema}.orders_bi" in screen
        assert ("Type yes to confirm the migration has finished and make the changes above, or press Enter to "
                "stop:") in flat
        # While the question waited, nothing had been written.
        assert seen == [{"version": 0, "status": [], "triggers": ["orders_bi"]}]
        after = _state(setup)
        assert after["triggers"] == [] and after["version"] == schema.latest_version() and "init" in after["status"]
        assert "✓ migration complete (confirmed)" not in out           # the default screen: the verdict
        assert out.splitlines()[1].startswith("init passed")          # after the title (not the service's file)
    finally:
        setup.drop()
        db = open_db(mysql_target)
        db.execute(f"SET GLOBAL log_bin_trust_function_creators = {int(trust[0])}")
        db.close()


def test_a_trigger_created_while_the_question_waits_changes_the_digest(mysql_target: DbTarget) -> None:
    setup = Setup(mysql_target)
    db = open_db(mysql_target)
    trust = db.fetchone("SELECT @@GLOBAL.log_bin_trust_function_creators")
    db.execute("SET GLOBAL log_bin_trust_function_creators = 1")
    db.close()
    try:
        _trigger(setup)
        code, screen, out = _ask(setup, Answer("yes", lambda: _trigger(setup, "users_bu", "users")))
        assert code == 2, screen + out
        flat = " ".join(out.split())
        assert "what init would change changed since it was shown; nothing was written" in flat
        assert "init would change now:" in out and f"{setup.schema}.users_bu" in out    # schema.trigger (P-27)
        assert _state(setup) == {"version": 0, "status": [], "triggers": ["orders_bi", "users_bu"]}
    finally:
        setup.drop()
        db = open_db(mysql_target)
        db.execute(f"SET GLOBAL log_bin_trust_function_creators = {int(trust[0])}")
        db.close()


def test_start_s_check_child_and_its_init_child_agree_on_the_digest(setup: Setup) -> None:
    """dfr start shows the list of its check child (no --confirm-migration-complete: start asks
    it), then runs init with the migration confirmed and --expect the digest shown (S33): the
    migration's item does not change the list, so the first start goes on."""
    if setup.target.engine == "aurora-mysql":
        _trigger(setup)
    before = _state(setup)
    services = _services(setup)
    shown = init_report(_config(setup), services, config_label="t.yaml", options=InitOptions(again="start"),
                        phase="check", counts=False)
    assert shown.data["blocked"] is True, shown.verdict_line            # only the migration's item
    assert {c.code for c in shown.checks if c.state == "fail"} == {"migration_not_confirmed"}
    assert _state(setup) == before
    out = io.StringIO()
    code = run_init(_config(setup), services, config_label="t.yaml", out=out,
                    options=replace(FIRST, again="start"), expect=str(shown.data["digest"]))
    assert code == ExitCode.OK, out.getvalue()
    assert _state(setup)["triggers"] == [] or setup.target.engine != "aurora-mysql"


def test_declined_and_without_a_terminal_nothing_is_written(setup: Setup) -> None:
    code, screen, out = _ask(setup, Answer(""))
    assert code == ExitCode.OK and out == ""
    assert screen.endswith("cancelled: nothing changed (got an empty line, not yes)\n"), screen
    assert _state(setup)["version"] == 0
    out = io.StringIO()
    code = run_init(_config(setup), _services(setup), config_label="t.yaml", out=out, options=InitOptions(),
                    gate=Gate("preview", out=out))
    assert code == 2
    # Line 1 the dry run and why (after the title: not the service's file), the verdict under it.
    assert f"{NO_TERMINAL}\ninit would pass" in out.getvalue()
    assert "    dfr init --confirm-migration-complete --yes" in out.getvalue().splitlines()
    assert _state(setup)["version"] == 0


def test_a_failing_check_phase_asks_nothing(setup: Setup) -> None:
    aws = FakeAws()
    aws.kinesis = replace(aws.kinesis, status="CREATING")
    answer = Answer("yes")
    code, screen, out = _ask(setup, answer, aws=aws)
    assert code == ExitCode.RUNTIME_ERROR and answer.read == 0 and screen == ""
    assert out.splitlines()[1] == "init failed: 1 item blocks it", out
    assert _state(setup)["version"] == 0


# --------------------------------------------------------------------------- the apply phase


class NoInsertDsql(FakeDsql):
    """A DSQL role without CREATE and INSERT on the canary's schema."""

    def connect(self, cfg: Any) -> Any:
        connection = super().connect(cfg)
        execute = connection.execute

        def refused(sql: str, params: Any = ()) -> int:
            if conftest._canary_sql(sql, params) and not sql.startswith("UPDATE"):
                raise psycopg.errors.InsufficientPrivilege("permission denied for schema dfr")
            return execute(sql, params)

        connection.execute = refused
        return connection


def test_a_dsql_role_that_cannot_create_the_canary_stops_before_the_target(setup: Setup) -> None:
    out = io.StringIO()
    code = run_init(_config(setup), _services(setup, NoInsertDsql(standin=setup.dsql)), config_label="t.yaml",
                    out=out, options=FIRST)
    text = out.getvalue()
    assert code == ExitCode.RUNTIME_ERROR, text
    lines = text.splitlines()
    assert lines[1] == "init stopped: canary", text                # after the title
    assert "cannot prepare dfr._dfr_canary: permission denied for schema dfr" in " ".join(text.split())
    at = lines.index("written before it stopped:")
    assert lines[at + 1] == "  nothing"
    assert _state(setup) == {"version": 0, "status": [], "triggers": []}
