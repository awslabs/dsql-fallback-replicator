# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``admin state drop`` and the teardown's drop on a database dfr did not make (batch F,
target.existing; the no-clone spec's NC-45, NC-64 to NC-66): another setup's ``_dfr_meta`` is
refused; saved triggers are dropped only once their statements file holds each (``--force``,
never a typed ``yes``); the teardown's drop creates them again as their definers first; on
PostgreSQL nothing an object outside ``_dfr_meta`` depends on is dropped. Clone mode is as before
(test_state_drop.py)."""

from __future__ import annotations

import stat
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Optional

import pytest

from dsql_fallback_replicator import host_state
from dsql_fallback_replicator.cli import admin_meta
from dsql_fallback_replicator.config import ReplicatorConfig
from dsql_fallback_replicator.errors import ConfigError, ReplicatorError
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.target.triggers import RestoreAction, SavedTrigger

from .test_state_drop import Dsql, Meta, _drop
from .test_frozen_target import ARN

EXISTING = "reporting-db"
HOST = "reporting-db.cluster-c1a2b3c4d5e6.ap-northeast-2.rds.amazonaws.com"
CONFIG = "/etc/dsql-fallback-replicator/config.yaml"


def existing_config(engine: str = "aurora-mysql") -> ReplicatorConfig:
    return ReplicatorConfig.model_validate({
        "source": {"cluster_id": "abc", "cdc_stream_id": "str-1", "kinesis_stream_arn": ARN,
                   "database_role": "admin", "canary_schema": "dfr"},
        "target": {"engine": engine, "host": HOST, "existing": EXISTING, "database": "app",
                   "credentials": {"secret_arn": "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:dfr"}},
        "baseline": {"mode": "snapshot"}})


def saved(name: str = "app.orders_audit", definer: str = "`app`@`%`") -> SavedTrigger:
    trigger = name.split(".", 1)[1]
    return SavedTrigger(name, "app.orders", f"CREATE DEFINER={definer} TRIGGER {trigger} AFTER INSERT ON orders "
                        "FOR EACH ROW INSERT INTO audit VALUES (NEW.id)", "STRICT_TRANS_TABLES",
                        datetime(2026, 12, 1, tzinfo=timezone.utc), None, "AFTER", "INSERT", 1)


@pytest.fixture
def existing(monkeypatch: pytest.MonkeyPatch) -> dict[str, Optional[str]]:
    """The mode is target.existing; ``other`` is what makes _dfr_meta another setup's (None: this one's)."""
    state: dict[str, Optional[str]] = {"other": None}
    monkeypatch.setattr(admin_meta, "other_setup", lambda cfg, db: state["other"])
    return state


def drop(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, meta: Meta, **flags: Any) -> tuple[Any, str, list[str]]:
    return _drop(monkeypatch, meta, Dsql(), existing_config(), state_dir=tmp_path, config_path=CONFIG, **flags)


def test_another_setup_s_meta_is_refused_before_anything(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                                         existing: dict[str, Optional[str]]) -> None:
    existing["other"] = "DSQL cluster"
    for flags, by in (({}, "the drop"), ({"restore_triggers": True}, "teardown")):
        code, _, statements = drop(monkeypatch, tmp_path, Meta(), **flags)
        assert isinstance(code, ConfigError) and code.exit_code == ExitCode.CONFIG_ERROR
        assert code.what == (f"this _dfr_meta belongs to another replication setup (DSQL cluster): {by} leaves it; "
                             "that setup's own teardown drops it")
        assert "one replication setup per database" in (code.action or "") and statements == []


def test_pending_triggers_are_refused_until_their_file_holds_each_and_a_yes_never_drops_them(
        monkeypatch: pytest.MonkeyPatch, tmp_path: Path, existing: dict[str, Optional[str]]) -> None:
    meta = Meta(saved=[saved(), saved("app.orders_mail", "`mailer`@`10.0.0.%`")])
    path = tmp_path / "pending-triggers-config.sql"
    # Without the file: refused, typed yes or --yes alike, and the file is written (0600).
    for flags in ({"yes": False}, {"yes": True}):
        path.unlink(missing_ok=True)
        code, _, statements = drop(monkeypatch, tmp_path, meta, **flags)
        assert isinstance(code, admin_meta.PendingTriggers) and statements == []
        assert code.file == str(path) and code.existing == EXISTING and code.names == ("app.orders_audit",
                                                                                       "app.orders_mail")
        assert f"their statements are in {path}" in (code.why or "")
        assert stat.S_IMODE(path.stat().st_mode) == 0o600
    text = path.read_text()
    for item in meta.saved:
        assert f"-- {item.name} on app.orders, definer {item.definer}: create it as that account\n" in text
        assert f"\nDELIMITER ;;\n{item.statement};;\nDELIMITER ;\n" in text
    assert "USE `app`;\nSET SESSION sql_mode = 'STRICT_TRANS_TABLES';\n" in text
    # --force without the file still refuses (and writes it), never drops.
    path.unlink()
    code, _, statements = drop(monkeypatch, tmp_path, meta, force=True)
    assert isinstance(code, admin_meta.PendingTriggers) and statements == [] and path.exists()
    # A file that lost one statement is no copy of it.
    path.write_text(text.replace(meta.saved[1].statement, ""))
    code, _, statements = drop(monkeypatch, tmp_path, meta, force=True)
    assert isinstance(code, admin_meta.PendingTriggers) and statements == []
    # With the file holding each, --force drops them; the preview said the file is their only copy.
    path.write_text(text)
    code, out, statements = drop(monkeypatch, tmp_path, meta, yes=False, force=True)
    assert code == ExitCode.CONFIG_ERROR and statements == []              # previewed: nothing changed
    assert f"their only copy is {path}" in " ".join(out.split())
    code, _, statements = drop(monkeypatch, tmp_path, meta, force=True)
    assert code == ExitCode.OK and statements == ["DROP DATABASE `_dfr_meta`"]


def test_a_symlink_is_no_statements_file(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                         existing: dict[str, Optional[str]]) -> None:
    meta = Meta(saved=[saved()])
    elsewhere = tmp_path / "elsewhere.sql"
    elsewhere.write_text(meta.saved[0].statement)
    (tmp_path / "pending-triggers-config.sql").symlink_to(elsewhere)
    assert not admin_meta.statements_hold(tmp_path / "pending-triggers-config.sql", meta.saved)


def test_the_teardown_s_drop_creates_them_again_as_their_definers_first(monkeypatch: pytest.MonkeyPatch,
                                                                         tmp_path: Path,
                                                                         existing: dict[str, Optional[str]]) -> None:
    meta = Meta(saved=[saved(), saved("app.orders_mail")])
    calls: list[bool] = []

    def restore(db: Any, *, keep_definer: bool = False) -> list[RestoreAction]:
        calls.append(keep_definer)
        meta.saved = []
        return [RestoreAction("app.orders_audit", "app.orders", True, "`app`@`%`", "`app`@`%`"),
                RestoreAction("app.orders_mail", "app.orders", True, "`app`@`%`", None, taken=True)]

    monkeypatch.setattr(admin_meta.triggers, "restore", restore)
    host_state.existing_init_path(tmp_path, CONFIG).write_text("{}")
    other = tmp_path / "existing-init-rehearsal.json"      # another configuration's: it stays (F-3)
    other.write_text("{}")
    seen: list[admin_meta.Dropped] = []
    code, _, statements = drop(monkeypatch, tmp_path, meta, restore_triggers=True, seen=seen.append)
    assert code == ExitCode.OK and calls == [True] and statements == ["DROP DATABASE `_dfr_meta`"]
    done = seen[0]
    assert done.existing == EXISTING and done.restored == ("app.orders_audit",)
    assert done.taken == (("app.orders_mail", "app.orders"),) and done.pending == 0
    assert admin_meta.dropped_from_json(admin_meta.dropped_json(done)) == done
    assert not host_state.existing_init_path(tmp_path, CONFIG).exists() and other.exists()


def test_those_it_cannot_create_keep_meta_and_go_to_the_file(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                                             existing: dict[str, Optional[str]]) -> None:
    meta = Meta(saved=[saved(), saved("app.orders_mail")])

    def restore(db: Any, *, keep_definer: bool = False) -> list[RestoreAction]:
        meta.saved = meta.saved[1:]
        return [RestoreAction("app.orders_audit", "app.orders", True, "`app`@`%`", "`app`@`%`"),
                RestoreAction("app.orders_mail", "app.orders", False, "`app`@`%`", None,
                              "Access denied; you need the SET_USER_ID privilege", statement="CREATE …")]

    monkeypatch.setattr(admin_meta.triggers, "restore", restore)
    code, _, statements = drop(monkeypatch, tmp_path, meta, restore_triggers=True)
    path = tmp_path / "pending-triggers-config.sql"
    assert isinstance(code, admin_meta.PendingTriggers) and statements == []
    assert code.what == ("_dfr_meta not dropped: 1 saved trigger could not be created as its definer "
                         f"(app.orders_mail); its statement is in {path}")
    assert code.reasons == {"app.orders_mail": "Access denied; you need the SET_USER_ID privilege"}
    assert code.commands == () and "--force" not in str(code.action)
    assert path.exists() and meta.saved[0].statement in path.read_text()


def test_in_clone_mode_the_drop_is_as_before(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """No mode record and no target.existing: pending triggers refused with --force as their way,
    no statements file, and a typed yes drops them as before."""
    from .test_state_drop import config

    meta = Meta(saved=[saved()])
    code, _, statements = _drop(monkeypatch, meta, Dsql(), config(), state_dir=tmp_path)
    assert isinstance(code, admin_meta.PendingTriggers) and code.file is None and statements == []
    assert list(tmp_path.glob("pending-triggers-*")) == []
    code, _, statements = _drop(monkeypatch, meta, Dsql(), config(), state_dir=tmp_path, force=True)
    assert code == ExitCode.OK and statements == ["DROP DATABASE `_dfr_meta`"]


class _PgDb:
    """A PostgreSQL target for ``_pg_drop_existing``: ``dependents`` outside _dfr_meta, and whether
    the lock waits out its timeout."""

    def __init__(self, dependents: list[str], *, waits: bool = False) -> None:
        self.dialect = SimpleNamespace(is_mysql=False, ident=lambda n: f'"{n}"')
        self.dependents = dependents
        self.waits = waits
        self.sql: list[str] = []
        self.rolled_back = self.committed = 0

    def execute(self, sql: str, params: Any = None) -> int:
        self.sql.append(sql)
        if sql.startswith("LOCK TABLE") and self.waits:
            raise RuntimeError("canceling statement due to lock timeout")
        return 0

    def fetchall(self, sql: str, params: Any = None) -> list[tuple[str]]:
        self.sql.append(sql)
        if "relkind" in sql:
            return [("lease",), ("saved_objects",)]
        assert params == ("_dfr_meta",) * 6
        return [(name,) for name in self.dependents]

    def rollback(self) -> None:
        self.rolled_back += 1

    def commit(self) -> None:
        self.committed += 1


def test_postgresql_drops_nothing_an_object_outside_meta_depends_on() -> None:
    db = _PgDb(["reports.v_lag", "app.audit (audit_lease_fk)"])
    with pytest.raises(ReplicatorError) as caught:
        admin_meta._pg_drop_existing(db)  # type: ignore[arg-type]
    assert caught.value.what == ("_dfr_meta not dropped: 2 objects outside it depend on it (reports.v_lag, "
                                 "app.audit (audit_lease_fk))")
    assert caught.value.action == "their owner drops or moves them; dfr drops nothing outside _dfr_meta"
    assert db.rolled_back == 1 and db.committed == 0 and not any(s.startswith("DROP") for s in db.sql)
    assert db.sql[0] == "SET LOCAL lock_timeout = '10s'"
    assert db.sql[2] == 'LOCK TABLE "_dfr_meta"."lease", "_dfr_meta"."saved_objects" IN ACCESS EXCLUSIVE MODE'
    db = _PgDb([])
    admin_meta._pg_drop_existing(db)  # type: ignore[arg-type]
    assert db.sql[-1] == 'DROP SCHEMA "_dfr_meta" CASCADE' and db.committed == 1
    db = _PgDb([], waits=True)
    with pytest.raises(ReplicatorError, match="its tables waited 10s for a lock") as caught:
        admin_meta._pg_drop_existing(db)  # type: ignore[arg-type]
    assert db.rolled_back == 1 and not any(s.startswith("DROP") for s in db.sql)


def test_the_dependents_query_joins_every_kind_of_dependent() -> None:
    """The real query runs in tests/integration/test_existing_target_sql.py (F-1: a TOAST table
    refused every drop, which a fake cannot show); here its shape: every kind of dependent, and not
    an internal dependency nor pg_toast."""
    query = admin_meta._DEPENDENTS
    for joined in ("pg_rewrite", "pg_constraint", "pg_attrdef", "pg_trigger", "pg_policy", "pg_type", "pg_class",
                   "pg_proc", "pg_depend", "contypid"):
        assert joined in query, joined
    assert "d.deptype <> 'i'" in query and "'pg_toast'" in query
    assert "%(" not in query and query.count("%s") == 6


def test_the_statements_file_is_the_configuration_s_own(tmp_path: Path) -> None:
    assert admin_meta.pending_statements_path(tmp_path, "/etc/dsql-fallback-replicator/rehearsal.yaml") == \
        tmp_path / "pending-triggers-rehearsal.sql"
    assert admin_meta.pending_statements_path(tmp_path, CONFIG) == tmp_path / "pending-triggers-config.sql"


def test_admin_state_reset_leaves_another_setup_s_state(monkeypatch: pytest.MonkeyPatch,
                                                        existing: dict[str, Optional[str]]) -> None:
    """Q9, F-10 (batch F's review): one deployment per database. On a database dfr did not make, a
    second deployment's ``admin state reset`` refuses another setup's ``_dfr_meta`` before its
    preview, as the drop and the teardown do: exit 2, nothing emptied, with a typed yes or --yes
    alike. Its own state it empties as before."""
    import io

    from .test_frozen_target import FakeDb, Target, lease

    monkeypatch.setattr(admin_meta.schema, "require_current", lambda db: None)
    monkeypatch.setattr(admin_meta.lease, "read_state", lambda db, **_: lease())
    monkeypatch.setattr(admin_meta.lease, "queue_ahead_of_batches", lambda db: None)
    existing["other"] = "DSQL cluster"
    for yes in (False, True):
        target = Target()
        services = SimpleNamespace(open_target=lambda cfg, admin=False: FakeDb(target))
        out = io.StringIO()
        with pytest.raises(ConfigError) as caught:
            admin_meta.run_reset(existing_config(), services, yes=yes, out=out,  # type: ignore[arg-type]
                                 stdin=io.StringIO("yes\n"))
        assert caught.value.exit_code == ExitCode.CONFIG_ERROR
        assert caught.value.what == ("this _dfr_meta belongs to another replication setup (DSQL cluster): admin "
                                     "state reset leaves it; that setup's own teardown drops it")
        assert out.getvalue() == ""
        assert not [sql for sql in target.sql if sql.startswith(("TRUNCATE", "UPDATE"))]
    existing["other"] = None
    target = Target()
    services = SimpleNamespace(open_target=lambda cfg, admin=False: FakeDb(target))
    code = admin_meta.run_reset(existing_config(), services, yes=True, out=io.StringIO())  # type: ignore[arg-type]
    assert code == ExitCode.OK
    assert [sql for sql in target.sql if sql.startswith("TRUNCATE")]
