# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``dfr run --check`` (``check_cmd.run_check``): a connection as the replicator's account first,
then the plan.

The target out of reach could not check (exit 3, ``target_unreachable``); a login the target
refused is a "no" (exit 1, ``target_login``), with the command that fits the cause. The plan's own
states are ``test_startup_plan.py``'s; here: the exit codes per state, the JSON and its round trip
through ``report.from_json`` (an error document included), and the commands as printed.
"""

from __future__ import annotations

import io
import json
from typing import Any, Optional

import psycopg
import pytest

from dsql_fallback_replicator.cli import check_cmd
from dsql_fallback_replicator.cli.report import error_json, from_json, render_text
from dsql_fallback_replicator.config import ReplicatorConfig
from dsql_fallback_replicator.errors import ReplicatorError, TargetUnavailable
from dsql_fallback_replicator.meta import lease
from dsql_fallback_replicator.services import Services

from .runnable_checks import problems, rendered_problems
from .test_startup_plan import NOW, Aws, Db, config, patch_plan, started, stored
from .test_startup_report import runnable

SERVICE = "/etc/dsql-fallback-replicator/config.yaml"


class CheckServices(Services):
    def __init__(self, *, error: Optional[BaseException] = None, tmp_path: Any = None) -> None:
        super().__init__(aws=Aws(), resolver=None, state_dir=tmp_path)  # type: ignore[arg-type]
        self.error = error
        self.opened: list[Db] = []

    def open_target(self, cfg: ReplicatorConfig, *, admin: bool = False) -> Any:
        assert not admin, "run --check connects as the replicator's account"
        if self.error is not None:
            raise self.error
        db = Db()
        self.opened.append(db)
        return db


def check(cfg: ReplicatorConfig, services: CheckServices, *, as_json: bool = False,
          verbose: bool = False) -> tuple[int, str]:
    """The plan judged at the fixtures' ``NOW`` (their cutover_at, 2026-12-02 08:00 UTC, an hour
    before), not the wall clock: a week later the retention deadline is under 24 h away."""
    out = io.StringIO()
    code = check_cmd.run_check(cfg, services, config_label=SERVICE, out=out, as_json=as_json, verbose=verbose,
                               now=NOW)
    return code, out.getvalue()


def test_a_plan_that_passes_exits_0_and_closes_its_connection(monkeypatch: pytest.MonkeyPatch,
                                                              tmp_path: Any) -> None:
    cfg = config()
    patch_plan(monkeypatch, stored(cfg))
    services = CheckServices(tmp_path=tmp_path)
    code, text = check(cfg, services)
    assert code == 0 and text.startswith("replication would start\n\nnext: [host] start replication before ")
    assert [db.closed for db in services.opened] == [True]
    assert runnable(rendered_problems(text)) == []


def test_the_sentinel_is_checked(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    cfg = config()
    patch_plan(monkeypatch, started(cfg))
    services = CheckServices(tmp_path=tmp_path)
    sentinel = services.sentinel(cfg)
    sentinel.sentinel_path.write_text("5 consecutive fatal exits, the last at 2026-12-01 10:00:00 UTC: X: y\n")
    code, text = check(cfg, services, verbose=True)          # the [code] is --verbose's (and the record's)
    # S30: dfr start clears the sentinel itself, after showing why.
    assert code == 1 and "[sentinel]" in text and "    dfr start\n" in text and "--reset-crash-limit" not in text
    assert runnable(rendered_problems(text)) == []


def test_frozen_exits_4(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    cfg = config()
    frozen = lease.LeaseState(None, None, None, None, None, 60, 0, NOW, "ops", "drill")
    patch_plan(monkeypatch, started(cfg, lease=frozen))
    code, text = check(cfg, CheckServices(tmp_path=tmp_path), verbose=True)
    assert code == 4 and "[frozen]" in text


def test_a_block_exits_1(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    cfg = config()
    patch_plan(monkeypatch, stored(cfg, init=None))
    code, text = check(cfg, CheckServices(tmp_path=tmp_path))
    assert code == 1 and text.startswith("replication would not start: 1 item blocks it")


def test_the_target_out_of_reach_could_not_check(tmp_path: Any) -> None:
    error = TargetUnavailable("cannot connect to the target app-fallback.cluster-x:5432/postgres as dfr_run",
                              why="connection timeout expired")
    code, text = check(config(), CheckServices(error=error, tmp_path=tmp_path))
    assert code == 3
    # X3 and F9 (the 2026-12-07 output review): "cannot tell", the cause on the first line, and
    # before the first start the network to check, then dfr check (no replicator yet to reconnect).
    assert text.splitlines()[:2] == ["cannot tell: the target does not answer",
                                     "  ✗ target  cannot connect to the target as dfr_run (timed out):"]
    assert "    dfr check" in text and "security groups" in " ".join(text.split())
    _, verbose = check(config(), CheckServices(error=error, tmp_path=tmp_path), verbose=True)
    assert "[target_unreachable]" in verbose                 # the [code] is --verbose's and the record's


def test_a_connection_lost_during_the_plan_could_not_check(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    cfg = config()
    patch_plan(monkeypatch, stored(cfg))

    def lost(db: Any) -> Any:
        raise psycopg.OperationalError("server closed the connection unexpectedly")

    from dsql_fallback_replicator import startup
    monkeypatch.setattr(startup, "read_stored", lost)
    code, text = check(cfg, CheckServices(tmp_path=tmp_path))
    assert code == 3 and "the target does not answer" in text


def login(cfg: ReplicatorConfig, why: str, tmp_path: Any) -> tuple[int, str]:
    error = ReplicatorError("cannot connect to the target app-fallback.cluster-x:5432/postgres as dfr_run", why=why,
                            action="old")
    return check(cfg, CheckServices(error=error, tmp_path=tmp_path), verbose=True)


@pytest.mark.parametrize("credentials, why, command", [
    ({"username": "dfr_run", "password_env": "DFR_TARGET_PASSWORD"}, 'password authentication failed for user',
     "dfr config set-password DFR_TARGET_PASSWORD"),
    (None, "password authentication failed for user", "dfr config target.credentials"),
    (None, "SSL error: certificate verify failed", "dfr config target.tls"),
    ({"username": "dfr_run", "password_env": "DFR_TARGET_PASSWORD"},
     'connection failed: FATAL:  database "appdb" does not exist', "dfr config target.database"),
], ids=["password_env", "secret", "tls", "unknown_database"])
def test_a_refused_login_is_a_no_with_the_command_that_fits(tmp_path: Any, credentials: Optional[dict[str, Any]],
                                                           why: str, command: str) -> None:
    cfg = config(target={"credentials": credentials}) if credentials else config()
    code, text = login(cfg, why, tmp_path)
    assert code == 1 and text.startswith("replication would not start: 1 item blocks it")
    assert "[target_login]" in text and f"    {command}" in text.splitlines()
    assert runnable(rendered_problems(text)) == []


def test_the_json_and_its_round_trip(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    cfg = config()
    patch_plan(monkeypatch, stored(cfg))
    code, raw = check(cfg, CheckServices(tmp_path=tmp_path), as_json=True)
    document = json.loads(raw)
    assert code == 0 and document["command"] == "run --check" and document["exit_code"] == 0
    assert document["next"]["commands"] == [{"text": "dfr start", "where": "host"}]
    report = from_json(document)
    assert report.exit_code == 0 and report.verdict == "replication would start"
    assert runnable(problems([c for item in report.checks for c in item.commands] + list(report.next))) == []
    # The unreachable report's JSON too.
    error = TargetUnavailable("cannot connect", why="timeout")
    code, raw = check(cfg, CheckServices(error=error, tmp_path=tmp_path), as_json=True)
    assert code == 3 and from_json(json.loads(raw)).verdict == "cannot tell: the target does not answer"


def test_an_error_document_reads_back_as_a_report() -> None:
    """main's --json error path (a configuration that does not load) gives error_json; from_json makes
    the one item of it."""
    error = TargetUnavailable("cannot connect to the target", why="timeout")
    report = from_json(error_json(error, command="run --check", config=SERVICE))
    assert report.verdict == "cannot tell: cannot connect to the target" and report.exit_code == 1
    # E14: the error's kind stays the item's kind, not a code no runbook row names.
    assert [(c.code, c.kind) for c in report.checks] == [(None, "unavailable")]
    assert render_text(report).startswith("cannot tell: cannot connect to the target\n  ✗ target")
