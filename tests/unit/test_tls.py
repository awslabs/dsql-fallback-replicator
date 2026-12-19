# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Server certificates are verified by default: the target against the shipped RDS bundle, DSQL
against the shipped Amazon Trust Services roots (security review before publication)."""

from __future__ import annotations

import sys
import types
from typing import Any

import pytest

from dsql_fallback_replicator import certs
from dsql_fallback_replicator.config.model import ReplicatorConfig
from dsql_fallback_replicator.source import dsql_conn
from dsql_fallback_replicator.target import connect
from dsql_fallback_replicator.target.credentials import ResolvedCredentials

CREDS = ResolvedCredentials("dfr_run", "secret")


def _cfg(minimal: dict[str, Any], **target: Any) -> ReplicatorConfig:
    minimal["target"].update(target)
    return ReplicatorConfig.model_validate(minimal)


def _captured(monkeypatch: pytest.MonkeyPatch, module: Any, name: str) -> dict[str, Any]:
    seen: dict[str, Any] = {}
    monkeypatch.setattr(module, name, lambda **kwargs: seen.update(kwargs) or object())
    return seen


def test_postgresql_verifies_against_the_rds_bundle_by_default(minimal: dict[str, Any],
                                                                monkeypatch: pytest.MonkeyPatch) -> None:
    seen = _captured(monkeypatch, connect.psycopg, "connect")
    connect._connect_postgresql(_cfg(minimal).target, 5432, CREDS, "t", 60.0)
    assert seen["sslmode"] == "verify-full" and seen["sslrootcert"] == certs.path(certs.RDS_BUNDLE)


def test_postgresql_uses_the_configured_bundle_and_require_sends_none(minimal: dict[str, Any],
                                                                      monkeypatch: pytest.MonkeyPatch) -> None:
    seen = _captured(monkeypatch, connect.psycopg, "connect")
    connect._connect_postgresql(_cfg(minimal, tls_ca_file="/etc/ca.pem").target, 5432, CREDS, "t", 60.0)
    assert seen["sslrootcert"] == "/etc/ca.pem"
    seen.clear()
    connect._connect_postgresql(_cfg(minimal, tls="require").target, 5432, CREDS, "t", 60.0)
    assert seen["sslmode"] == "require" and "sslrootcert" not in seen


def test_mysql_verifies_the_certificate_and_the_host_name_by_default(minimal: dict[str, Any],
                                                                     monkeypatch: pytest.MonkeyPatch) -> None:
    minimal["target"]["engine"] = "aurora-mysql"
    seen = _captured(monkeypatch, connect.mysql.connector, "connect")
    connect._connect_mysql(_cfg(minimal).target, 3306, CREDS, 60.0)
    assert seen["ssl_ca"] == certs.path(certs.RDS_BUNDLE)
    assert seen["ssl_verify_cert"] is True and seen["ssl_verify_identity"] is True and seen["ssl_disabled"] is False


def test_dsql_is_verified_against_the_amazon_roots(minimal: dict[str, Any], monkeypatch: pytest.MonkeyPatch) -> None:
    seen: dict[str, Any] = {}
    fake = types.SimpleNamespace(connect=lambda **kwargs: seen.update(kwargs) or object())
    monkeypatch.setitem(sys.modules, "aurora_dsql_psycopg", fake)
    cfg = ReplicatorConfig.model_validate(minimal)
    dsql_conn._connect(cfg)
    assert seen["sslmode"] == "verify-full" and seen["sslrootcert"] == certs.path(certs.AMAZON_TRUST_ROOTS)
    minimal["source"]["tls_ca_file"] = "/etc/amazon.pem"
    dsql_conn._connect(ReplicatorConfig.model_validate(minimal))
    assert seen["sslrootcert"] == "/etc/amazon.pem"


def test_init_warns_when_the_certificate_is_not_verified(minimal: dict[str, Any]) -> None:
    from dsql_fallback_replicator.cli import init_checks
    from dsql_fallback_replicator.cli.output import Checklist

    checks = Checklist()
    init_checks.tls(_cfg(minimal, tls="require"), checks)
    assert [(i.state, i.label) for i in checks.items] == [("warn", "TLS")]
    checks = Checklist()
    init_checks.tls(_cfg(minimal, tls="verify-full"), checks)
    assert [i.state for i in checks.items] == ["ok"]


@pytest.mark.parametrize("engine, described", [("aurora-postgresql", "db.example.com:5432/appdb as dfr_run"),
                                               ("aurora-mysql", "db.example.com:3306 as dfr_run")])
def test_a_target_connection_names_its_postgresql_database(minimal: dict[str, Any], monkeypatch: pytest.MonkeyPatch,
                                                           engine: str, described: str) -> None:
    """init prints "connected to <this>": a wrong target.database (postgres exists everywhere)
    connects fine and otherwise shows only as every table missing."""
    raw = types.SimpleNamespace(rollback=lambda: None, close=lambda: None)
    for name in ("_connect_postgresql", "_connect_mysql"):
        monkeypatch.setattr(connect, name, lambda *args: raw)
    monkeypatch.setattr(connect, "_require_tls", lambda db, target: None)
    monkeypatch.setattr(connect, "_require_writer", lambda db: None)
    monkeypatch.setattr(connect.TargetDb, "rollback", lambda self: None)
    resolver = types.SimpleNamespace(resolve=lambda credentials, **kwargs: CREDS)
    target = _cfg(minimal, engine=engine, host="db.example.com", database="appdb").target
    db = connect.open_target(target, target.credentials, resolver=resolver, region="ap-northeast-2")  # type: ignore[arg-type]
    assert db.description == described


def test_a_read_only_command_keeps_tls_and_adds_the_read_only_session(minimal: dict[str, Any],
                                                                      monkeypatch: pytest.MonkeyPatch) -> None:
    """The read-only mode (design S2, §3.3) only adds to the connection: TLS stays as configured."""
    from dsql_fallback_replicator import readonly

    seen: dict[str, Any] = {}
    raw = types.SimpleNamespace(read_only=False)
    monkeypatch.setattr(connect.psycopg, "connect", lambda **kwargs: seen.update(kwargs) or raw)
    readonly.enter("status")
    try:
        assert connect._connect_postgresql(_cfg(minimal).target, 5432, CREDS, "t", 60.0) is raw
    finally:
        readonly.leave()
    assert seen["sslmode"] == "verify-full" and seen["sslrootcert"] == certs.path(certs.RDS_BUNDLE)
    assert seen["options"] == "-c TimeZone=UTC -c extra_float_digits=1 -c default_transaction_read_only=on"
    assert raw.read_only is True
    seen.clear()
    connect._connect_postgresql(_cfg(minimal).target, 5432, CREDS, "t", 60.0)
    assert seen["options"] == "-c TimeZone=UTC -c extra_float_digits=1"


def test_a_connection_without_tls_is_refused_with_a_one_line_next() -> None:
    """MySQL Connector/Python may fall back to plaintext: refused. next:'s label is one line (the
    2026-12-18 skeleton); that Aurora has TLS on by default is the why's (--verbose, the record)."""
    from dsql_fallback_replicator.cli.output import format_error
    from dsql_fallback_replicator.errors import ReplicatorError

    class Plain:
        description = "app.cluster-x:3306 as dfr_run"

        class dialect:
            is_mysql = True

        @staticmethod
        def fetchone(sql: str) -> tuple[str, str]:
            return ("Ssl_cipher", "")

    with pytest.raises(ReplicatorError) as caught:
        connect._require_tls(Plain(), types.SimpleNamespace(tls="verify-full"))  # type: ignore[arg-type]
    err = caught.value
    assert (err.action, err.why) == (connect.TLS_ACTION, connect.TLS_WHY)
    assert format_error(err).splitlines() == [
        "error: the connection to app.cluster-x:3306 as dfr_run is not encrypted", "",
        "next: enable TLS on the target, or check the network path"]
    assert len(f"next: [host] {connect.TLS_ACTION}:") <= 76
    assert "Aurora has it on by default" in format_error(err, verbose=True)
