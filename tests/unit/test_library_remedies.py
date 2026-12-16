# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The remedies of the library modules (§3.7, the w3-sweep-lib modules): a note in prose and the
commands in ``commands=``, each runnable as printed (D108), and the error block they render to
passes the screen checks (R4, R5).

Every error is built through the function that raises it, with fakes for the database and AWS.
"""

from __future__ import annotations

import re
from collections.abc import Iterator
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Callable, Optional

import psycopg
import pytest
from botocore.exceptions import ClientError

from dsql_fallback_replicator.apply import batch
from dsql_fallback_replicator.cli.output import format_error
from dsql_fallback_replicator.config.model import CredentialsConfig
from dsql_fallback_replicator.envfile import ENV_FILE_ENV
from dsql_fallback_replicator.errors import ReplicatorError
from dsql_fallback_replicator.meta import lease, schema
from dsql_fallback_replicator.sentinel import AS_SERVICE_USER, Sentinel, SentinelError
from dsql_fallback_replicator.source import aws as source_aws
from dsql_fallback_replicator.source.aws import CdcStreamInfo, find_cdc_stream
from dsql_fallback_replicator.supervisor import canary
from dsql_fallback_replicator.target import pool, triggers
from dsql_fallback_replicator.target.credentials import CredentialResolver
from dsql_fallback_replicator.target.dialect import dialect_for

from .runnable_checks import problems, rendered_problems
from .test_init_checks import mapping, mapping_set, trigger_on

# A command named in the note, which belongs in commands= (the strict check of test_runnable.py).
INLINE = re.compile(r"(?<![\w./`-])(?:dfr (?!(?:wrapper|is|and|user|group)\b)[a-z-]|aws [a-z]|sudo [a-z-]"
                    r"|systemctl [a-z]|journalctl\b)")
KINESIS = "arn:aws:kinesis:ap-northeast-2:111122223333:stream/dfr-cdc"
CLUSTER = "exampleclusterid0123456789"
VAR = "DFR_TEST_RUN_PASSWORD"
NOW = datetime(2026, 12, 3, 4, 5, 6, tzinfo=timezone.utc)


def _raised(build: Callable[[], Any]) -> ReplicatorError:
    with pytest.raises(ReplicatorError) as caught:
        build()
    return caught.value


def _texts(err: ReplicatorError) -> list[str]:
    return [c.text for c in err.commands]


def _runs_as_printed(err: ReplicatorError) -> None:
    """The note names no command; the commands run as printed; the block renders by the rules."""
    assert err.action and not INLINE.search(err.action) and "`" not in err.action, err.action
    assert problems(err.commands) == [], err.commands
    assert rendered_problems(format_error(err)) == [], format_error(err)


# ----------------------------------------------------------------------------- fakes


class Db:
    """A TargetDb that answers ``fetchone`` from a list and counts ``execute`` as ``changed``."""

    def __init__(self, *rows: Optional[tuple[Any, ...]], changed: int = 1,
                 engine: str = "aurora-postgresql", fail: Optional[BaseException] = None) -> None:
        self.dialect = dialect_for(engine)
        self.rows, self.changed, self.fail = list(rows), changed, fail

    def fetchone(self, sql: str, params: Any = None) -> Optional[tuple[Any, ...]]:
        return self.rows.pop(0) if self.rows else None

    def execute(self, sql: str, params: Any = None) -> int:
        if self.fail is not None:
            raise self.fail
        return self.changed

    def commit(self) -> None:
        pass

    def rollback(self) -> None:
        pass


def _lease_row(owner: Optional[str]) -> tuple[Any, ...]:
    return (owner, "i-0123456789abcdef0", NOW, NOW, 3.0, 60, 7, None, None, None)


class Streams:
    def __init__(self, *streams: CdcStreamInfo) -> None:
        self.streams = list(streams)

    def cdc_streams(self, cluster_id: str) -> list[CdcStreamInfo]:
        return self.streams


# ----------------------------------------------------------------------------- the remedies


def test_columns_the_mapping_does_not_know_say_to_refresh_it() -> None:
    unknown = SimpleNamespace(unknown_columns={"app.orders": ("note",)})
    err = _raised(lambda: batch.require_known_columns(unknown, "fail"))  # type: ignore[arg-type]
    assert _texts(err) == ["dfr admin mapping refresh"] and "mapping.on_unknown_column" in (err.action or "")
    _runs_as_printed(err)


def test_the_lease_errors_name_init_and_status() -> None:
    missing = _raised(lambda: lease.read_state(Db(None)))  # type: ignore[arg-type]
    assert _texts(missing) == ["dfr init"]
    _runs_as_printed(missing)
    lost = _raised(lambda: lease.raise_not_held(Db(_lease_row("i-0fedcba9876543210:4242"))))  # type: ignore[arg-type]
    assert isinstance(lost, lease.LeaseLostError) and _texts(lost) == ["dfr status"]
    _runs_as_printed(lost)
    renewed = _raised(lambda: lease.heartbeat(Db(_lease_row("other"), changed=0), "me"))  # type: ignore[arg-type]
    assert isinstance(renewed, lease.LeaseLostError) and _texts(renewed) == ["dfr status"]


def test_the_state_store_errors_name_init(monkeypatch: pytest.MonkeyPatch) -> None:
    newest = schema.latest_version(schema.MIGRATIONS)
    for version, commands in ((0, ["dfr init"]),
                              (newest - 1, ["dfr stop", "dfr init", "dfr start"])):
        monkeypatch.setattr(schema, "schema_version", lambda db, v=version: v)
        err = _raised(lambda: schema.require_current(Db()))  # type: ignore[arg-type]
        assert isinstance(err, schema.StateStoreVersionError) and _texts(err) == commands, version
        _runs_as_printed(err)
    monkeypatch.setattr(schema, "_LOCK_WAIT_SECONDS", 0)
    locked = _raised(lambda: schema._lock(Db((False,))))  # type: ignore[arg-type]
    assert "another init" in locked.what and _texts(locked) == ["dfr init"]
    _runs_as_printed(locked)


def test_the_sentinel_names_the_log_and_the_restart(tmp_path: Path) -> None:
    sentinel = Sentinel(tmp_path, "inst", limit=1)
    sentinel.record_fatal("boom")
    err = _raised(sentinel.check)
    assert isinstance(err, SentinelError)
    logs, *start = _texts(err)
    # S30: dfr start clears the sentinel itself, after showing why.
    assert logs.startswith("dfr logs --since '") and start == ["dfr start"]
    _runs_as_printed(err)
    assert not INLINE.search(AS_SERVICE_USER) and "`" not in AS_SERVICE_USER


def test_a_missing_cdc_stream_names_the_stream_script() -> None:
    other = CdcStreamInfo(CLUSTER, "a", "ACTIVE", kinesis_arn="arn:aws:kinesis:ap-northeast-2:111122223333:stream/x")
    err = _raised(lambda: find_cdc_stream(Streams(other), CLUSTER, KINESIS))  # type: ignore[arg-type]
    assert [(c.text, c.where) for c in err.commands] == [("cd ~/dfr-setup && ./dfr-run stream", "admin shell")]
    _runs_as_printed(err)


def test_denied_aws_access_names_the_preparation_script() -> None:
    denied = ClientError({"Error": {"Code": "AccessDeniedException", "Message": "no"}}, "DescribeStreamSummary")
    err = source_aws._translate(denied, "the Kinesis stream")
    assert [(c.text, c.where) for c in err.commands] == [("cd ~/dfr-setup && ./dfr-run prepare", "admin shell")]
    _runs_as_printed(err)


def test_a_missing_canary_row_names_init() -> None:
    err = _raised(lambda: canary.write(Db(changed=0), "dfr"))  # type: ignore[arg-type]
    assert _texts(err) == ["dfr init"]
    _runs_as_printed(err)


def test_triggers_after_init_name_init_then_start() -> None:
    mappings = mapping_set(mapping("app.orders", "app.orders"), engine="aurora-mysql")
    err = _raised(lambda: triggers.check_run("aurora-mysql", mappings, trigger_on("SET NEW.x = 1")))
    assert _texts(err) == ["dfr init", "dfr start"]
    _runs_as_printed(err)


def test_session_settings_without_the_privilege_name_the_grants() -> None:
    db = Db(fail=psycopg.errors.InsufficientPrivilege("permission denied to set parameter"))
    err = _raised(lambda: pool.apply_session(db, pool.SessionSettings("aurora-postgresql")))  # type: ignore[arg-type]
    assert _texts(err) == ["dfr setup sql"] and "session_replication_role" in (err.action or "")
    _runs_as_printed(err)


def _contexts(tmp_path: Path) -> Iterator[tuple[str, dict[str, str]]]:
    yield "wrapper", {ENV_FILE_ENV: str(tmp_path / "env")}
    yield "service", {"STATE_DIRECTORY": "/var/lib/dsql-fallback-replicator"}
    yield "shell", {}


def test_a_missing_password_variable_names_password_set(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Before and after the file exists (without the variable): the service still needs the
    password set first, as it may be the file and not the unit that lacks it; a shell that had the
    file and did not read it is told to look at what dfr is."""
    default = tmp_path / "default-env"
    monkeypatch.setattr("dsql_fallback_replicator.envfile.DEFAULT_ENV_FILE", str(default))
    creds = CredentialsConfig(username="dfr_run", password_env=VAR)
    password = f"dfr config set-password {VAR}"
    unit = ["sudo systemctl cat dsql-fallback-replicator", "sudo systemctl daemon-reload", "dfr start"]
    expected = {(False, "wrapper"): [password], (False, "service"): [password, "dfr start"],
                (False, "shell"): [password],
                (True, "wrapper"): [password], (True, "service"): [password, *unit], (True, "shell"): ["type dfr"]}
    for exists in (False, True):
        if exists:
            for path in (default, tmp_path / "env"):
                path.write_text("OTHER='x'\n")
        for context, environ in _contexts(tmp_path):
            err = _raised(lambda: CredentialResolver(environ=environ).resolve(creds, host="h", port=5432, region="r"))
            assert _texts(err) == expected[exists, context], (exists, context)
            _runs_as_printed(err)


def test_a_refused_password_names_password_set(tmp_path: Path) -> None:
    creds = CredentialsConfig(username="dfr_run", password_env=VAR)
    expected = {"wrapper": [f"dfr config set-password {VAR}"],
                "service": [f"dfr config set-password {VAR}", "dfr start"],          # S8, S30
                "shell": [f"dfr config set-password {VAR}"]}
    for context, environ in _contexts(tmp_path):
        note, commands = CredentialResolver(environ=environ).auth_failure_remedy(creds, "dfr_run")
        err = ReplicatorError("cannot connect to the target", action=note, commands=commands)
        assert _texts(err) == expected[context], context
        _runs_as_printed(err)
    for other in (CredentialsConfig(secret_arn="arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:x"),
                  CredentialsConfig(username="dfr_run", iam_auth=True)):
        note, commands = CredentialResolver(environ={}).auth_failure_remedy(other, "dfr_run")
        assert commands == () and not INLINE.search(note)
