# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""A status watch reads the target's secret once (other32 of the 2026-12-09 CLI benchmark, batch
D's D23), again only after the target refused the login, and says so in its footer while a
refresh is slow."""

from __future__ import annotations

import io
import threading
import types
from datetime import datetime, timezone
from typing import Any

import psycopg
import pytest

from dsql_fallback_replicator.cli import status_cmd
from dsql_fallback_replicator.config.model import TargetConfig
from dsql_fallback_replicator.errors import ReplicatorError
from dsql_fallback_replicator.services import Services
from dsql_fallback_replicator.target import connect
from dsql_fallback_replicator.target.credentials import CachingResolver, CredentialResolver

from .test_password_env import _config

ARN = "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:dfr-run"
NOW = datetime(2026, 11, 1, 14, 32, 10, tzinfo=timezone.utc)


class _Secrets:
    """A Secrets Manager that counts its reads and answers the password of the moment."""

    def __init__(self) -> None:
        self.reads = 0
        self.tokens = 0
        self.password = "first-Wombat-7"

    def session(self, **_: Any) -> Any:
        def get_secret_value(**_: Any) -> Any:
            self.reads += 1
            return {"SecretString": '{"username": "dfr_run", "password": "%s"}' % self.password}

        def generate_db_auth_token(**_: Any) -> Any:
            self.tokens += 1
            return f"token-{self.tokens}"

        return types.SimpleNamespace(client=lambda _: types.SimpleNamespace(
            get_secret_value=get_secret_value, generate_db_auth_token=generate_db_auth_token))


def _target(credentials: dict[str, Any]) -> TargetConfig:
    return TargetConfig.model_validate(_config(credentials)["target"])


def test_the_secret_is_read_once_for_the_life_of_the_watch() -> None:
    aws = _Secrets()
    resolver = CachingResolver(CredentialResolver(session_factory=aws.session, environ={}))
    target = _target({"secret_arn": ARN})
    for _ in range(3):
        found = resolver.resolve(target.credentials, host="h", port=5432, region="ap-northeast-2")
        assert (found.username, found.password) == ("dfr_run", "first-Wombat-7")
    assert aws.reads == resolver.reads == 1


def test_a_variable_and_an_iam_token_are_never_kept() -> None:
    aws = _Secrets()
    environ = {"DFR_TEST_RUN_PASSWORD": "one"}
    resolver = CachingResolver(CredentialResolver(session_factory=aws.session, environ=environ))
    variable = _target({"username": "dfr_run", "password_env": "DFR_TEST_RUN_PASSWORD"}).credentials
    assert resolver.resolve(variable, host="h", port=5432, region="ap-northeast-2").password == "one"
    environ["DFR_TEST_RUN_PASSWORD"] = "two"
    assert resolver.resolve(variable, host="h", port=5432, region="ap-northeast-2").password == "two"
    iam = _target({"iam_auth": True, "username": "dfr_run"}).credentials
    tokens = {resolver.resolve(iam, host="h", port=5432, region="ap-northeast-2").password for _ in range(2)}
    assert tokens == {"token-1", "token-2"} and resolver.reads == 0


def test_a_refused_login_reads_the_secret_again_and_connects_once_more(monkeypatch: pytest.MonkeyPatch) -> None:
    """A secret rotated during the watch: the kept password is refused, the secret is read again
    and the second connect of the same refresh logs in."""
    aws = _Secrets()
    resolver = CachingResolver(CredentialResolver(session_factory=aws.session, environ={}))
    target = _target({"secret_arn": ARN})
    resolver.resolve(target.credentials, host="h", port=5432, region="ap-northeast-2")
    aws.password = "rotated-Wombat-8"
    tried: list[str] = []

    def login(target: Any, port: int, creds: Any, *args: Any) -> Any:
        tried.append(creds.password)
        if creds.password != aws.password:
            raise psycopg.OperationalError('connection failed: FATAL:  password authentication failed for user '
                                           '"dfr_run"')
        return types.SimpleNamespace(rollback=lambda: None, close=lambda: None)

    monkeypatch.setattr(connect, "_connect_postgresql", login)
    monkeypatch.setattr(connect, "_require_tls", lambda db, target: None)
    monkeypatch.setattr(connect, "_require_writer", lambda db: None)
    db = connect.open_target(target, target.credentials, resolver=resolver, region="ap-northeast-2")
    assert db is not None
    assert tried == ["first-Wombat-7", "rotated-Wombat-8"]
    assert aws.reads == 2


def test_still_refused_after_the_new_read_is_the_refusal_it_always_was(monkeypatch: pytest.MonkeyPatch) -> None:
    aws = _Secrets()
    resolver = CachingResolver(CredentialResolver(session_factory=aws.session, environ={}))
    target = _target({"secret_arn": ARN})

    def refuse(target: Any, port: int, creds: Any, *args: Any) -> Any:
        raise psycopg.OperationalError('connection failed: FATAL:  password authentication failed for user "dfr_run"')

    monkeypatch.setattr(connect, "_connect_postgresql", refuse)
    with pytest.raises(ReplicatorError) as caught:
        connect.open_target(target, target.credentials, resolver=resolver, region="ap-northeast-2")
    assert caught.value.what == "the target refused the login of dfr_run (user or password)"
    assert "the secret was read again just now" in (caught.value.action or "")
    assert aws.reads == 2


def test_a_watch_and_a_wait_use_it_and_a_single_screen_does_not() -> None:
    plain = Services(aws=types.SimpleNamespace(), resolver=CredentialResolver())  # type: ignore[arg-type]
    kept = status_cmd._caching(plain)
    assert isinstance(kept.resolver, CachingResolver) and status_cmd._caching(kept).resolver is kept.resolver
    assert kept.aws is plain.aws
    stand_in = types.SimpleNamespace(resolver=CredentialResolver())
    assert status_cmd._caching(stand_in) is stand_in                 # type: ignore[arg-type]


# --------------------------------------------------------------------------- the footer of a slow refresh


def test_the_footer_says_it_reads_again_once_a_refresh_takes_two_seconds() -> None:
    ticks = [100.0]
    out = io.StringIO()
    footer = status_cmd.SlowFooter(out, NOW, color=False, ticks=lambda: ticks[0], enabled=False)
    ticks[0] = 101.9
    footer.paint()
    assert out.getvalue() == ""
    ticks[0] = 103.0
    footer.paint()
    assert out.getvalue() == (status_cmd.UP_LINE + "\r" + status_cmd.ERASE_LINE
                              + "  read 14:32:10 UTC · reading again… 3s · Ctrl-C to exit\r\n")
    footer.stop()
    ticks[0] = 104.0
    footer.paint()                                                  # the next frame is drawn: no more
    assert out.getvalue().count("reading again") == 1
    assert len(status_cmd.watch_reading(NOW, 3.0)) <= 76


def test_a_slow_refresh_of_a_watch_shows_it_in_place(monkeypatch: pytest.MonkeyPatch) -> None:
    """The first frame has no footer to rewrite; the second refresh is slow and the footer of the
    first says so until the second is drawn."""
    from .test_status import CFG, LABEL, report

    monkeypatch.setattr(status_cmd, "SLOW_SECONDS", 0.0)
    monkeypatch.setattr(status_cmd, "FOOTER_EVERY", 0.01)
    out = io.StringIO()
    calls = [0]
    painted = threading.Event()
    real_write = out.write

    def write(text: str) -> int:
        if "reading again" in text:
            painted.set()
        return real_write(text)

    out.write = write  # type: ignore[method-assign]
    result = report()

    def once(*args: Any, **kwargs: Any) -> Any:
        calls[0] += 1
        if calls[0] == 2:
            assert painted.wait(5.0), "no footer while the refresh ran"
        return result

    monkeypatch.setattr(status_cmd, "_once", once)
    moments = iter([NOW, NOW.replace(second=12)])
    status_cmd.run_status(CFG, types.SimpleNamespace(), config_label=LABEL, out=out,  # type: ignore[arg-type]
                          watch=2.0, clear_screen=True, sleep=lambda seconds: None, iterations=2,
                          now=lambda: next(moments))
    _, first, second = out.getvalue().split(status_cmd.HOME)
    # The first frame, then its footer rewritten in place while the second refresh ran.
    frame, painted_part = first.split(status_cmd.ERASE_DOWN)
    assert "reading again" not in frame and "refreshes every 2s" in frame
    assert painted_part.startswith(status_cmd.UP_LINE + "\r" + status_cmd.ERASE_LINE
                                   + "  read 14:32:10 UTC · reading again… ")   # the first frame's moment
    assert "reading again" not in second and "  read 14:32:12 UTC · refreshes every 2s" in second
