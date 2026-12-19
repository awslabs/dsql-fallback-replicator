# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""dfr verify after the clone and before the first start (G08-verify-not-started): ``_dfr_meta`` is
not there, so it is not yet, with ``dfr start``, and its next: closes the label with the Kinesis
deadline, as status and bare dfr do (``status_cmd.start_deadline``, host_state's one rule): the
deadline must be visible wherever this state is shown (G08's safety_kept). ``commands.cmd_verify``
reads it, where the configuration and the AWS client are in hand; main's handler, which has
neither, keeps the not-yet error as it is. A read that cannot tell gives the plain label. The
whole table and one row (``--pk``) alike, through main(), exit 1, every line within 76 cells."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pytest

from dsql_fallback_replicator import host_state, services
from dsql_fallback_replicator.cli.main import main
from dsql_fallback_replicator.meta import schema

from .runnable_checks import rendered_problems
from .test_not_yet import MISSING, _cloned
from .test_status_outage import BeforeStart

CREATED = datetime(2026, 12, 18, 2, 48, tzinfo=timezone.utc)
VERIFY = [["verify"], ["verify", "--tables", "ecommerce.orders", "--pk", "1"]]


class Unread(BeforeStart):
    """Before the first start, and the Kinesis stream cannot be read (denied, no answer)."""

    def kinesis_stream(self, arn: str) -> Any:
        self.calls += 1
        raise RuntimeError("AccessDeniedException")


def _verify(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
            made: BeforeStart, words: list[str]) -> tuple[int, str]:
    _, path = _cloned(tmp_path, monkeypatch)
    monkeypatch.setattr(services, "default_services", lambda cfg, **_: made)
    code = main([str(path), *words])
    return code, capsys.readouterr().err


@pytest.mark.parametrize("words", VERIFY, ids=["tables", "one row"])
def test_verify_before_the_first_start_names_the_kinesis_deadline(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], words: list[str]) -> None:
    made = BeforeStart(CREATED, tmp_path / "state")
    code, err = _verify(tmp_path, monkeypatch, capsys, made, words)
    deadline = host_state.start_deadline(None, CREATED, 168)
    assert code == int(schema.StateStoreVersionError(MISSING).exit_code) == 1, err
    assert err == ("not yet: replication has not started\n"
                   "\n"
                   f"next: [host] {host_state.start_label(deadline)}:\n"
                   "    dfr start\n"), err
    assert "next: [host] start replication before 2026-12-25 02:47 UTC:" in err.splitlines()
    assert made.calls == 1 and rendered_problems(err, strict_width=True) == []


@pytest.mark.parametrize("words", VERIFY, ids=["tables", "one row"])
def test_verify_before_the_first_start_without_the_deadline_gives_the_plain_label(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], words: list[str]) -> None:
    code, err = _verify(tmp_path, monkeypatch, capsys, Unread(CREATED, tmp_path / "state"), words)
    assert code == 1, err
    assert err == ("not yet: replication has not started\n\nnext: [host] start replication:\n    dfr start\n"), err
    assert rendered_problems(err, strict_width=True) == []


def test_verify_after_an_upgrade_keeps_the_older_version_s_words(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    """An older ``_dfr_meta`` is no first start: its own words and next:, no deadline read."""
    made = BeforeStart(CREATED, tmp_path / "state")

    def older(cfg: Any, **_: Any) -> Any:
        raise schema.StateStoreVersionError("_dfr_meta is at schema version 8; this replicator needs 9")

    made.open_target = older  # type: ignore[method-assign]
    code, err = _verify(tmp_path, monkeypatch, capsys, made, ["verify"])
    assert code == 1 and err.startswith("not yet: _dfr_meta is not migrated to this version\n"), err
    assert "next: [host] start replication:\n" in err and made.calls == 0, err
