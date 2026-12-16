# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Restart suppression, sd_notify and the systemd unit (task 6.4, requirements 1-6, 8-11)."""

from __future__ import annotations

import configparser
import os
import socket
from pathlib import Path

import pytest

from dsql_fallback_replicator.config.model import ReplicatorConfig
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.notify import sd_notify
from dsql_fallback_replicator.sentinel import Sentinel, SentinelError, instance_name, state_dir

UNIT = Path(__file__).resolve().parents[2] / "deploy" / "dsql-fallback-replicator.service"


def config(host: str = "c.cluster-x.ap-northeast-2.rds.amazonaws.com") -> ReplicatorConfig:
    return ReplicatorConfig.model_validate({
        "source": {"cluster_id": "abc", "cdc_stream_id": "s1",
                   "kinesis_stream_arn": "arn:aws:kinesis:ap-northeast-2:111122223333:stream/x"},
        "target": {"engine": "aurora-postgresql", "host": host,
                   "credentials": {"secret_arn": "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:x"}},
    })


def test_sentinel_after_the_limit_and_clear(tmp_path: Path) -> None:
    sentinel = Sentinel(tmp_path, "inst", limit=3)
    sentinel.check()
    assert not sentinel.record_fatal("boom 1") and not sentinel.record_fatal("boom 2")
    assert sentinel.record_fatal("boom 3")
    with pytest.raises(SentinelError) as caught:
        sentinel.check()
    assert caught.value.exit_code == ExitCode.SENTINEL and "boom 3" in caught.value.why
    logs, *start = [c.text for c in caught.value.commands]
    assert logs.startswith("dfr logs --since '") and start == ["dfr start"]      # S30: it clears the sentinel
    assert "dfr " not in caught.value.action
    assert sentinel.clear() and sentinel.consecutive_fatal == 0
    sentinel.check()


def test_healthy_run_resets_the_streak(tmp_path: Path) -> None:
    sentinel = Sentinel(tmp_path, "inst", limit=2)
    sentinel.record_fatal("a")
    sentinel.record_healthy()
    assert not sentinel.record_fatal("b")      # the streak started over


def test_instances_and_directories() -> None:
    assert instance_name(config()) != instance_name(config("other.cluster-y.ap-northeast-2.rds.amazonaws.com"))
    assert state_dir({"DFR_STATE_DIR": "/x"}) == Path("/x")
    assert state_dir({"STATE_DIRECTORY": "/var/lib/dfr:/other"}) == Path("/var/lib/dfr")
    assert state_dir({}).name == "dsql-fallback-replicator"


def test_sd_notify(monkeypatch: pytest.MonkeyPatch) -> None:
    import tempfile

    monkeypatch.delenv("NOTIFY_SOCKET", raising=False)
    assert not sd_notify("READY=1")
    tmp_path = Path(tempfile.mkdtemp(prefix="n", dir="/tmp"))   # AF_UNIX paths are short on macOS
    path = tmp_path / "n.sock"
    server = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
    server.bind(str(path))
    try:
        monkeypatch.setenv("NOTIFY_SOCKET", str(path))
        assert sd_notify("WATCHDOG=1")
        assert server.recv(64) == b"WATCHDOG=1"
        monkeypatch.setenv("NOTIFY_SOCKET", str(tmp_path / "missing.sock"))
        assert not sd_notify("READY=1")          # never raises
    finally:
        server.close()


def test_systemd_unit() -> None:
    unit = configparser.ConfigParser(strict=True, interpolation=None)
    unit.optionxform = str  # keys are case sensitive
    unit.read(UNIT, encoding="utf-8")
    service = unit["Service"]
    assert service["Type"] == "notify" and service["NotifyAccess"] == "main"
    assert service["Restart"] == "on-failure"
    assert set(service["RestartPreventExitStatus"].split()) >= {"3", "4"}
    assert int(service["WatchdogSec"]) >= 60
    assert service["StateDirectory"] == "dsql-fallback-replicator"
    assert service["ExecStart"].endswith(" run")
    assert int(service["TimeoutStopSec"]) > 30          # run gives workers 30 s to finish a batch
    assert unit["Install"]["WantedBy"] == "multi-user.target"
    assert "Wants" in unit["Unit"] and "network-online.target" in unit["Unit"]["After"]
    assert os.path.basename(UNIT) == "dsql-fallback-replicator.service"


def test_a_shell_uses_the_service_state_directory_when_it_exists(tmp_path: Path) -> None:
    """status and run --reset-crash-limit typed in a shell must see the sentinel systemd's run wrote."""
    service = tmp_path / "var-lib"
    assert state_dir({"HOME": str(tmp_path)}, systemd_dir=service) != service      # not installed
    service.mkdir()
    assert state_dir({"HOME": str(tmp_path)}, systemd_dir=service) == service
    assert state_dir({"STATE_DIRECTORY": "/srv/x"}, systemd_dir=service) == Path("/srv/x")
    assert state_dir({"DFR_STATE_DIR": "/srv/y", "STATE_DIRECTORY": "/srv/x"}, systemd_dir=service) == Path("/srv/y")
