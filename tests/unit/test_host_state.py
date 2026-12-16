# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The host's records (design S12): the drop marker round-trips, is refused in the read-only mode,
and is superseded by a newer 50-clone.yaml; a teardown record is superseded by a later setup
line or a newer 50-clone.yaml, never by a later setup teardown line."""

from __future__ import annotations

import json
import os
import stat
from collections.abc import Iterator
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from dsql_fallback_replicator import activity, host_state, readonly
from dsql_fallback_replicator.cli.teardown_cmd import TEARDOWN_RECORD, TeardownRecord, record_json
from dsql_fallback_replicator.errors import ReplicatorError
from dsql_fallback_replicator.host_state import DropMarker

DROPPED = datetime(2026, 12, 3, 5, 12, 3, tzinfo=timezone.utc)
HOST = "app-fallback.cluster-c1a2b3.ap-northeast-2.rds.amazonaws.com"
TARGET = {"host": HOST, "port": 5432, "database": "app"}


@pytest.fixture(autouse=True)
def _mode_off() -> Iterator[None]:
    yield
    readonly.leave()
    readonly.refusals.clear()


def _marker(**changes: object) -> DropMarker:
    fields = dict(dropped_at=DROPPED, by="ssm-user", frozen=True, host=HOST, port=5432, database="app")
    fields.update(changes)
    return DropMarker(**fields)  # type: ignore[arg-type]


def _config(tmp_path: Path) -> Path:
    path = tmp_path / "etc" / "config.yaml"
    path.parent.mkdir(exist_ok=True)
    path.write_text("source: {}\n")
    return path


def _clone_drop_in(config: Path, at: datetime) -> Path:
    folder = config.with_name("config.d")
    folder.mkdir(exist_ok=True)
    path = folder / "50-clone.yaml"
    path.write_text("target:\n  host: x\n")
    os.utime(path, (at.timestamp(), at.timestamp()))
    return path


def test_the_drop_marker_round_trips(tmp_path: Path) -> None:
    state = tmp_path / "state"
    state.mkdir()
    path = host_state.write_drop_marker(state, _marker())
    assert path == state / "state-dropped.json"
    assert stat.S_IMODE(path.stat().st_mode) == 0o640
    assert path.stat().st_uid == os.geteuid()            # not root here: the caller's owner
    assert json.loads(path.read_text()) == {"dropped_at": "2026-12-03T05:12:03Z", "by": "ssm-user", "frozen": True,
                                            "host": HOST, "port": 5432, "database": "app"}
    assert [p.name for p in state.iterdir()] == ["state-dropped.json"]   # no temporary file left
    found = host_state.read_drop_marker(state, **TARGET, config_path=_config(tmp_path))
    assert found == _marker()
    # The same host in another case is the same target (DNS names).
    assert host_state.read_drop_marker(state, host=HOST.upper(), port=5432, database="app",
                                       config_path=_config(tmp_path)) == _marker()


def test_a_marker_time_needs_a_timezone() -> None:
    with pytest.raises(ValueError):
        host_state.marker_json(_marker(dropped_at=datetime(2026, 12, 3)))


def test_no_marker_or_another_targets_is_none(tmp_path: Path) -> None:
    config = _config(tmp_path)
    assert host_state.read_drop_marker(tmp_path, **TARGET, config_path=config) is None
    host_state.write_drop_marker(tmp_path, _marker())
    for other in ({"host": "other.example"}, {"port": 5433}, {"database": "postgres"}):
        where = {**TARGET, **other}
        assert host_state.read_drop_marker(tmp_path, **where, config_path=config) is None  # type: ignore[arg-type]


def test_a_newer_clone_drop_in_supersedes_the_marker(tmp_path: Path) -> None:
    config = _config(tmp_path)
    host_state.write_drop_marker(tmp_path, _marker())
    _clone_drop_in(config, DROPPED - timedelta(days=2))             # the clone of the fallback dropped
    assert host_state.read_drop_marker(tmp_path, **TARGET, config_path=config) == _marker()
    _clone_drop_in(config, DROPPED + timedelta(minutes=5))          # a new clone: a new fallback
    assert host_state.read_drop_marker(tmp_path, **TARGET, config_path=config) is None
    assert host_state.clone_drop_in_at(config) == DROPPED + timedelta(minutes=5)


def test_a_marker_of_another_shape_is_an_error(tmp_path: Path) -> None:
    (tmp_path / "state-dropped.json").write_text('{"dropped_at": "2026-12-03T05:12:03"}')
    with pytest.raises(ReplicatorError, match="is not one this version wrote"):
        host_state.read_drop_marker(tmp_path, **TARGET, config_path=_config(tmp_path))


def test_the_marker_is_refused_while_a_read_only_command_runs(tmp_path: Path) -> None:
    readonly.enter("status")
    with pytest.raises(PermissionError):
        host_state.write_drop_marker(tmp_path, _marker())
    assert list(tmp_path.iterdir()) == [] and len(readonly.refusals) == 1
    readonly.leave()
    host_state.write_drop_marker(tmp_path, _marker())
    readonly.enter("status")                                         # reading it is allowed
    assert host_state.read_drop_marker(tmp_path, **TARGET, config_path=_config_ro(tmp_path)) == _marker()
    assert readonly.refusals == []


def _config_ro(tmp_path: Path) -> Path:
    return tmp_path / "etc" / "config.yaml"                         # need not exist to be read


# --------------------------------------------------------------------------- the teardown record


DONE = datetime(2026, 12, 3, 9, 0, 0, tzinfo=timezone.utc)


def _record(state: Path) -> TeardownRecord:
    record = TeardownRecord(host_done_at=DONE, by="ssm-user", rolled_back=False, delete_clone=False,
                            clone="app-fallback", original="app", region="ap-northeast-2",
                            kinesis_stream_arn="arn:aws:kinesis:ap-northeast-2:111122223333:stream/dfr-cdc",
                            cdc_stream_id="wxyz2345abcd6789efgh0ijklm", instance_id="i-0aaaaaaaaaaaaaaaa",
                            role="dfr-host")
    (state / TEARDOWN_RECORD).write_text(json.dumps(record_json(record)))
    return record


def _log(tmp_path: Path, *rows: str) -> activity.Settings:
    path = tmp_path / "activity.log"
    path.write_text("".join(row + "\n" for row in rows))
    return activity.Settings(path=str(path))


def _line(at: datetime, command: str, result: str = "exit 0 · 0.3s") -> str:
    return activity.line(command.split(), result=result, now=at, user="ssm-user")


def test_the_teardown_record_stands_until_a_new_fallback_is_set_up(tmp_path: Path) -> None:
    config = _config(tmp_path)
    assert host_state.current_teardown(tmp_path, config_path=config, settings=_log(tmp_path)) is None
    record = _record(tmp_path)
    later = DONE + timedelta(hours=1)
    # Before it, the teardown's own AWS part after it, a failed print after it: it stands.
    settings = _log(tmp_path, _line(DONE - timedelta(days=9), "setup"), _line(DONE - timedelta(days=8), "setup clone"),
                    _line(later, "setup teardown", "exit 0 · 0.4s · tools 2"),
                    _line(later, "setup stream", "exit 2 · 0.1s · error: the configuration is invalid"),
                    _line(later, "status"))
    assert host_state.current_teardown(tmp_path, config_path=config, settings=settings) == record
    _clone_drop_in(config, DONE - timedelta(days=8))
    assert host_state.current_teardown(tmp_path, config_path=config, settings=settings) == record


@pytest.mark.parametrize("command", ["setup", "setup prepare", "setup aws", "setup clone", "setup stream",
                                     "--debug setup clone"])
def test_a_later_setup_line_supersedes_the_teardown_record(tmp_path: Path, command: str) -> None:
    config = _config(tmp_path)
    _record(tmp_path)
    settings = _log(tmp_path, _line(DONE + timedelta(days=1), command, "exit 0 · 0.3s · tools 2"))
    assert host_state.current_teardown(tmp_path, config_path=config, settings=settings) is None


def test_a_newer_clone_drop_in_supersedes_the_teardown_record(tmp_path: Path) -> None:
    config = _config(tmp_path)
    _record(tmp_path)
    _clone_drop_in(config, DONE + timedelta(days=1))
    assert host_state.current_teardown(tmp_path, config_path=config, settings=_log(tmp_path)) is None


def test_a_setup_line_in_the_moved_away_log_counts(tmp_path: Path) -> None:
    config = _config(tmp_path)
    _record(tmp_path)
    settings = _log(tmp_path, _line(DONE + timedelta(days=2), "status"))
    (tmp_path / "activity.log.1").write_text(_line(DONE + timedelta(days=1), "setup") + "\n")
    assert host_state.current_teardown(tmp_path, config_path=config, settings=settings) is None


def test_reading_the_records_writes_nothing_in_the_read_only_mode(tmp_path: Path) -> None:
    config = _config(tmp_path)
    record = _record(tmp_path)
    settings = _log(tmp_path, _line(DONE - timedelta(days=1), "setup"))
    readonly.enter("status")
    assert host_state.current_teardown(tmp_path, config_path=config, settings=settings) == record
    assert readonly.refusals == []
