# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Writing the tool's drop-ins: dfr config set (S17), --by setup-clone (§2.2.5, D9-D11, D24); installing the
first configuration (S16)."""

from __future__ import annotations

import copy
import shlex
import stat
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

import pytest
import yaml

from dsql_fallback_replicator import envfile
from dsql_fallback_replicator.cli import surface
from dsql_fallback_replicator.config import layers, paths, write
from dsql_fallback_replicator.config.layers import CLONE_DROP_IN, LOCAL_DROP_IN, ConfigInvalid, load_layers
from dsql_fallback_replicator.config.write import CLONE_KEYS, parse_assignments
from dsql_fallback_replicator.errors import ConfigError, ReplicatorError
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.runnable import Command

from .conftest import _MINIMAL
from .runnable_checks import parser_commands, problems

NOW = datetime(2026, 12, 1, 5, 2, 11, tzinfo=timezone.utc)
CLONE_HOST = "app-fallback.cluster-c1a2b3c4d5e6.ap-northeast-2.rds.amazonaws.com"
CLONE_SECRET = "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:rds!cluster-clone-XyZ789"


def _main(tmp_path: Path, extra: Optional[dict[str, Any]] = None, mode: int = 0o640) -> Path:
    data = copy.deepcopy(_MINIMAL)
    data.update(extra or {})
    path = tmp_path / "config.yaml"
    path.write_text(yaml.safe_dump(data, sort_keys=False), encoding="utf-8")
    path.chmod(mode)
    return path


def _set(path: Path, *args: str, strict: bool = True, environ: Optional[dict[str, str]] = None,
         user: Optional[str] = "ssm-user", **kwargs: Any) -> write.WriteResult:
    """``dfr config set ARG...``; ``strict`` False: the unset alias (``--if-set``)."""
    loaded = load_layers(path, environ=environ or {})
    edits = parse_assignments(args, strict=strict)
    return write.write(loaded, drop_in=kwargs.pop("drop_in", LOCAL_DROP_IN), edits=edits,
                       written_by=kwargs.pop("written_by", "dfr config set"), user=user, now=NOW, **kwargs)


def _local(path: Path) -> Path:
    return path.parent / "config.d" / LOCAL_DROP_IN


def _data(file: Path) -> dict[str, Any]:
    return yaml.safe_load(file.read_text()) or {}


def _texts(commands: tuple[Command, ...]) -> list[str]:
    return [c.text for c in commands]


def _undo(path: Path, result: write.WriteResult) -> None:
    """Run ``result``'s inverse as printed: always one dfr config set."""
    for command in result.inverse:
        words = shlex.split(command.text)
        assert words[:3] == ["dfr", "config", "set"], command
        _set(path, *words[3:])


def _runnable(commands: tuple[Command, ...], *placeholders: str) -> None:
    """D108: every command parses as printed, once dfr config is in the parser (wave 1b's merge)."""
    if "config" in parser_commands():
        assert problems(commands, known_placeholders=placeholders) == [], commands


# --------------------------------------------------------------------------- what is written

def test_values_are_written_as_the_model_types_them(tmp_path: Path) -> None:
    path = _main(tmp_path)
    result = _set(path, "concurrency.workers=8", "observability.log_level=debug", "verify.enabled=false",
                  "baseline.start=at-timestamp", "baseline.cutover_at=2026-12-01T13:59:00+09:00")
    local = _local(path)
    assert result.file == local and result.backup is None and result.written
    text = local.read_text()
    assert text.startswith("# dsql-fallback-replicator: written by dfr config set on 2026-12-01T05:02:11Z as "
                           "ssm-user.\n# The tool rewrites this file whole: do not edit it. To change a value: dfr "
                           "config set KEY=VALUE;\n# dfr config KEY shows which file sets it.\n")
    assert _data(local) == {"baseline": {"start": "at-timestamp", "cutover_at": "2026-12-01T04:59:00Z"},
                            "concurrency": {"workers": 8}, "observability": {"log_level": "DEBUG"},
                            "verify": {"enabled": False}}
    assert "cutover_at: '2026-12-01T04:59:00Z'" in text        # a string YAML 1.1 cannot turn into a time
    assert result.loaded.config.concurrency.workers == 8
    assert result.loaded.origin("concurrency.workers").label(result.loaded.base) == "config.d/90-local.yaml:" + str(
        next(n for n, line in enumerate(text.splitlines(), 1) if "workers" in line))
    assert result.sections == ("baseline", "concurrency", "observability", "verify")
    change = next(c for c in result.changes if c.dotted == "observability.log_level")
    assert (change.before, change.after, change.before_origin.kind) == ("INFO", "DEBUG", "default")
    assert change.after_origin.drop_in == LOCAL_DROP_IN
    layer = result.loaded.layer(LOCAL_DROP_IN)
    assert layer is not None and (layer.written_by, layer.written_as) == ("dfr config set", "ssm-user")


def test_the_header_says_through_session_manager_for_root_or_nobody(tmp_path: Path) -> None:
    path = _main(tmp_path)
    for user in (None, "root"):
        _set(path, f"concurrency.workers={3 if user else 4}", user=user, drop_in=CLONE_DROP_IN, replace=True,
             written_by="dfr setup clone")
        first = (tmp_path / "config.d" / CLONE_DROP_IN).read_text().splitlines()[0]
        assert first == "# dsql-fallback-replicator: written by dfr setup clone on 2026-12-01T05:02:11Z through " \
                        "Session Manager."
        assert layers.HEADER.match(first)


def test_null_on_an_optional_key_is_written(tmp_path: Path) -> None:
    path = _main(tmp_path)
    result = _set(path, "evidence.ledger_retention_hours=null", "observability.activity_log=null")
    assert _data(_local(path)) == {"observability": {"activity_log": None}}
    assert "observability:\n  activity_log: null\n" in _local(path).read_text()
    assert result.loaded.config.observability.activity_log is None
    assert result.notes == ("nothing changed: evidence.ledger_retention_hours is null already (the default)",)


def test_add_and_remove_write_the_whole_resulting_list(tmp_path: Path) -> None:
    path = _main(tmp_path, {"mapping": {"exclude_tables": ["app.audit", "app.tmp"]}})
    result = _set(path, "mapping.exclude_tables+=app.cache")
    assert _data(_local(path)) == {"mapping": {"exclude_tables": ["app.audit", "app.tmp", "app.cache"]}}
    assert _texts(result.inverse) == ["dfr config set mapping.exclude_tables-=app.cache"]
    result = _set(path, "mapping.exclude_tables-=app.audit")
    assert _data(_local(path)) == {"mapping": {"exclude_tables": ["app.tmp", "app.cache"]}}
    assert _texts(result.inverse) == ["dfr config set mapping.exclude_tables+=app.audit"]
    assert result.changes[0].before == ["app.audit", "app.tmp", "app.cache"]
    assert result.changes[0].after == ["app.tmp", "app.cache"]
    result = _set(path, "mapping.exclude_tables+=app.tmp")
    assert not result.written and result.inverse == ()
    assert result.notes == ("nothing changed: mapping.exclude_tables has app.tmp already (config.d/90-local.yaml:5)",)
    result = _set(path, "mapping.exclude_tables-=app.nope")
    assert result.notes[0].startswith("nothing changed: mapping.exclude_tables does not have app.nope (")


def test_a_map_of_lists_takes_the_table_as_its_key(tmp_path: Path) -> None:
    path = _main(tmp_path, {"mapping": {"exclude_columns": {"app.orders": ["note"]}}})
    result = _set(path, "mapping.exclude_columns.app.customers+=full_name")
    assert _data(_local(path)) == {"mapping": {"exclude_columns": {"app.customers": ["full_name"]}}}
    assert result.loaded.config.mapping.exclude_columns == {"app.orders": ["note"], "app.customers": ["full_name"]}
    change = result.changes[0]
    assert (change.dotted, change.before, change.after) == ("mapping.exclude_columns.app.customers", None,
                                                             ["full_name"])
    assert _texts(result.inverse) == ["dfr config set mapping.exclude_columns.app.customers-=full_name"]
    _set(path, "mapping.exclude_columns.app.orders+=memo")
    assert _data(_local(path))["mapping"]["exclude_columns"]["app.orders"] == ["note", "memo"]
    _runnable(result.inverse)
    result = _set(path, "mapping.column_overrides.app.orders.total=numeric")
    assert result.loaded.config.mapping.column_overrides == {"app.orders": {"total": "numeric"}}


def test_the_unset_alias_takes_a_key_out_of_90_local_only(tmp_path: Path) -> None:
    path = _main(tmp_path, {"concurrency": {"workers": 2}})
    _set(path, "concurrency.workers=8", "lease.ttl_seconds=90")
    result = _set(path, "concurrency.workers=", strict=False)
    assert _data(_local(path)) == {"lease": {"ttl_seconds": 90}}
    assert result.loaded.config.concurrency.workers == 2
    assert result.changes[0].after_origin.label(result.loaded.base).startswith("config.yaml:")
    assert _texts(result.inverse) == ["dfr config set concurrency.workers=8"]
    result = _set(path, "concurrency.workers=", strict=False)
    assert not result.written
    line = next(n for n, text in enumerate(path.read_text().splitlines(), 1) if "workers" in text)
    assert result.notes == (f"nothing to unset: concurrency.workers comes from config.yaml:{line}",)
    assert _set(path, "verify.chunk_rows=", strict=False).notes == (
        "nothing to unset: verify.chunk_rows comes from the default",)
    _set(path, "lease.ttl_seconds=", strict=False)
    assert _data(_local(path)) == {}             # the header alone: the sections it emptied are gone too
    assert load_layers(path, environ={}).config.lease.ttl_seconds == 60


def test_nothing_changed_writes_nothing(tmp_path: Path) -> None:
    path = _main(tmp_path, {"concurrency": {"workers": 8}})
    result = _set(path, "concurrency.workers=8", "observability.log_level=INFO")
    assert not result.written and not _local(path).exists() and result.backup is None
    assert result.notes == (f"nothing changed: concurrency.workers is 8 already (config.yaml:"
                            f"{next(n for n, t in enumerate(path.read_text().splitlines(), 1) if 'workers' in t)})",
                            "nothing changed: observability.log_level is INFO already (the default)")


# --------------------------------------------------------------------------- the clone's file, replaced whole

def test_replace_writes_the_clone_file_whole_and_has_no_inverse(tmp_path: Path) -> None:
    path = _main(tmp_path)
    clone = tmp_path / "config.d" / CLONE_DROP_IN
    first = _set(path, f"target.host={CLONE_HOST}", f"target.credentials.secret_arn={CLONE_SECRET}",
                 "baseline.start=at-timestamp", "baseline.cutover_at=2026-12-01T04:59:00Z", user=None,
                 drop_in=CLONE_DROP_IN, replace=True, written_by="dfr setup clone")
    assert first.inverse == () and first.backup is None
    assert _data(clone) == {"target": {"host": CLONE_HOST, "credentials": {"secret_arn": CLONE_SECRET}},
                            "baseline": {"start": "at-timestamp", "cutover_at": "2026-12-01T04:59:00Z"}}
    assert first.sections == ("target", "baseline")
    assert first.loaded.origin("target.host").drop_in == CLONE_DROP_IN
    second = _set(path, f"target.host={CLONE_HOST}", "baseline.start=at-timestamp",
                  "baseline.cutover_at=2026-12-02T01:00:00Z", user=None, drop_in=CLONE_DROP_IN, replace=True,
                  written_by="dfr setup clone")
    assert second.backup == clone.with_name(CLONE_DROP_IN + ".bak")
    assert _data(second.backup)["target"]["credentials"]["secret_arn"] == CLONE_SECRET
    assert "credentials" not in _data(clone)["target"]          # whole: a key not given is gone
    gone = {c.dotted: c for c in second.changes}
    assert gone["target.credentials.secret_arn"].after == _MINIMAL["target"]["credentials"]["secret_arn"]
    assert gone["baseline.cutover_at"].after == "2026-12-02T01:00:00Z"
    assert "target.host" not in gone                             # the same value from the same file
    assert all(paths.resolve(key) for key in CLONE_KEYS)


# --------------------------------------------------------------------------- the steps of the write

def test_the_write_keeps_a_backup_and_renames_a_file_of_its_own(tmp_path: Path) -> None:
    path = _main(tmp_path)
    assert not (tmp_path / "config.d").exists()
    _set(path, "concurrency.workers=3")
    directory = tmp_path / "config.d"
    assert stat.S_IMODE(directory.stat().st_mode) == 0o750
    local = _local(path)
    before = local.stat().st_ino
    result = _set(path, "concurrency.workers=5")
    assert result.backup == directory / "90-local.yaml.bak"
    assert _data(result.backup) == {"concurrency": {"workers": 3}} and _data(local) == {"concurrency": {"workers": 5}}
    assert local.stat().st_ino != before                       # a new file renamed into place
    for file in (local, result.backup):
        assert stat.S_IMODE(file.stat().st_mode) == 0o640
    assert sorted(p.name for p in directory.iterdir()) == [".lock", "90-local.yaml", "90-local.yaml.bak"]
    assert load_layers(path, environ={}).config.concurrency.workers == 5      # the .bak is not read


def test_the_owner_given_is_the_files_owner(tmp_path: Path) -> None:
    path = _main(tmp_path)
    mine = (path.stat().st_uid, path.stat().st_gid)
    result = _set(path, "concurrency.workers=3", owner=mine)
    assert (result.file.stat().st_uid, result.file.stat().st_gid) == mine


def test_a_value_a_later_layer_replaces_is_put_back_with_what_wins(tmp_path: Path) -> None:
    """D11: the clone's step writes target.host, but 90-local.yaml sets it too and comes later."""
    path = _main(tmp_path)
    _set(path, f"target.host={CLONE_HOST}")
    clone = tmp_path / "config.d" / CLONE_DROP_IN
    with pytest.raises(ReplicatorError) as caught:
        _set(path, "target.host=other.cluster-c1a2b3c4d5e6.ap-northeast-2.rds.amazonaws.com", user=None,
             drop_in=CLONE_DROP_IN, replace=True, written_by="dfr setup clone")
    error = caught.value
    assert error.what == "target.host is not in effect: config.d/90-local.yaml:5 sets it and comes later"
    assert error.exit_code == ExitCode.RUNTIME_ERROR
    assert error.why == "the previous 50-clone.yaml was put back: nothing changed"
    assert error.action == "90-local.yaml sets it too and comes later: take it out there, then write it again"
    assert _texts(error.commands) == ["dfr config set target.host="]
    _runnable(error.commands)
    assert not clone.exists()                                   # there was none before: none now
    assert load_layers(path, environ={}).config.target.host == CLONE_HOST


def test_a_value_a_dfr_variable_replaces_names_the_env_file_line(tmp_path: Path) -> None:
    path = _main(tmp_path)
    _set(path, "concurrency.workers=3")
    env = tmp_path / "env"
    env.write_text("# set by hand\nDFR_TARGET_PASSWORD='x'\nDFR__CONCURRENCY__WORKERS=6\n")
    env.chmod(0o640)
    environ = {envfile.ENV_FILE_ENV: str(env)}
    envfile.load(environ)
    with pytest.raises(ReplicatorError) as caught:
        _set(path, "concurrency.workers=4", environ=environ)
    error = caught.value
    assert error.what == "concurrency.workers is not in effect: DFR__CONCURRENCY__WORKERS (env file) sets it and " \
                         "comes later"
    assert error.action == (f"the variable DFR__CONCURRENCY__WORKERS in {env} (line 3) replaces it: take that line "
                            "out, then write it again")
    assert _texts(error.commands) == [f"sudoedit {env}"]
    assert _data(_local(path)) == {"concurrency": {"workers": 3}}       # the previous file is back
    with pytest.raises(ReplicatorError) as caught:
        _set(path, "concurrency.workers=4", environ={"DFR__CONCURRENCY__WORKERS": "7"})
    assert _texts(caught.value.commands) == ["unset DFR__CONCURRENCY__WORKERS"]
    loaded = load_layers(path, environ={}, overrides=["concurrency.workers=7"])
    with pytest.raises(ReplicatorError) as caught:
        write.write(loaded, drop_in=LOCAL_DROP_IN, edits=parse_assignments(["concurrency.workers=4"]),
                    written_by="dfr config set", user=None)
    assert caught.value.action == "--set concurrency.workers on this command line replaces it: leave it out"
    assert _data(_local(path)) == {"concurrency": {"workers": 3}}


def test_a_written_file_dfr_could_not_read_is_put_back(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """As root (simulated): the new file is 0640 for an owner and group that are not dfr's."""
    path = _main(tmp_path, mode=0o644)
    info = path.stat()
    monkeypatch.setattr(layers, "_service_ids", lambda: (info.st_uid + 4242, frozenset({info.st_gid + 4242})))
    (tmp_path / "config.d").mkdir(mode=0o755)
    (tmp_path / "config.d").chmod(0o755)
    with pytest.raises(ConfigError) as caught:
        _set(path, "concurrency.workers=3")
    assert caught.value.what == f"{_local(path)} is not readable by the service user dfr"
    assert not _local(path).exists()


def test_two_writers_never_lose_each_others_change(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Each writer loads the configuration again under the lock: the second sees the first's key."""
    path = _main(tmp_path)
    _set(path, "concurrency.workers=2")
    planned = write._plan

    def slow(*args: Any, **kwargs: Any) -> Any:
        found = planned(*args, **kwargs)
        time.sleep(0.2)                    # both would have read the same file without the lock
        return found

    monkeypatch.setattr(write, "_plan", slow)
    loaded = load_layers(path, environ={})        # both start from the same load
    errors: list[BaseException] = []

    def run(key: str) -> None:
        try:
            write.write(loaded, drop_in=LOCAL_DROP_IN, edits=parse_assignments([key]), written_by="dfr config set",
                        user=None)
        except BaseException as exc:      # pragma: no cover - reported below
            errors.append(exc)

    threads = [threading.Thread(target=run, args=(key,)) for key in ("lease.ttl_seconds=90", "retry.max_retries=9")]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert errors == []
    assert _data(_local(path)) == {"concurrency": {"workers": 2}, "retry": {"max_retries": 9},
                                   "lease": {"ttl_seconds": 90}}


# --------------------------------------------------------------------------- plan: checks, writes nothing

def test_plan_validates_the_whole_model_with_the_candidate_and_writes_nothing(tmp_path: Path) -> None:
    path = _main(tmp_path)
    loaded = load_layers(path, environ={})
    data, after, changes = write.plan(loaded, drop_in=LOCAL_DROP_IN,
                                      edits=parse_assignments(["concurrency.workers=6"]))
    assert data == {"concurrency": {"workers": 6}} and after.config.concurrency.workers == 6
    assert [c.dotted for c in changes] == ["concurrency.workers"]
    assert not (tmp_path / "config.d").exists()
    with pytest.raises(ConfigInvalid) as caught:
        write.plan(loaded, drop_in=LOCAL_DROP_IN, edits=parse_assignments(["concurrency.workers=0"]))
    assert caught.value.what == "the configuration (config.yaml + config.d/90-local.yaml) is invalid: 1 problem"
    assert (caught.value.why or "").startswith("concurrency.workers: ")
    assert (caught.value.why or "").endswith("(config.d/90-local.yaml line 5)")
    with pytest.raises(ConfigInvalid, match="is invalid") as caught:
        write.plan(loaded, drop_in=LOCAL_DROP_IN, edits=parse_assignments(["baseline.start=at-timestamp"]))
    assert "requires cutover_at" in (caught.value.why or "")
    with pytest.raises(ValueError):
        write.plan(loaded, drop_in="20-mine.yaml", edits=[])


def test_a_candidate_is_never_written_over(tmp_path: Path) -> None:
    path = _main(tmp_path)
    loaded = load_layers(path, environ={}, main_text=path.read_text(), main_label=Path("/home/ssm-user/c.yaml"))
    with pytest.raises(ValueError):
        write.write(loaded, drop_in=LOCAL_DROP_IN, edits=parse_assignments(["concurrency.workers=6"]),
                    written_by="dfr config set", user=None)


# --------------------------------------------------------------------------- to undo

def test_the_inverse_of_every_form_puts_90_local_back(tmp_path: Path) -> None:
    """The inverse is one dfr config set, whatever was typed: the unset alias (not strict) too."""
    path = _main(tmp_path, {"mapping": {"exclude_tables": ["app.a"]}})
    first = _set(path, "concurrency.workers=8")
    assert _texts(first.inverse) == ["dfr config set concurrency.workers="]
    second = _set(path, "concurrency.workers=9", "baseline.start=at-timestamp",
                  "baseline.cutover_at=2026-12-01T04:59:00Z")
    # One command: baseline.start: at-timestamp needs cutover_at, so one key at a time would be
    # refused at the first.
    assert _texts(second.inverse) == ["dfr config set baseline.cutover_at= baseline.start= concurrency.workers=8"]
    third = _set(path, "baseline.cutover_at=", "baseline.start=", strict=False)
    assert _texts(third.inverse) == [
        "dfr config set baseline.start=at-timestamp baseline.cutover_at=2026-12-01T04:59:00Z"]
    _set(path, "mapping.exclude_tables+=app.b")
    _set(path, "mapping.exclude_tables-=app.a")
    assert _data(_local(path))["mapping"]["exclude_tables"] == ["app.b"]
    fourth = _set(path, "mapping.exclude_tables=", strict=False)
    assert fourth.loaded.config.mapping.exclude_tables == ["app.a"]
    assert _texts(fourth.inverse) == ["dfr config set mapping.exclude_tables+=app.b mapping.exclude_tables-=app.a"]
    _undo(path, fourth)
    assert _data(_local(path))["mapping"]["exclude_tables"] == ["app.b"]     # as it was before the unset
    null = _set(path, "observability.activity_log=null")
    assert _texts(null.inverse) == ["dfr config set observability.activity_log="]
    back = _set(path, "observability.activity_log=/var/log/x.log")
    assert _texts(back.inverse) == ["dfr config set observability.activity_log=null"]
    add = _set(path, "mapping.exclude_tables+=app.x", "mapping.exclude_tables+=app.y")
    assert _texts(add.inverse) == ["dfr config set mapping.exclude_tables-=app.y mapping.exclude_tables-=app.x"]
    for result in (first, second, third, fourth, null, back, add):
        _runnable(result.inverse)


def test_a_value_that_only_moves_to_another_file_changes_no_section(tmp_path: Path) -> None:
    """The sections are what run would do differently (digest.touches_init takes them): an unset
    that leaves the same value from config.yaml changes the origin, not the value."""
    path = _main(tmp_path, {"concurrency": {"workers": 2}, "lease": {"ttl_seconds": 60}})
    _set(path, "concurrency.workers=8", "lease.ttl_seconds=90")
    _set(path, "concurrency.workers=2")              # 90-local.yaml now says what config.yaml says
    result = _set(path, "concurrency.workers=", "lease.ttl_seconds=", strict=False)
    assert {c.dotted: (c.before, c.after) for c in result.changes} == {
        "concurrency.workers": (2, 2), "lease.ttl_seconds": (90, 60)}
    assert result.sections == ("lease",)


def test_the_clone_file_with_the_same_values_is_not_written_again(tmp_path: Path) -> None:
    path = _main(tmp_path)
    args = (f"target.host={CLONE_HOST}", "baseline.start=at-timestamp", "baseline.cutover_at=2026-12-01T04:59:00Z")
    kwargs: dict[str, Any] = {"user": None, "drop_in": CLONE_DROP_IN, "replace": True, "written_by": "dfr setup clone"}
    _set(path, *args, **kwargs)
    clone = tmp_path / "config.d" / CLONE_DROP_IN
    before = clone.stat().st_ino
    again = _set(path, *args, **kwargs)
    assert not again.written and again.backup is None and clone.stat().st_ino == before
    assert again.notes == ("nothing changed: config.d/50-clone.yaml has these values already",)
    assert not clone.with_name(CLONE_DROP_IN + ".bak").exists()


# --------------------------------------------------------------------------- dfr config set's syntax (S17, §7.2)

def _line_of(path: Path, word: str) -> int:
    return next(n for n, text in enumerate(path.read_text().splitlines(), 1) if word in text)


def test_each_form_of_an_assignment_is_its_edit() -> None:
    edits = parse_assignments(["concurrency.workers=8", "mapping.exclude_tables+=app.audit",
                               "mapping.exclude_tables-=app.tmp", "observability.sns_topic_arn=",
                               "observability.activity_log=null", "mapping.exclude_columns.app.orders+=note",
                               "observability.log_level=DEBUG=x"])
    assert [(e.op, e.dotted, e.value, e.strict) for e in edits] == [
        ("set", "concurrency.workers", 8, False),
        ("add", "mapping.exclude_tables", "app.audit", False),
        ("remove", "mapping.exclude_tables", "app.tmp", False),
        ("unset", "observability.sns_topic_arn", None, True),
        ("set", "observability.activity_log", None, False),
        ("add", "mapping.exclude_columns.app.orders", "note", False),
        ("set", "observability.log_level", "DEBUG=x", False)]            # split at the first =
    assert edits[5].path.segments == ("mapping", "exclude_columns", "app.orders")
    assert [e.strict for e in parse_assignments(["concurrency.workers="], strict=False)] == [False]
    # A map entry is set and taken out the same way; its table may end in - when the map holds lists.
    edits = parse_assignments(["mapping.column_overrides.app.orders.total=numeric", "mapping.table_overrides.app.t=",
                               "mapping.exclude_columns.app.t--=note"])
    assert [(e.op, e.path.segments, e.value) for e in edits] == [
        ("set", ("mapping", "column_overrides", "app.orders", "total"), "numeric"),
        ("unset", ("mapping", "table_overrides", "app.t"), None),
        ("remove", ("mapping", "exclude_columns", "app.t-"), "note")]


def test_a_list_key_with_a_trailing_minus_is_a_remove() -> None:
    [edit] = parse_assignments(["mapping.include_schemas-=billing"])
    assert (edit.op, edit.dotted, edit.value) == ("remove", "mapping.include_schemas", "billing")
    [edit] = parse_assignments(["mapping.exclude_columns.app.orders-=note"])
    assert (edit.op, edit.path.segments) == ("remove", ("mapping", "exclude_columns", "app.orders"))


def test_the_refused_assignments_say_what_to_type() -> None:
    with pytest.raises(ConfigError) as caught:
        parse_assignments(["mapping.exclude_tables=app.tmp"])
    assert caught.value.what == "mapping.exclude_tables is a list: = sets single values"
    assert _texts(caught.value.commands) == ["dfr config set mapping.exclude_tables+=app.tmp"]
    assert caught.value.exit_code == ExitCode.CONFIG_ERROR
    _runnable(caught.value.commands)
    with pytest.raises(ConfigError) as caught:
        parse_assignments(["mapping.exclude_tables=[app.a, app.b]"])
    assert _texts(caught.value.commands) == ['dfr config set "mapping.exclude_tables+=<schema.table>"']
    _runnable(caught.value.commands, "<schema.table>")
    with pytest.raises(ConfigError) as caught:
        parse_assignments(["mapping.exclude_columns.app.orders=note"])
    assert _texts(caught.value.commands) == ["dfr config set mapping.exclude_columns.app.orders+=note"]
    with pytest.raises(ConfigError) as caught:
        parse_assignments(["observability.log_level+=DEBUG"])
    assert caught.value.what == "observability.log_level is a single value: += and -= work on lists"
    assert _texts(caught.value.commands) == ["dfr config set observability.log_level=DEBUG"]
    with pytest.raises(ConfigError) as caught:
        parse_assignments(["concurrency.workers-="])
    assert caught.value.what == "concurrency.workers is a single value: += and -= work on lists"
    assert caught.value.commands == ()
    with pytest.raises(ConfigError) as caught:
        parse_assignments(["concurrency.wrokers+=3"])
    assert caught.value.what == "concurrency.wrokers is not a configuration key"
    assert caught.value.why == "did you mean concurrency.workers?"
    with pytest.raises(ConfigError, match=r"^mapping.exclude_tables\+= names no item$"):
        parse_assignments(["mapping.exclude_tables+="])
    with pytest.raises(ConfigError) as caught:
        parse_assignments(["concurrency.workers=null"])
    assert caught.value.what == "concurrency.workers cannot be null" and caught.value.commands == ()
    with pytest.raises(ConfigError) as caught:
        parse_assignments(["concurrency.workers"])
    assert caught.value.what == "concurrency.workers is not KEY=VALUE"
    with pytest.raises(ConfigError) as caught:
        parse_assignments(["mapping.exclude_tables"])
    assert _texts(caught.value.commands) == ['dfr config set "mapping.exclude_tables+=<schema.table>"']
    with pytest.raises(ConfigError, match="is a section, not a key"):
        parse_assignments(["concurrency=3"])
    with pytest.raises(ConfigError, match="does not name an entry of mapping.exclude_columns"):
        parse_assignments(["mapping.exclude_columns+=full_name"])
    with pytest.raises(ConfigError, match="config set needs KEY=VALUE"):
        parse_assignments([])


@pytest.mark.parametrize("args", [("concurrency.workers=8", "concurrency.workers=2"),
                                  ("concurrency.workers=8", "concurrency.workers="),
                                  ("mapping.exclude_tables=", "mapping.exclude_tables+=app.a"),
                                  ("mapping.exclude_columns.app.t+=note", "mapping.exclude_columns.app.t=")])
def test_a_key_set_or_taken_out_is_named_once(args: tuple[str, ...]) -> None:
    """plan() weighs each edit against the values from before the command: K=8 K=2 over a 2 would
    write 8 (the second "changes nothing"), and K= K+=a would add to the list K= took out."""
    with pytest.raises(ConfigError) as caught:
        parse_assignments(args)
    assert caught.value.what.endswith(" is named more than once")
    assert caught.value.exit_code == ExitCode.CONFIG_ERROR
    edits = parse_assignments(["mapping.exclude_tables+=app.a", "mapping.exclude_tables-=app.b",
                               "mapping.exclude_tables+=app.c"])
    assert [e.op for e in edits] == ["add", "remove", "add"]


def test_a_list_changed_back_and_forth_is_undone_as_printed(tmp_path: Path) -> None:
    """The inverse keeps every argument: K+=a K-=a K+=a is not K+=a K-=a."""
    path = _main(tmp_path, {"mapping": {"exclude_tables": ["app.a"]}})
    result = _set(path, "mapping.exclude_tables-=app.a", "mapping.exclude_tables+=app.a",
                     "mapping.exclude_tables-=app.a")
    assert result.loaded.config.mapping.exclude_tables == []
    assert _texts(result.inverse) == ["dfr config set mapping.exclude_tables+=app.a mapping.exclude_tables-=app.a "
                                      "mapping.exclude_tables+=app.a"]
    _undo(path, result)
    assert load_layers(path, environ={}).config.mapping.exclude_tables == ["app.a"]


@pytest.mark.parametrize("arg", ["mapping.column_overrides.app.orders.total-=numeric",
                                 "mapping.column_overrides.app.orders.total+=numeric",
                                 "mapping.column_expressions.app.orders.total-=",
                                 "mapping.table_overrides.app.orders-=app.orders_v2"])
def test_a_named_single_value_ending_in_plus_or_minus_is_ambiguous(arg: str) -> None:
    with pytest.raises(ConfigError) as caught:
        parse_assignments([arg])
    assert caught.value.what == f"{arg} is ambiguous"
    assert "cannot tell a name that ends in + or - from += and -=" in (caught.value.why or "")
    assert caught.value.action == "put it in config.yaml: the tool does not write such a name"
    assert caught.value.commands == () and caught.value.exit_code == ExitCode.CONFIG_ERROR


def test_key_equals_nothing_takes_the_key_out_of_90_local(tmp_path: Path) -> None:
    path = _main(tmp_path, {"concurrency": {"workers": 2}})
    _set(path, "concurrency.workers=8", "lease.ttl_seconds=90")
    result = _set(path, "concurrency.workers=")
    assert _data(_local(path)) == {"lease": {"ttl_seconds": 90}}
    assert result.loaded.config.concurrency.workers == 2
    assert _texts(result.inverse) == ["dfr config set concurrency.workers=8"]
    _runnable(result.inverse)


def test_key_equals_nothing_for_a_key_90_local_does_not_set_is_refused(tmp_path: Path) -> None:
    """S17: exit 2, nothing written (no config.d either), KEY=null when the key takes a null."""
    topic = "arn:aws:sns:ap-northeast-2:111122223333:dfr"
    path = _main(tmp_path, {"observability": {"sns_topic_arn": topic}})
    loaded = load_layers(path, environ={})
    with pytest.raises(ConfigError) as caught:
        write.write(loaded, drop_in=LOCAL_DROP_IN, edits=parse_assignments(["observability.sns_topic_arn="]),
                    written_by="dfr config set", user=None)
    error = caught.value
    line = _line_of(path, "sns_topic_arn")
    assert error.what == (f"nothing to take out: config.d/90-local.yaml does not set observability.sns_topic_arn "
                          f"(config.yaml:{line} sets it)")
    assert error.why == "KEY= takes a key out of 90-local.yaml"
    assert error.action == "to set no value over config.yaml's"
    assert _texts(error.commands) == ["dfr config set observability.sns_topic_arn=null"]
    assert error.exit_code == ExitCode.CONFIG_ERROR
    _runnable(error.commands)
    assert not (tmp_path / "config.d").exists()
    with pytest.raises(ConfigError) as caught:               # plan() (the preview) refuses it the same way
        write.plan(loaded, drop_in=LOCAL_DROP_IN, edits=parse_assignments(["observability.sns_topic_arn="]))
    assert caught.value.what == error.what
    with pytest.raises(ConfigError) as caught:               # a key that takes no null: no command
        _set(path, "concurrency.workers=")
    assert caught.value.what == ("nothing to take out: config.d/90-local.yaml does not set concurrency.workers "
                                 "(it has its default)")
    assert caught.value.commands == () and caught.value.action is None
    with pytest.raises(ConfigError):                         # one refused key: none of the others is written
        _set(path, "concurrency.workers=4", "lease.ttl_seconds=")
    assert not (tmp_path / "config.d").exists()
    # A value a variable gives: a null in 90-local.yaml would not be in effect (D11), so no KEY=null.
    environ = {"DFR__OBSERVABILITY__ACTIVITY_LOG": "/var/log/x.log"}
    with pytest.raises(ConfigError) as caught:
        _set(path, "observability.activity_log=", environ=environ)
    assert caught.value.what == ("nothing to take out: config.d/90-local.yaml does not set observability.activity_log "
                                 "(DFR__OBSERVABILITY__ACTIVITY_LOG (environment) sets it)")
    assert caught.value.commands == () and caught.value.action is None
    with pytest.raises(ConfigError) as caught:               # the default: a null over it is in effect
        _set(path, "observability.activity_log=")
    assert caught.value.action == "to set no value over the default"
    assert _texts(caught.value.commands) == ["dfr config set observability.activity_log=null"]
    # The unset alias (not strict): a note, exit 0, as before.
    result = _set(path, "observability.sns_topic_arn=", strict=False)
    assert not result.written
    assert result.notes == (f"nothing to unset: observability.sns_topic_arn comes from config.yaml:{line}",)


def test_every_inverse_run_as_printed_puts_the_configuration_back(tmp_path: Path) -> None:
    """D108: the one printed dfr config set undoes the command, even when the keys depend on each
    other (baseline.start: at-timestamp needs cutover_at)."""
    path = _main(tmp_path, {"mapping": {"exclude_tables": ["app.a"]}})
    _set(path, "concurrency.workers=3")
    # Values other than the defaults: KEY= then has something to take out when the step runs again.
    steps = [("baseline.start=at-timestamp", "baseline.cutover_at=2026-12-01T04:59:00Z", "concurrency.workers=5"),
             ("baseline.start=", "baseline.cutover_at="),
             ("mapping.exclude_tables+=app.b", "mapping.exclude_tables+=app.c"),
             ("mapping.exclude_tables-=app.a", "mapping.exclude_tables-=app.b"),
             ("mapping.exclude_tables=", "concurrency.workers="),
             ("mapping.exclude_columns.app.orders+=note", "observability.activity_log=null")]

    def effective() -> dict[str, Any]:
        # The lists' items as a set (an undone remove adds the item back at the end), and a table
        # with no column excluded as no entry (an undone += leaves its empty list in 90-local.yaml).
        dump = load_layers(path, environ={}).config.model_dump(mode="json")
        dump["mapping"]["exclude_tables"] = sorted(dump["mapping"]["exclude_tables"])
        dump["mapping"]["exclude_columns"] = {k: v for k, v in dump["mapping"]["exclude_columns"].items() if v}
        return dump

    for args in steps:
        before = effective()
        result = _set(path, *args)
        assert result.written and effective() != before, args
        assert len(result.inverse) == 1, args
        _undo(path, result)
        assert effective() == before, (args, _texts(result.inverse))
        _set(path, *args)


@pytest.mark.parametrize("typed", [("add", "mapping.exclude_tables=app.b"), ("remove", "mapping.exclude_tables=app.a"),
                                   ("unset", "concurrency.workers", "lease.ttl_seconds")], ids=lambda t: t[0])
def test_an_old_verb_typed_is_undone_with_dfr_config_set(tmp_path: Path, typed: tuple[str, ...]) -> None:
    """Old names print the new one: dfr config add, remove and unset, as surface.rewrite turns them
    into dfr config set, print their undo as one dfr config set that puts the file back."""
    path = _main(tmp_path, {"mapping": {"exclude_tables": ["app.a"]}})
    _set(path, "concurrency.workers=8", "lease.ttl_seconds=90")
    words, notice = surface.rewrite(["config", *typed])
    assert words[:2] == ["config", "set"] and notice, words
    before = load_layers(path, environ={}).config.model_dump(mode="json")
    result = _set(path, *(w for w in words[2:] if w != surface.IF_SET), strict=surface.IF_SET not in words)
    assert result.written and result.inverse, typed
    assert all(c.text.startswith("dfr config set ") for c in result.inverse), _texts(result.inverse)
    _runnable(result.inverse)
    _undo(path, result)
    assert load_layers(path, environ={}).config.model_dump(mode="json") == before, _texts(result.inverse)


def test_a_value_a_later_layer_replaces_names_the_set_form(tmp_path: Path) -> None:
    path = _main(tmp_path)
    _set(path, f"target.host={CLONE_HOST}", "concurrency.workers=3")
    loaded = load_layers(path, environ={})
    with pytest.raises(ReplicatorError) as caught:
        write.write(loaded, drop_in=CLONE_DROP_IN, edits=parse_assignments(
            [f"target.host={CLONE_HOST.replace('app-', 'other-')}", "concurrency.workers=5"]),
            replace=True, written_by="dfr setup clone", user=None)
    assert _texts(caught.value.commands) == ["dfr config set target.host= concurrency.workers="]
    _runnable(caught.value.commands)


# --------------------------------------------------------------------------- install_main (§6.2 step 4)

def _text() -> str:
    return yaml.safe_dump(_MINIMAL, sort_keys=False)


def test_install_main_writes_a_new_file_with_its_mode_and_owner(tmp_path: Path,
                                                                 monkeypatch: pytest.MonkeyPatch) -> None:
    path = tmp_path / "config.yaml"
    chowns: list[tuple[int, int]] = []
    real_fchown = write.os.fchown

    def fchown(fd: int, uid: int, gid: int) -> None:
        chowns.append((uid, gid))
        info = write.os.fstat(fd)
        real_fchown(fd, info.st_uid, info.st_gid)           # root:dfr is not ours to give: record it

    monkeypatch.setattr(write.os, "fchown", fchown)
    loaded = write.install_main(path, _text(), owner=(0, 4242), environ={})
    assert chowns == [(0, 4242)]
    assert stat.S_IMODE(path.stat().st_mode) == 0o640
    assert path.read_text() == _text()
    assert loaded.config.target.host == _MINIMAL["target"]["host"]
    assert sorted(p.name for p in tmp_path.iterdir()) == ["config.yaml"]        # no temporary file left


def test_install_main_as_the_caller_does_no_chown(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def no_chown(*args: Any) -> None:
        raise AssertionError("no chown without an owner")

    monkeypatch.setattr(write.os, "fchown", no_chown)
    path = tmp_path / "config.yaml"
    write.install_main(path, _text(), owner=None, environ={})
    assert path.stat().st_uid == tmp_path.stat().st_uid
    assert stat.S_IMODE(path.stat().st_mode) == 0o640


@pytest.mark.parametrize("existing", ["file", "symlink"])
def test_install_main_never_writes_over_an_existing_file(tmp_path: Path, existing: str) -> None:
    path = tmp_path / "config.yaml"
    if existing == "file":
        path.write_text("# mine\n")
    else:
        path.symlink_to(tmp_path / "nowhere.yaml")             # a dangling link counts as a file there
    with pytest.raises(ReplicatorError) as caught:
        write.install_main(path, _text(), owner=None, environ={})
    assert caught.value.what == f"{path} exists already: nothing was written"
    assert caught.value.exit_code == ExitCode.RUNTIME_ERROR
    assert sorted(p.name for p in tmp_path.iterdir()) == ["config.yaml"]
    if existing == "file":
        assert path.read_text() == "# mine\n"


def test_install_main_refuses_a_file_that_appears_meanwhile(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The no-clobber link: a file written between the look and the link stays as it is."""
    path = tmp_path / "config.yaml"
    real_link = write.os.link

    def racing_link(source: Any, target: Any) -> None:
        Path(target).write_text("# theirs\n")
        real_link(source, target)

    monkeypatch.setattr(write.os, "link", racing_link)
    with pytest.raises(ReplicatorError) as caught:
        write.install_main(path, _text(), owner=None, environ={})
    assert caught.value.what == "a configuration appeared meanwhile: nothing was written"
    assert caught.value.exit_code == ExitCode.RUNTIME_ERROR
    assert path.read_text() == "# theirs\n"
    assert sorted(p.name for p in tmp_path.iterdir()) == ["config.yaml"]


def test_install_main_leaves_no_temporary_file_when_the_write_fails(tmp_path: Path,
                                                                     monkeypatch: pytest.MonkeyPatch) -> None:
    def full(fd: int) -> None:
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(write.os, "fsync", full)
    path = tmp_path / "config.yaml"
    with pytest.raises(OSError, match="No space left"):
        write.install_main(path, _text(), owner=None, environ={})
    assert list(tmp_path.iterdir()) == []


def test_install_main_takes_back_a_configuration_that_does_not_load(tmp_path: Path) -> None:
    path = tmp_path / "config.yaml"
    with pytest.raises(ConfigError):
        write.install_main(path, "target:\n  engine: aurora-postgresql\n", owner=None, environ={})
    assert list(tmp_path.iterdir()) == []
