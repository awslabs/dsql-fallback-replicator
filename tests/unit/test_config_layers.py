# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""config.d: the drop-ins over config.yaml, their origins, and what the loader refuses (§2.2, §3.4)."""

from __future__ import annotations

import copy
import os
from pathlib import Path
from typing import Any, Optional

import pytest
import yaml

from dsql_fallback_replicator import envfile
from dsql_fallback_replicator.config import layers, loader
from dsql_fallback_replicator.config.layers import (
    CLONE_DROP_IN,
    LOCAL_DROP_IN,
    ConfigInvalid,
    Origin,
    drop_in_dir,
    drop_in_layers,
    load_layers,
    merge,
)
from dsql_fallback_replicator.errors import ConfigError
from dsql_fallback_replicator.exit_codes import ExitCode

from .conftest import _MINIMAL
from .runnable_checks import problems

CLONE_HOST = "app-fallback.cluster-c1a2b3c4d5e6.ap-northeast-2.rds.amazonaws.com"
TOOL_HEADER = ("# dsql-fallback-replicator: written by dfr setup clone on 2026-12-01T05:02:11Z through Session "
               "Manager.\n# The tool rewrites this file whole: do not edit it. To change a value: dfr config set "
               "KEY=VALUE;\n# dfr config show KEY shows which file sets it.\n")


def _file(path: Path, text: str, mode: int = 0o640) -> Path:
    path.write_text(text, encoding="utf-8")
    path.chmod(mode)
    return path


def setup_files(tmp_path: Path, main: Optional[dict[str, Any]] = None, name: str = "config.yaml",
                **drop_ins: str) -> Path:
    """``config.yaml`` (the minimal configuration unless ``main``) and its drop-ins, by name
    (``clone=`` for 50-clone.yaml, ``local=`` for 90-local.yaml, else ``n20_mine=`` for 20-mine.yaml)."""
    path = _file(tmp_path / name, yaml.safe_dump(copy.deepcopy(_MINIMAL) if main is None else main,
                                                  sort_keys=False))
    if drop_ins:
        directory = drop_in_dir(path)
        directory.mkdir(mode=0o750, exist_ok=True)
        directory.chmod(0o750)
        for key, text in drop_ins.items():
            file = {"clone": CLONE_DROP_IN, "local": LOCAL_DROP_IN}.get(key) or key.removeprefix("n").replace(
                "_", "-", 1) + ".yaml"
            _file(directory / file, text)
    return path


def _line_of(path: Path, needle: str) -> int:
    return next(n for n, line in enumerate(path.read_text().splitlines(), 1) if needle in line)


# --------------------------------------------------------------------------- layout and precedence

def test_the_drop_in_directory_follows_the_file_name() -> None:
    assert drop_in_dir("/etc/dsql-fallback-replicator/config.yaml") == Path("/etc/dsql-fallback-replicator/config.d")
    assert drop_in_dir(Path("/etc/dsql-fallback-replicator/rehearsal.yaml")) == Path(
        "/etc/dsql-fallback-replicator/rehearsal.d")


def test_merge_takes_mappings_key_by_key_and_replaces_lists_and_scalars_whole() -> None:
    lower = {"mapping": {"exclude_tables": ["app.a", "app.b"], "exclude_columns": {"app.t": ["x"]}},
             "concurrency": {"workers": 2, "batch_rows": 100}}
    upper = {"mapping": {"exclude_tables": ["app.c"], "exclude_columns": {"app.u": ["y"]}},
             "concurrency": {"workers": 8}}
    before = copy.deepcopy(lower)
    assert merge(lower, upper) == {
        "mapping": {"exclude_tables": ["app.c"], "exclude_columns": {"app.t": ["x"], "app.u": ["y"]}},
        "concurrency": {"workers": 8, "batch_rows": 100}}
    assert lower == before                       # neither side changes


def test_precedence_main_then_drop_ins_in_name_order_then_environment_then_set(tmp_path: Path) -> None:
    main = {**copy.deepcopy(_MINIMAL), "concurrency": {"workers": 1, "batch_rows": 100, "batch_wait_seconds": 0.5},
            "lease": {"ttl_seconds": 30}}
    path = setup_files(tmp_path, main, n20_mine="concurrency:\n  workers: 2\n  batch_rows: 200\n",
                       clone="concurrency:\n  workers: 3\n",
                       local="concurrency:\n  workers: 4\n  batch_rows: 400\nretry:\n  max_retries: 9\n")
    loaded = load_layers(path, environ={"DFR__CONCURRENCY__WORKERS": "5"}, overrides=["retry.max_retries=11"])
    cfg = loaded.config
    assert cfg.concurrency.workers == 5                       # environment over every file
    assert cfg.concurrency.batch_rows == 400                  # 90-local over 20-mine and config.yaml
    assert cfg.concurrency.batch_wait_seconds == 0.5          # only config.yaml sets it
    assert cfg.retry.max_retries == 11                        # --set over the drop-in
    assert cfg.lease.ttl_seconds == 30
    assert [layer.label(loaded.base) for layer in loaded.layers] == [
        "config.yaml", "config.d/20-mine.yaml", "config.d/50-clone.yaml", "config.d/90-local.yaml"]
    assert [layer.label(loaded.base) for layer in loaded.drop_ins()] == [
        "config.d/20-mine.yaml", "config.d/50-clone.yaml", "config.d/90-local.yaml"]
    assert loaded.label() == "config.yaml + config.d/20-mine.yaml + config.d/50-clone.yaml + config.d/90-local.yaml"
    local = tmp_path / "config.d" / LOCAL_DROP_IN
    assert loaded.origin("concurrency.batch_rows") == Origin("file", local, 3)
    assert loaded.origin("concurrency.batch_rows").label(loaded.base) == "config.d/90-local.yaml:3"
    assert loaded.origin("concurrency.batch_wait_seconds").label(loaded.base) == \
        f"config.yaml:{_line_of(path, 'batch_wait_seconds')}"
    assert loaded.origin("concurrency.workers") == Origin("environment", name="DFR__CONCURRENCY__WORKERS")
    assert loaded.origin("concurrency.workers").label() == "DFR__CONCURRENCY__WORKERS (environment)"
    assert loaded.origin("retry.max_retries").label() == "--set retry.max_retries"
    assert loaded.origin("verify.chunk_rows") == Origin("default") and Origin("default").label() == "default"
    assert [o.label(loaded.base) for o in loaded.shadowed[("concurrency", "workers")]] == [
        f"config.yaml:{_line_of(path, 'workers')}", "config.d/20-mine.yaml:2", "config.d/50-clone.yaml:2",
        "config.d/90-local.yaml:2"]
    assert loader.last_loaded() is loaded


def test_load_config_is_load_layers_config(tmp_path: Path) -> None:
    path = setup_files(tmp_path, local="observability:\n  log_level: debug\n")
    cfg = loader.load_config(path, environ={})
    assert cfg.observability.log_level == "DEBUG"
    assert loader.last_loaded() is not None and loader.last_loaded().config == cfg      # type: ignore[union-attr]
    assert loader.last_loaded().origin("observability.log_level").drop_in == LOCAL_DROP_IN  # type: ignore[union-attr]


def test_a_list_of_a_later_layer_replaces_the_list_and_an_empty_mapping_sets_nothing(tmp_path: Path) -> None:
    main = {**copy.deepcopy(_MINIMAL), "mapping": {"exclude_tables": ["app.audit", "app.tmp"],
                                                   "exclude_columns": {"app.t": ["a"]}}}
    path = setup_files(tmp_path, main, local="mapping:\n  exclude_tables:\n  - app.tmp\n  exclude_columns: {}\n")
    loaded = load_layers(path, environ={})
    assert loaded.config.mapping.exclude_tables == ["app.tmp"]
    assert loaded.config.mapping.exclude_columns == {"app.t": ["a"]}
    assert loaded.origin("mapping.exclude_tables").label(loaded.base) == "config.d/90-local.yaml:2"
    assert loaded.origin("mapping.exclude_columns.app.t").label(loaded.base) == \
        f"config.yaml:{_line_of(path, 'app.t:')}"


def test_values_lists_every_leaf_in_model_order_with_its_origin(tmp_path: Path) -> None:
    path = setup_files(tmp_path, clone=f"target:\n  host: {CLONE_HOST}\n",
                       local="mapping:\n  exclude_columns:\n    app.customers: [full_name]\n")
    loaded = load_layers(path, environ={})
    changed = [(key, value, origin.label(loaded.base)) for key, value, origin in loaded.values(changed_only=True)]
    assert [key for key, _, _ in changed] == ["source.cluster_id", "source.cdc_stream_id", "source.kinesis_stream_arn",
                                              "target.engine", "target.host", "target.credentials.secret_arn",
                                              "mapping.exclude_columns.app.customers"]
    assert changed[4] == ("target.host", CLONE_HOST, "config.d/50-clone.yaml:2")
    assert changed[6] == ("mapping.exclude_columns.app.customers", ["full_name"], "config.d/90-local.yaml:3")
    every = loaded.values()
    keys = [key for key, _, _ in every]
    assert keys.index("source.cluster_id") < keys.index("target.host") < keys.index("rollback.restore_triggers")
    assert ("verify.chunk_rows", loaded.config.verify.chunk_rows, Origin("default")) in every
    assert ("target.admin_credentials", None, Origin("default")) in every
    assert ("mapping.table_overrides", {}, Origin("default")) in every
    assert all(origin.kind == "default" for key, _, origin in every if key.startswith("rollback."))


# --------------------------------------------------------------------------- what replaced config.yaml's values

def test_replaced_names_who_replaced_each_key_of_config_yaml(tmp_path: Path) -> None:
    main = copy.deepcopy(_MINIMAL)
    main["mapping"] = {"exclude_tables": ["app.audit", "app.tmp"]}
    main["concurrency"] = {"workers": 2, "batch_rows": 100, "batch_wait_seconds": 1.0}
    main["lease"] = {"ttl_seconds": 30}
    main["retry"] = {"max_retries": 3}
    path = setup_files(tmp_path, main, clone=TOOL_HEADER + f"target:\n  host: {CLONE_HOST}\n",
                       local="mapping:\n  exclude_tables: [app.tmp]\n",
                       n20_mine="lease:\n  ttl_seconds: 45\nconcurrency:\n  batch_wait_seconds: 1\n")
    loaded = load_layers(path, environ={"DFR__CONCURRENCY__WORKERS": "6"}, overrides=["retry.max_retries=5"])
    found = {r.dotted: r for r in loaded.replaced()}
    assert {key: r.kind for key, r in found.items()} == {
        "target.host": "clone", "mapping.exclude_tables": "local", "lease.ttl_seconds": "operator",
        "concurrency.workers": "environment", "retry.max_retries": "set"}
    # batch_wait_seconds: 1 is 1.0: an equal value is nothing to look at.
    assert "concurrency.batch_wait_seconds" not in found
    host = found["target.host"]
    assert (host.value, host.effective) == (_MINIMAL["target"]["host"], CLONE_HOST)
    assert host.winner.label(loaded.base) == f"config.d/50-clone.yaml:{len(TOOL_HEADER.splitlines()) + 2}"
    tables = found["mapping.exclude_tables"]
    assert (tables.value, tables.effective) == (["app.audit", "app.tmp"], ["app.tmp"])
    assert found["concurrency.workers"].winner.name == "DFR__CONCURRENCY__WORKERS"


def test_an_environment_value_from_the_env_file_names_it(tmp_path: Path) -> None:
    env = _file(tmp_path / "env", "# overrides\nDFR__CONCURRENCY__WORKERS=7\n")
    environ = {envfile.ENV_FILE_ENV: str(env)}
    envfile.load(environ)
    loaded = load_layers(setup_files(tmp_path), environ=environ)
    origin = loaded.origin("concurrency.workers")
    assert origin == Origin("environment", env, 2, "DFR__CONCURRENCY__WORKERS")
    assert origin.label() == "DFR__CONCURRENCY__WORKERS (env file)"
    # The same name with another value in this process's environment: not the file's.
    assert load_layers(setup_files(tmp_path), environ={**environ, "DFR__CONCURRENCY__WORKERS": "3"}).origin(
        "concurrency.workers").file is None


def test_a_rehearsal_reads_its_own_drop_ins(tmp_path: Path) -> None:
    setup_files(tmp_path, clone=f"target:\n  host: {CLONE_HOST}\n")
    rehearsal = setup_files(tmp_path, name="rehearsal.yaml")
    assert load_layers(rehearsal, environ={}).config.target.host == _MINIMAL["target"]["host"]
    (tmp_path / "rehearsal.d").mkdir(mode=0o750)
    _file(tmp_path / "rehearsal.d" / LOCAL_DROP_IN, "concurrency:\n  workers: 3\n")
    loaded = load_layers(rehearsal, environ={})
    assert loaded.config.concurrency.workers == 3 and loaded.config.target.host == _MINIMAL["target"]["host"]
    assert loaded.label() == "rehearsal.yaml + rehearsal.d/90-local.yaml"


def test_only_yaml_files_of_their_own_are_read(tmp_path: Path) -> None:
    path = setup_files(tmp_path, local="concurrency:\n  workers: 3\n")
    directory = drop_in_dir(path)
    for name in ("90-local.yaml.bak", ".90-local.yaml.dfr-new", ".hidden.yaml", "README", "notes.yml", ".lock"):
        _file(directory / name, "concurrency:\n  workers: 9\n")
    loaded = load_layers(path, environ={})
    assert loaded.config.concurrency.workers == 3
    assert [layer.path.name for layer in loaded.drop_ins()] == [LOCAL_DROP_IN]


# --------------------------------------------------------------------------- the tool's header

def test_the_tool_header_is_read_back(tmp_path: Path) -> None:
    by_person = TOOL_HEADER.replace("dfr setup clone", "dfr config set").replace(
        "through Session Manager.", "as ssm-user.")
    path = setup_files(tmp_path, clone=TOOL_HEADER + f"target:\n  host: {CLONE_HOST}\n",
                       local=by_person + "concurrency:\n  workers: 3\n", n20_mine="lease:\n  ttl_seconds: 45\n")
    loaded = load_layers(path, environ={})
    mine, clone, local = loaded.drop_ins()
    assert (clone.written_by, clone.written_at, clone.written_as) == (
        "dfr setup clone", "2026-12-01T05:02:11Z", None)
    assert (local.written_by, local.written_at, local.written_as) == (
        "dfr config set", "2026-12-01T05:02:11Z", "ssm-user")
    assert (mine.written_by, mine.written_at, mine.written_as) == (None, None, None)
    assert loaded.layers[0].written_by is None


def test_drop_in_layers_names_who_wrote_each_and_what_it_sets(tmp_path: Path) -> None:
    """For dfr configure's first install (rank 8 of the 2026-12-09 CLI benchmark): the drop-ins
    of a config.yaml that is not there yet, each with its writer, time and keys."""
    by_person = TOOL_HEADER.replace("dfr setup clone", "dfr config set").replace(
        "through Session Manager.", "as ssm-user.")
    path = setup_files(tmp_path, clone=TOOL_HEADER + f"target:\n  host: {CLONE_HOST}\nbaseline:\n"
                                                     "  cutover_at: '2026-12-01T05:00:00Z'\n",
                       local=by_person + "mapping:\n  include_schemas: [app]\nobservability: {}\n",
                       n20_mine="concurrency:\n  workers: 3\n")
    path.unlink()                                       # a fresh install: only config.d is left
    mine, clone, local = drop_in_layers(path)
    assert [layer.path.name for layer in (mine, clone, local)] == ["20-mine.yaml", CLONE_DROP_IN, LOCAL_DROP_IN]
    assert (clone.written_by, clone.written_at) == ("dfr setup clone", "2026-12-01T05:02:11Z")
    assert (local.written_by, local.written_as) == ("dfr config set", "ssm-user")
    assert clone.keys() == ["target.host", "baseline.cutover_at"]               # the file's order
    assert local.keys() == ["mapping.include_schemas", "observability"]         # a list, an empty mapping: one key
    assert mine.keys() == ["concurrency.workers"]
    assert [layer.tool_written for layer in (mine, clone, local)] == [False, True, True]
    assert drop_in_layers(tmp_path / "other.yaml") == []                         # no other.d: none


def test_a_tool_s_name_without_its_header_is_not_the_tool_s(tmp_path: Path) -> None:
    path = setup_files(tmp_path, clone=f"target:\n  host: {CLONE_HOST}\n",
                       n20_mine=TOOL_HEADER + "concurrency:\n  workers: 3\n")
    mine, clone = drop_in_layers(path)
    assert not clone.tool_written and clone.written_by is None
    assert not mine.tool_written and mine.written_by == "dfr setup clone"      # the header, not the name
    assert not layers.parse_layer(path, path.read_text()).tool_written          # the main file: no drop-in


def test_naming_the_drop_ins_checks_no_permissions(tmp_path: Path) -> None:
    """Naming is no load: a file others can change is still named (load_layers refuses it)."""
    path = setup_files(tmp_path, local=TOOL_HEADER + "concurrency:\n  workers: 3\n")
    (tmp_path / "config.d" / LOCAL_DROP_IN).chmod(0o666)
    (tmp_path / "config.d").chmod(0o777)
    [local] = drop_in_layers(path)
    assert local.keys() == ["concurrency.workers"]
    with pytest.raises(ConfigError, match="can be changed by"):
        load_layers(path, environ={})
    (tmp_path / "config.d" / "10-list.yaml").write_text("- a list\n")
    with pytest.raises(ConfigError, match="10-list.yaml") as caught:     # no mapping: as loading says
        drop_in_layers(path)
    assert "permission" not in caught.value.what and "changed by" not in caught.value.what


# --------------------------------------------------------------------------- refusals

def test_a_name_from_50_up_belongs_to_the_tool(tmp_path: Path) -> None:
    path = setup_files(tmp_path, n60_mine="concurrency:\n  workers: 3\n")
    with pytest.raises(ConfigError) as caught:
        load_layers(path, environ={})
    directory = tmp_path / "config.d"
    assert caught.value.what == "config.d/60-mine.yaml: names from 50 up belong to the tool; rename it below 50"
    assert caught.value.exit_code == ExitCode.CONFIG_ERROR
    assert [c.text for c in caught.value.commands] == [f"sudo mv {directory}/60-mine.yaml {directory}/20-mine.yaml"]
    assert problems(caught.value.commands) == []
    (directory / "60-mine.yaml").rename(directory / "local.yaml")      # sorts after the digits: after 90-local too
    with pytest.raises(ConfigError, match="names from 50 up belong to the tool") as caught:
        load_layers(path, environ={})
    assert caught.value.commands[0].text.endswith("/config.d/20-local.yaml")
    _file(directory / "20-local.yaml", "lease:\n  ttl_seconds: 45\n")      # the rename never writes over one
    with pytest.raises(ConfigError, match="names from 50 up belong to the tool") as caught:
        load_layers(path, environ={})
    assert caught.value.commands[0].text == f"sudo mv {directory}/local.yaml {directory}/21-local.yaml"
    (directory / "20-local.yaml").unlink()
    (directory / "local.yaml").rename(directory / "49-mine.yaml")
    assert load_layers(path, environ={}).config.concurrency.workers == 3


@pytest.mark.parametrize(("mode", "said"), [(0o660, "its group"), (0o646, "every user on this host")])
def test_a_drop_in_others_can_change_is_refused(tmp_path: Path, mode: int, said: str) -> None:
    path = setup_files(tmp_path, local="concurrency:\n  workers: 3\n")
    local = tmp_path / "config.d" / LOCAL_DROP_IN
    local.chmod(mode)
    with pytest.raises(ConfigError) as caught:
        load_layers(path, environ={})
    assert caught.value.what == f"configuration file {local} can be changed by {said}"
    assert caught.value.action == "give it owner root, group dfr and mode 0640"
    assert [c.text for c in caught.value.commands] == [f"sudo chown root:dfr {local}", f"sudo chmod 0640 {local}"]
    assert problems(caught.value.commands) == []
    assert load_layers(path, environ={}, check_permissions=False).config.concurrency.workers == 3


def test_a_drop_in_directory_others_can_change_is_refused(tmp_path: Path) -> None:
    path = setup_files(tmp_path, local="concurrency:\n  workers: 3\n")
    directory = tmp_path / "config.d"
    directory.chmod(0o770)
    with pytest.raises(ConfigError) as caught:
        load_layers(path, environ={})
    assert caught.value.what == f"configuration directory {directory} can be changed by its group"
    assert [c.text for c in caught.value.commands] == [f"sudo chown root:dfr {directory}",
                                                       f"sudo chmod 0750 {directory}"]


def test_a_drop_in_of_another_user_is_refused(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = setup_files(tmp_path, local="concurrency:\n  workers: 3\n")
    owner = path.stat().st_uid
    real = os.stat
    local = tmp_path / "config.d" / LOCAL_DROP_IN

    class Other:
        def __init__(self, info: os.stat_result) -> None:
            self._info = info

        def __getattr__(self, name: str) -> Any:
            return owner + 4242 if name == "st_uid" else getattr(self._info, name)

    def lstat(self: Path) -> Any:
        info = real(self, follow_symlinks=False)
        return Other(info) if self == local else info

    monkeypatch.setattr(Path, "lstat", lstat)
    with pytest.raises(ConfigError, match=f"configuration file {local} belongs to another user"):
        load_layers(path, environ={})


def test_a_symlinked_drop_in_is_refused(tmp_path: Path) -> None:
    elsewhere = _file(tmp_path / "elsewhere.yaml", "concurrency:\n  workers: 3\n")
    path = setup_files(tmp_path, local="concurrency:\n  workers: 2\n")
    (tmp_path / "config.d" / "20-mine.yaml").symlink_to(elsewhere)
    with pytest.raises(ConfigError, match="20-mine.yaml is a symbolic link"):
        load_layers(path, environ={})
    (tmp_path / "config.d" / "20-mine.yaml").unlink()
    (tmp_path / "other.d").mkdir(mode=0o750)
    other = setup_files(tmp_path, name="other.yaml")
    (tmp_path / "other.d").rmdir()
    (tmp_path / "other.d").symlink_to(tmp_path / "config.d")
    with pytest.raises(ConfigError, match="other.d is a symbolic link"):
        load_layers(other, environ={})


def test_as_root_a_file_dfr_cannot_read_is_refused(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Root reads anything: it checks the mode bits against the user and group dfr instead, so that
    root never passes (or writes) a file run cannot read (OP2)."""
    path = setup_files(tmp_path, local="concurrency:\n  workers: 3\n")
    local = tmp_path / "config.d" / LOCAL_DROP_IN
    info = local.stat()
    dfr_uid, dfr_gid = info.st_uid + 4242, info.st_gid + 4242       # neither the owner nor the group
    monkeypatch.setattr(layers, "_service_ids", lambda: (dfr_uid, frozenset({dfr_gid})))
    local.chmod(0o600)
    path.chmod(0o604)                                                # others may read: dfr too
    tmp_path.joinpath("config.d").chmod(0o755)
    with pytest.raises(ConfigError) as caught:
        load_layers(path, environ={})
    assert caught.value.what == f"{local} is not readable by the service user dfr"
    assert [c.text for c in caught.value.commands] == [f"sudo chown root:dfr {local}", f"sudo chmod 0640 {local}"]
    monkeypatch.setattr(layers, "_service_ids", lambda: (dfr_uid, frozenset({info.st_gid})))   # dfr in the group
    local.chmod(0o640)
    path.chmod(0o640)
    tmp_path.joinpath("config.d").chmod(0o750)
    assert load_layers(path, environ={}).config.concurrency.workers == 3
    tmp_path.joinpath("config.d").chmod(0o700)
    with pytest.raises(ConfigError, match="config.d is not readable by the service user dfr") as caught:
        load_layers(path, environ={})
    assert caught.value.commands[1].text.startswith("sudo chmod 0750 ")


@pytest.mark.skipif(hasattr(os, "geteuid") and os.geteuid() == 0, reason="root reads any file")
def test_as_dfr_a_file_it_cannot_read_says_so(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = setup_files(tmp_path, local="concurrency:\n  workers: 3\n")
    local = tmp_path / "config.d" / LOCAL_DROP_IN
    local.chmod(0o000)
    try:
        monkeypatch.setattr(layers, "_user", lambda: "dfr")
        with pytest.raises(ConfigError) as caught:
            load_layers(path, environ={})
        assert caught.value.what == f"{local} is not readable by the service user dfr"
        assert caught.value.commands[0].text == f"sudo chown root:dfr {local}"
        monkeypatch.setattr(layers, "_user", lambda: "ssm-user")
        with pytest.raises(ConfigError, match=f"cannot read configuration file {local}") as other:
            load_layers(path, environ={})
        # E17 (the 2026-12-07 output review): permission denied with its next step, never a bare why.
        assert other.value.what.endswith(": permission denied") and other.value.why is None
        assert other.value.action == "give your user read access to it, or run the command as its owner"
    finally:
        local.chmod(0o640)


def test_the_service_s_file_another_user_cannot_read_names_the_wrapper(monkeypatch: pytest.MonkeyPatch) -> None:
    """E17: the service's files are root:dfr 0640; run without the wrapper as another user, the
    next step is the wrapper, which reads them as dfr."""
    from dsql_fallback_replicator.runnable import HOST_CONFIG

    monkeypatch.setattr(layers, "_user", lambda: "ssm-user")
    refused = layers._cannot_read(Path(HOST_CONFIG), PermissionError(13, "Permission denied"))
    assert refused.what == f"cannot read configuration file {HOST_CONFIG}: permission denied"
    assert refused.action == ("it is readable by the service user only: run commands through the dfr wrapper, "
                              "which reads it as dfr")
    assert [c.text for c in refused.commands] == ["dfr status"]
    other = layers._cannot_read(Path(HOST_CONFIG), IsADirectoryError(21, "Is a directory"))
    assert other.why == "is a directory" and other.action is None


def test_a_key_given_twice_in_a_drop_in_is_refused_and_two_files_may_set_one(tmp_path: Path) -> None:
    path = setup_files(tmp_path, local="concurrency:\n  workers: 3\n  workers: 4\n")
    local = tmp_path / "config.d" / LOCAL_DROP_IN
    with pytest.raises(ConfigError) as caught:
        load_layers(path, environ={})
    assert caught.value.what == f"configuration file {local} gives a key more than once"
    assert caught.value.why == "concurrency.workers appears twice (lines 2 and 3)"
    _file(local, "concurrency:\n  workers: 4\n")
    _file(tmp_path / "config.d" / "20-mine.yaml", "concurrency:\n  workers: 3\n")
    assert load_layers(path, environ={}).config.concurrency.workers == 4


# --------------------------------------------------------------------------- errors name the files and lines

def test_an_invalid_value_names_the_drop_in_and_its_line(tmp_path: Path) -> None:
    path = setup_files(tmp_path, clone=TOOL_HEADER + "target:\n  host: app.cluster-ro-c1a2b3.ap-northeast-2.rds"
                                                     ".amazonaws.com\n",
                       local="mapping:\n  exclude_tabels: []\n")
    with pytest.raises(ConfigInvalid) as caught:
        load_layers(path, environ={})
    error = caught.value
    assert error.what == ("the configuration (config.yaml + config.d/50-clone.yaml + config.d/90-local.yaml) is "
                          "invalid: 2 problems")
    assert error.exit_code == ExitCode.CONFIG_ERROR and error.kind == "config"
    why = (error.why or "").splitlines()
    assert why[0].startswith("target.host: ") and "reader endpoint" in why[0]
    assert why[0].endswith(" (config.d/50-clone.yaml line 5)")
    assert why[1] == "mapping.exclude_tabels: unknown key; did you mean mapping.exclude_tables? " \
                     "(config.d/90-local.yaml line 2)"
    assert [p.dotted for p in error.problems] == ["target.host", "mapping.exclude_tabels"]
    assert error.problems[1].message == "unknown key; did you mean mapping.exclude_tables?"
    assert [o.label(path.parent) for o in error.problems[0].origins] == ["config.d/50-clone.yaml:5"]
    # E9: dfr config shows each problem with its line; the program with another file than the service's.
    from dsql_fallback_replicator.runnable import program_command

    assert error.commands == (program_command(str(path), "config"),)
    assert error.action == "see each problem with its line and the edit that fixes it"


def test_without_drop_ins_the_errors_read_as_before(tmp_path: Path) -> None:
    main = copy.deepcopy(_MINIMAL)
    main["baseline"] = {"start": "at-timestamp", "cutover_at": "2026-11-01T09:00:00"}
    path = setup_files(tmp_path, main)
    with pytest.raises(ConfigInvalid) as caught:
        load_layers(path, environ={})
    assert caught.value.what == f"the configuration in {path} is invalid: 1 problem"
    assert caught.value.why == ("baseline.cutover_at: 2026-11-01T09:00:00 has no timezone: add one, e.g. "
                                "2026-12-03 04:59 UTC")
    assert caught.value.problems[0].origins[0].line == _line_of(path, "cutover_at")
    with pytest.raises(ConfigInvalid) as caught:
        load_layers(path, environ={}, overrides=["concurrency.workers=2"])
    assert caught.value.what == f"the configuration ({path} plus overrides) is invalid: 1 problem"


def test_an_override_error_still_names_the_override(tmp_path: Path) -> None:
    path = setup_files(tmp_path, local="concurrency:\n  workers: 3\n")
    with pytest.raises(ConfigInvalid) as caught:
        load_layers(path, environ={"DFR__CONCURRENCY__WORKERS": "many"})
    assert caught.value.what == ("the configuration (config.yaml + config.d/90-local.yaml plus overrides) is invalid: "
                                 "1 problem")
    why = (caught.value.why or "").splitlines()
    assert why[0].endswith("(set by environment variable DFR__CONCURRENCY__WORKERS)")
    # The advice that reads the lines follows them (the why is --verbose's since the 2026-12-18
    # skeleton); next: stays dfr config's, for every problem.
    assert why[1:] == ['where a line says "set by", fix it there, not in the file']
    assert caught.value.action == "see each problem with its line and the edit that fixes it"
    assert caught.value.problems[0].origins == (Origin("environment", name="DFR__CONCURRENCY__WORKERS"),)


# --------------------------------------------------------------------------- a candidate (config check FILE)

def test_a_candidate_is_parsed_with_the_installed_drop_ins_and_never_writers_checked(tmp_path: Path) -> None:
    path = setup_files(tmp_path, clone=f"target:\n  host: {CLONE_HOST}\n")
    path.chmod(0o666)                      # the installed file is not read: the candidate takes its place
    label = Path("/home/ssm-user/config.yaml")
    candidate = yaml.safe_dump({**copy.deepcopy(_MINIMAL), "concurrency": {"workers": 6}})
    loaded = load_layers(path, environ={}, main_text=candidate, main_label=label)
    assert loaded.path == label and loaded.config.concurrency.workers == 6
    assert loaded.config.target.host == CLONE_HOST
    assert loaded.label() == "/home/ssm-user/config.yaml + config.d/50-clone.yaml"
    assert loaded.origin("concurrency.workers").file == label
    with pytest.raises(ConfigInvalid) as caught:
        load_layers(path, environ={}, main_text="source: {}\n", main_label=label)
    assert caught.value.what == ("the configuration (/home/ssm-user/config.yaml + config.d/50-clone.yaml) is invalid: "
                                 "4 problems")
    with pytest.raises(ConfigError, match="/home/ssm-user/config.yaml is not valid YAML"):
        load_layers(path, environ={}, main_text="source: [\n", main_label=label)
    (tmp_path / "config.d" / CLONE_DROP_IN).chmod(0o666)            # the drop-ins are still checked
    with pytest.raises(ConfigError, match="50-clone.yaml can be changed by every user"):
        load_layers(path, environ={}, main_text=candidate, main_label=label)


def test_a_missing_main_file_says_how_to_write_it(tmp_path: Path) -> None:
    missing = tmp_path / "config.yaml"
    with pytest.raises(ConfigError, match="does not exist") as caught:
        load_layers(missing, environ={})
    # S16: configure writes it where it was looked for: the program with the file for another one.
    texts = [c.text for c in caught.value.commands]
    assert texts == [f"/opt/dsql-fallback-replicator/bin/dsql-fallback-replicator {missing} configure"]
    # It writes the file after the last answer (decision 2 of 2026-12-18): no promise that it asks.
    assert caught.value.action == "check the path, or write it from a few questions"
    assert problems(caught.value.commands) == []
    # The service's file: dfr configure (the wrapper runs it as root).
    from dsql_fallback_replicator.config.layers import write_commands
    from dsql_fallback_replicator.config.loader import write_hint
    from dsql_fallback_replicator.runnable import HOST_CONFIG

    assert [c.text for c in write_commands(HOST_CONFIG)] == ["dfr configure"]
    assert write_hint(HOST_CONFIG) == ("To write it from a few questions: dfr configure. Every setting, "
                                       "explained: dfr configure --example.")
