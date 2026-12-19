# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""S45's configuration key and step 3's sweep: ``rollback.dry_run_reminder_days``, the old
``rollback.drill_reminder_days`` still loading as it (from a file, a drop-in, a ``DFR__`` variable
or a ``--set``), the example configuration, the e2e kit's host commands, and the swept modules'
printed commands without a D108 tolerance line."""

from __future__ import annotations

import copy
import io
import os
from pathlib import Path
from typing import Any, Optional

import pytest
import yaml

from dsql_fallback_replicator.apply import applier, replication
from dsql_fallback_replicator.cli import config_cmd
from dsql_fallback_replicator.config import write
from dsql_fallback_replicator.config.layers import LOCAL_DROP_IN, drop_in_dir, load_layers
from dsql_fallback_replicator.config.model import ReplicatorConfig, RollbackConfig
from dsql_fallback_replicator.errors import ConfigError

from .conftest import _MINIMAL
from .runnable_checks import DATA, problems

ROOT = Path(__file__).resolve().parents[2]
# The e2e kit is not in the public repository; the tests that read it run only where it is.
E2E = ROOT / "bench" / "e2e" / "provision.py"
NEW, OLD = "dry_run_reminder_days", "drill_reminder_days"


def _main(tmp_path: Path, rollback: Optional[dict[str, Any]] = None) -> Path:
    data = copy.deepcopy(_MINIMAL)
    data["observability"] = {"activity_log": None}
    if rollback is not None:
        data["rollback"] = rollback
    path = tmp_path / "config.yaml"
    path.write_text(yaml.safe_dump(data, sort_keys=False), encoding="utf-8")
    path.chmod(0o640)
    return path


def _drop_in(main: Path, name: str, text: str) -> Path:
    directory = drop_in_dir(main)
    directory.mkdir(mode=0o750, exist_ok=True)
    directory.chmod(0o750)
    path = directory / name
    path.write_text(text, encoding="utf-8")
    path.chmod(0o640)
    return path


def _line_of(path: Path, needle: str) -> int:
    return next(n for n, line in enumerate(path.read_text().splitlines(), 1) if needle in line)


# --------------------------------------------------------------------------- the key

def test_the_key_is_dry_run_reminder_days_and_says_what_it_does() -> None:
    fields = RollbackConfig.model_fields
    assert NEW in fields and OLD not in fields and RollbackConfig().dry_run_reminder_days == 30
    assert fields[NEW].description == ("status adds the note dry_run_overdue when the last rollback --dry-run is "
                                       "older than this.")
    assert not hasattr(RollbackConfig(), OLD)


def test_the_model_takes_the_old_name_too() -> None:
    data = copy.deepcopy(_MINIMAL)
    data["rollback"] = {OLD: 14}
    assert ReplicatorConfig.model_validate(data).rollback.dry_run_reminder_days == 14
    assert RollbackConfig.model_validate({NEW: 9}).dry_run_reminder_days == 9
    assert "dry_run_reminder_days" in RollbackConfig(dry_run_reminder_days=9).model_dump()
    assert OLD not in RollbackConfig(dry_run_reminder_days=9).model_dump()


def test_the_old_key_in_config_yaml_loads_as_the_new_one_with_its_line(tmp_path: Path) -> None:
    main = _main(tmp_path, {OLD: 14})
    loaded = load_layers(main)
    assert loaded.config.rollback.dry_run_reminder_days == 14
    origin = loaded.origin(f"rollback.{NEW}")
    assert origin.kind == "file" and origin.file == main and origin.line == _line_of(main, OLD)
    assert loaded.layers[0].data["rollback"] == {NEW: 14}
    assert (f"rollback.{NEW}", 14, origin) in loaded.values(changed_only=True)
    assert not [key for key, _, _ in loaded.values() if OLD in key]


def test_the_old_key_in_a_drop_in_loads_and_replaces_the_main_files_value(tmp_path: Path) -> None:
    main = _main(tmp_path, {NEW: 20})
    drop_in = _drop_in(main, "20-mine.yaml", f"rollback:\n  {OLD}: 14\n")
    loaded = load_layers(main)
    assert loaded.config.rollback.dry_run_reminder_days == 14
    assert loaded.origin(f"rollback.{NEW}").file == drop_in
    replaced = loaded.replaced()
    assert [(r.dotted, r.value, r.effective) for r in replaced] == [(f"rollback.{NEW}", 20, 14)]
    # And the other way round: the new name in a later layer replaces the old one of config.yaml.
    main = _main(tmp_path, {OLD: 14})
    _drop_in(main, "20-mine.yaml", f"rollback:\n  {NEW}: 21\n")
    assert load_layers(main).config.rollback.dry_run_reminder_days == 21


@pytest.mark.parametrize("given", ["set", "environment"])
def test_the_old_key_given_by_set_or_the_environment_loads(tmp_path: Path, given: str) -> None:
    main = _main(tmp_path, {NEW: 20})
    if given == "set":
        loaded = load_layers(main, environ={}, overrides=[f"rollback.{OLD}=14"])
        assert loaded.origin(f"rollback.{NEW}").name == f"--set rollback.{OLD}"
    else:
        loaded = load_layers(main, environ={"DFR__ROLLBACK__DRILL_REMINDER_DAYS": "14"})
        assert loaded.origin(f"rollback.{NEW}").name == "DFR__ROLLBACK__DRILL_REMINDER_DAYS"
    assert loaded.config.rollback.dry_run_reminder_days == 14


def test_the_old_key_is_checked_like_the_new_one(tmp_path: Path) -> None:
    main = _main(tmp_path, {OLD: 0})
    with pytest.raises(ConfigError) as caught:
        load_layers(main)
    said = f"{caught.value.what}\n{caught.value.why}"
    assert f"\nrollback.{NEW}: Input should be greater than or equal to 1" in said and OLD not in said, said


def test_a_file_that_gives_both_names_is_refused(tmp_path: Path) -> None:
    main = _main(tmp_path, {OLD: 14, NEW: 20})
    with pytest.raises(ConfigError) as caught:
        load_layers(main)
    assert caught.value.what == f"configuration file {main} gives rollback.{NEW} twice"
    assert caught.value.why == f"as rollback.{NEW} and as its old name rollback.{OLD}"
    assert caught.value.action == f"keep rollback.{NEW} and delete rollback.{OLD}"


def _both(old_at: str, new_at: str, value: int, used: str) -> str:
    return (f"rollback.{OLD} is the old name of rollback.{NEW}, and both are given (the old at {old_at}, the new at "
            f"{new_at}): the value used is {value}, from {used}; keep only the new name")


def test_both_names_from_two_files_say_which_value_is_used(tmp_path: Path) -> None:
    """A later file wins as the layers merge, either way round; the warning says so."""
    main = _main(tmp_path, {OLD: 14})
    drop_in = _drop_in(main, "20-mine.yaml", f"rollback:\n  {NEW}: 21\n")
    loaded = load_layers(main, environ={})
    assert loaded.config.rollback.dry_run_reminder_days == 21
    old_at, new_at = f"config.yaml:{_line_of(main, OLD)}", "config.d/20-mine.yaml:2"
    assert loaded.config.warnings() == [_both(old_at, new_at, 21, new_at)]
    main = _main(tmp_path, {NEW: 20})
    drop_in.write_text(f"rollback:\n  {OLD}: 14\n")
    new_at, old_at = f"config.yaml:{_line_of(main, NEW)}", "config.d/20-mine.yaml:2"
    assert load_layers(main, environ={}).config.warnings() == [_both(old_at, new_at, 14, old_at)]


@pytest.mark.parametrize("given", ["environment", "set", "file and set"])
def test_both_names_from_variables_or_set_say_which_value_is_used(tmp_path: Path, given: str) -> None:
    main = _main(tmp_path, {OLD: 14} if given == "file and set" else None)
    old_var, new_var = "DFR__ROLLBACK__DRILL_REMINDER_DAYS", "DFR__ROLLBACK__DRY_RUN_REMINDER_DAYS"
    if given == "environment":
        loaded = load_layers(main, environ={old_var: "14", new_var: "9"})
        expected = _both(old_var, new_var, 9, new_var)
    elif given == "set":
        loaded = load_layers(main, environ={}, overrides=[f"rollback.{NEW}=9", f"rollback.{OLD}=3"])
        expected = _both(f"--set rollback.{OLD}", f"--set rollback.{NEW}", 3, f"--set rollback.{OLD}")
    else:
        loaded = load_layers(main, environ={}, overrides=[f"rollback.{NEW}=9"])
        expected = _both(f"config.yaml:{_line_of(main, OLD)}", f"--set rollback.{NEW}", 9, f"--set rollback.{NEW}")
    assert loaded.config.warnings() == [expected]
    assert loaded.config.rollback.dry_run_reminder_days == int(expected.split("the value used is ")[1].split(",")[0])


def test_one_name_in_several_places_is_no_warning(tmp_path: Path) -> None:
    main = _main(tmp_path, {OLD: 14})
    drop_in = _drop_in(main, "20-mine.yaml", f"rollback:\n  {OLD}: 21\n")
    loaded = load_layers(main, environ={"DFR__ROLLBACK__DRILL_REMINDER_DAYS": "9"})
    assert loaded.config.rollback.dry_run_reminder_days == 9 and loaded.config.warnings() == []
    drop_in.unlink()
    main = _main(tmp_path, {NEW: 14})
    assert load_layers(main, environ={}, overrides=[f"rollback.{NEW}=9"]).config.warnings() == []


def test_dfr_config_names_the_old_key_given_with_the_new_one(tmp_path: Path) -> None:
    """The warning is an item of dfr config's default screen, labelled with the old key."""
    main = _main(tmp_path, {OLD: 14})
    _drop_in(main, "20-mine.yaml", f"rollback:\n  {NEW}: 21\n")
    out = io.StringIO()
    code = config_cmd.run_config("view", config_path=str(main), file=None, label=None, keys=[], assignments=[],
                                 changed=False, as_json=False, by=None, environ={}, out=out, err=io.StringIO(),
                                 stdin=io.StringIO())
    screen = out.getvalue()
    assert code == 0, screen
    # One row a look (the 2026-12-18 redesign): the old key, and the new by its last part when the
    # whole would not fit; the value used is the record's and --verbose's.
    assert f"  ! rollback.{OLD} is the old name of {NEW}\n" in screen, screen
    assert all(len(line) <= 76 for line in screen.splitlines() if len(line.split()) > 1), screen
    out = io.StringIO()
    config_cmd.run_config("view", config_path=str(main), file=None, label=None, keys=[], assignments=[],
                          changed=False, as_json=False, by=None, environ={}, out=out, err=io.StringIO(),
                          stdin=io.StringIO(), verbose=True)
    assert f"rollback.{OLD}" in out.getvalue() and "the value used is 21" in " ".join(out.getvalue().split())


def test_dfr_config_verbose_shows_the_new_name(tmp_path: Path) -> None:
    main = _main(tmp_path, {OLD: 14})
    out = io.StringIO()
    code = config_cmd.run_config("view", config_path=str(main), file=None, label=None, keys=[], assignments=[],
                                 changed=False, as_json=False, by=None, environ={}, out=out, err=io.StringIO(),
                                 stdin=io.StringIO(), verbose=True)
    screen = out.getvalue()
    assert code == 0, screen
    assert f"  rollback.{NEW} = 14   (config.yaml:{_line_of(main, OLD)})\n" in screen
    assert OLD not in screen


def test_a_tool_drop_in_with_the_old_key_is_read_under_the_new_name(tmp_path: Path) -> None:
    """90-local.yaml as an earlier dfr config set wrote it: the layer holds the new name, so what
    the tool writes back into it names the new key."""
    main = _main(tmp_path)
    _drop_in(main, LOCAL_DROP_IN, f"rollback:\n  {OLD}: 14\n")
    loaded = load_layers(main)
    layer = loaded.layer(LOCAL_DROP_IN)
    assert layer is not None and layer.data == {"rollback": {NEW: 14}}
    assert loaded.config.rollback.dry_run_reminder_days == 14


@pytest.mark.parametrize("assignment", [f"rollback.{NEW}=9", "concurrency.workers=3"])
def test_dfr_config_set_rewrites_an_old_key_under_its_new_name(tmp_path: Path, assignment: str) -> None:
    """A write into a 90-local.yaml with the old key (the key itself, or another one beside it)
    leaves a file that names only the new key and loads again: never both names, which the next
    load would refuse."""
    main = _main(tmp_path)
    local = _drop_in(main, LOCAL_DROP_IN, f"rollback:\n  {OLD}: 14\n")
    result = write.write(load_layers(main, environ={}), drop_in=LOCAL_DROP_IN,
                         edits=write.parse_assignments([assignment]), written_by="dfr config set", user=None,
                         owner=(os.getuid(), os.getgid()))
    assert result.written and OLD not in local.read_text()
    expected = 9 if NEW in assignment else 14
    assert yaml.safe_load(local.read_text())["rollback"] == {NEW: expected}
    assert load_layers(main, environ={}).config.rollback.dry_run_reminder_days == expected
    assert [change.dotted for change in result.changes] == [assignment.split("=", 1)[0]]


# --------------------------------------------------------------------------- the files

def test_the_example_configuration_names_the_new_key() -> None:
    text = (ROOT / "examples" / "config.yaml").read_text()
    assert f"  {NEW}: 30\n" in text and "dry_run_overdue" in text and "rollback --dry-run" in text
    assert "drill" not in text


@pytest.mark.skipif(not E2E.is_file(), reason="the e2e kit is not part of the public release")
def test_the_e2e_kit_names_no_drill_and_confirms_its_host_commands() -> None:
    # Read from disk, not with git grep: the kit is not tracked in the public repository.
    found = [str(path.relative_to(ROOT)) for path in (ROOT / "bench").rglob("*")
             if path.is_file() and not {"__pycache__", ".state"} & set(path.parts) and path.name != "e2e.env"
             and "drill" in path.read_text(errors="ignore")]
    assert found == [], found
    provision = E2E.read_text()
    assert "dfr init --confirm-migration-complete --yes " in provision and "dfr start --yes " in provision
    assert "systemctl enable --now" not in provision          # dfr start enables and starts the unit
    # dfr start drives systemctl as root: the kit installs the operators' wrapper, which does that.
    assert 'install -m 0755 "$B/dfr" /usr/local/bin/dfr' in provision and 'REPO / "deploy" / "dfr"' in provision


# --------------------------------------------------------------------------- the swept modules

SWEPT = ("apply/applier.py", "apply/replication.py", "apply/errors.py", "sentinel.py", "snapshot/snapshot.py",
         "target/credentials.py", "cli/run_cmd.py", "config/model.py", "config/layers.py")


def test_the_swept_modules_need_no_d108_tolerance() -> None:
    for module in SWEPT:
        assert not (DATA / (module.removesuffix(".py").replace("/", ".") + ".txt")).exists(), module


def test_the_dead_letter_remedies_ask_in_a_terminal() -> None:
    for commands in (applier.DLQ_THRESHOLD_COMMANDS, replication.DLQ_AT_START_COMMANDS):
        assert [c.text for c in commands] == ["dfr admin dlq", "dfr admin dlq replay --all", "dfr start"]
        assert problems(commands, tolerate=()) == []
