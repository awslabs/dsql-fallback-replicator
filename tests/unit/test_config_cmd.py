# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""dfr config (check and show in one, S18) and dfr config set (S17, §7.2; D11, D24, D33, D34)."""

from __future__ import annotations

import copy
import io
import json
import os
import re
import shutil
import tempfile
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any, Optional

import pytest
import yaml

from dsql_fallback_replicator import activity
from dsql_fallback_replicator.cli import config_cmd
from dsql_fallback_replicator.cli.main import main
from dsql_fallback_replicator.cli.output import copy_marker
from dsql_fallback_replicator.cli.prompt import Gate
from dsql_fallback_replicator.config import write as config_write
from dsql_fallback_replicator.config.layers import load_layers
from dsql_fallback_replicator.errors import ConfigError, ReplicatorError
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.runnable import HOST_CONFIG, Command

from .conftest import _MINIMAL
from .runnable_checks import problems, rendered_problems

CLONE_HOST = "app-fallback.cluster-c1a2b3.ap-northeast-2.rds.amazonaws.com"
ETC = "/etc/dsql-fallback-replicator"
CLONE_HEADER = ("# dsql-fallback-replicator: written by dfr setup clone on 2026-12-01T05:02:11Z through Session "
                "Manager.\n# The tool rewrites this file whole: do not edit it. To change a value: dfr config set "
                "KEY=VALUE;\n# dfr config KEY shows which file sets it.\n")
TITLE = f"dfr 0.1.0 config: {ETC}/config.yaml\n"                 # one line (V2-09)
# The view's one next: when nothing needs a look (G03-config-ok): bare dfr for the service's
# configuration. No More line since the 2026-12-18 redesign: --verbose and the record hold the values.
LEFT = "\nnext: [host] see what is left to do:\n    dfr\n"


def _left(path: Path) -> str:
    """The view's next: for a file other than the service's (a test's): bare dfr for that file,
    as the screen names it (``_screen``'s directory)."""
    from dsql_fallback_replicator.cli.output import next_block
    from dsql_fallback_replicator.host_state import alone

    return _screen("\n" + "\n".join(next_block("see what is left to do", alone(str(path)))) + "\n", path.parent)
# The copy markers around a block of 2 or more command lines at indent 4 (R-A of the 2026-12-08
# output batch), each with its newline.
TO = copy_marker(None, indent=2) + "\n"


def _from(lines: int) -> str:
    return copy_marker(lines, indent=2) + "\n"


@pytest.fixture
def tmp_path() -> Iterator[Path]:
    """A directory whose path is as long as the service's (/etc/dsql-fallback-replicator), so that
    the screens wrap as they do on the host and the goldens can name that one."""
    root = Path(tempfile.mkdtemp(prefix="dfr-config-test-", dir="/tmp"))
    assert len(str(root)) == len(ETC)
    try:
        yield root
    finally:
        shutil.rmtree(root)


@pytest.fixture(autouse=True)
def _quiet(monkeypatch: pytest.MonkeyPatch) -> None:
    """No systemd, no target and no activity log here: each test says what it needs."""
    monkeypatch.setattr(config_cmd, "unit_phase", lambda: "never")
    monkeypatch.setattr(config_cmd, "replication_started", lambda cfg, environ, **kw: None)
    monkeypatch.setattr(config_cmd, "stream_created", lambda cfg, **kw: None)         # never AWS
    monkeypatch.setattr(config_cmd, "_is_root", lambda: True)
    monkeypatch.delenv("DFR_ENV_FILE", raising=False)
    activity.configure(None, False)


def _installed(tmp_path: Path, extra: Optional[dict[str, Any]] = None, *, clone: bool = False) -> Path:
    data = copy.deepcopy(_MINIMAL)
    data["observability"] = {"activity_log": None}
    for section, values in (extra or {}).items():
        data.setdefault(section, {}).update(values)
    path = tmp_path / "config.yaml"
    path.write_text(yaml.safe_dump(data, sort_keys=False), encoding="utf-8")
    path.chmod(0o640)
    if clone:
        directory = tmp_path / "config.d"
        directory.mkdir(mode=0o750, exist_ok=True)
        drop_in = directory / "50-clone.yaml"
        drop_in.write_text(CLONE_HEADER + f"target:\n  host: {CLONE_HOST}\n", encoding="utf-8")
        drop_in.chmod(0o640)
    return path


def _screen(text: str, tmp_path: Path) -> str:
    return text.replace(str(tmp_path), ETC)


def _view(path: Path, *words: str, keys: tuple[str, ...] = (), changed: bool = False, stdin: str = "",
          environ: Optional[dict[str, str]] = None, file: Optional[str] = None,
          label: Optional[str] = None) -> tuple[int, str]:
    out = io.StringIO()
    code = config_cmd.run_config("view", config_path=str(path), file=file, label=label, keys=list(keys),
                                 assignments=[], changed=changed, as_json="--json" in words, by=None,
                                 environ=environ or {}, out=out, err=io.StringIO(), stdin=io.StringIO(stdin),
                                 verbose="--verbose" in words)
    return code, out.getvalue()


_check = _view


class Terminal(io.StringIO):
    def isatty(self) -> bool:
        return True


def _set(path: Path, *assignments: str, by: Optional[str] = None, environ: Optional[dict[str, str]] = None,
         gate: Optional[Gate] = None, if_set: bool = False,
         stream: Optional[Any] = None) -> tuple[int, str]:
    """``dfr config set`` with ``--yes`` (the gate goes) unless a gate is given. ``stream``: when the
    Kinesis stream was created (default: not known; a test never asks AWS)."""
    out = io.StringIO()
    code = config_cmd.run_config("set", config_path=str(path), file=None, label=None, keys=[],
                                 assignments=list(assignments), changed=False, as_json=False, by=by,
                                 environ=environ or {}, out=out, err=io.StringIO(), stdin=io.StringIO(),
                                 gate=gate or Gate("go"), if_set=if_set, stream=stream or (lambda cfg: None))
    return code, out.getvalue()


def _commands_run(text: str) -> None:
    """D108: every command line of the screen runs as printed (R4, R5, 76 columns)."""
    assert rendered_problems(text, strict_width=True) == [], text


# --------------------------------------------------------------------------- dfr config: the report

def test_the_default_screen_is_the_verdict_and_the_next_step(tmp_path: Path) -> None:
    """G03-config-ok: line 1 names the files only (who wrote each, and when, are the record's), then
    bare dfr's next: (the guide's P3-3: what is left to do); no More line."""
    path = _installed(tmp_path, clone=True)
    code, text = _view(path)
    assert code == 0
    assert _screen(text, tmp_path) == TITLE + "config OK: config.yaml and 1 drop-in (50-clone.yaml)\n" + _left(path)
    assert "More:" not in text and "written by" not in text
    _commands_run(text)
    # The JSON's verdict keeps its words (--json unchanged).
    document = json.loads(_view(path, "--json")[1])
    assert document["verdict"] == ("config OK: config.yaml and 1 drop-in (config.d/50-clone.yaml, written by dfr "
                                   "setup clone on 2026-12-01 05:02 UTC)")


def test_line_1_never_wraps_the_drop_ins_are_counted_past_76(tmp_path: Path) -> None:
    path = _installed(tmp_path, clone=True)
    for name in ("20-a-rather-long-name-of-the-operator.yaml", "30-another-long-name-for-tuning.yaml"):
        (tmp_path / "config.d" / name).write_text("concurrency: {}\n")
        (tmp_path / "config.d" / name).chmod(0o640)
    code, text = _view(path)
    assert code == 0
    assert _screen(text, tmp_path).splitlines()[1] == "config OK: config.yaml and 3 drop-ins"


def test_the_record_keeps_every_value_the_screen_leaves_out(tmp_path: Path) -> None:
    """Canonical 3: dfr config is no view the record leaves out: it keeps what --verbose prints, the
    items, the facts and every value with its file and line, then the screen's next:."""
    path = _installed(tmp_path, clone=True)
    out = io.StringIO()
    kept: list[str] = []
    tee = activity.Tee(out, kept)
    code = config_cmd.run_config("view", config_path=str(path), file=None, label=None, keys=[], assignments=[],
                                 changed=False, as_json=False, by=None, environ={}, out=tee, err=io.StringIO(),
                                 stdin=io.StringIO(""))
    assert code == 0
    record = _screen("".join(kept), tmp_path)
    assert _screen(out.getvalue(), tmp_path) == TITLE + "config OK: config.yaml and 1 drop-in (50-clone.yaml)\n" + \
        _left(path)
    assert "  files   config.yaml · config.d/50-clone.yaml (written by dfr setup clone\n" in record
    assert "values (each with the file and line that set it):\n" in record
    assert "  mapping.on_infeasible = fail   (default)\n" in record
    assert record.endswith(_left(path))


def test_the_service_s_configuration_has_no_title_by_default(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """R1: the title only with --verbose, or for another configuration than the service's."""
    from dsql_fallback_replicator.cli import report

    path = _installed(tmp_path)
    monkeypatch.setattr(report, "HOST_CONFIG", str(path))
    from dsql_fallback_replicator import host_state

    monkeypatch.setattr(host_state, "HOST_CONFIG", str(path))
    # G03-config-ok, word for word.
    assert _view(path)[1] == "config OK: config.yaml (no drop-ins)\n" + LEFT


def test_verbose_shows_the_items_the_facts_and_every_value_with_its_origin(tmp_path: Path) -> None:
    code, text = _view(_installed(tmp_path, clone=True), "--verbose")
    assert code == 0
    screen = _screen(text, tmp_path)
    assert screen.startswith(
        TITLE +
        "config OK: config.yaml and 1 drop-in (50-clone.yaml)\n"
        "  · clone   target.host (config.yaml:7) is the clone's value from\n"
        "            config.d/50-clone.yaml:5\n"
        "  ✓ values  every value passes the checks the replicator makes as it starts\n"
        "\n"
        "  files   config.yaml · config.d/50-clone.yaml (written by dfr setup clone\n"
        "          on 2026-12-01 05:02 UTC)\n"
        f"  target  {CLONE_HOST}:5432\n"
        "  engine  aurora-postgresql\n"
        "  source  DSQL cluster exampleclusterid0123456789, Kinesis\n"
        "          arn:aws:kinesis:ap-northeast-2:111122223333:stream/dfr-cdc\n"
        "\n"
        "values (each with the file and line that set it):\n"
        "  source.cluster_id = exampleclusterid0123456789   (config.yaml:2)\n")
    assert ("  target.host =\n"
            f"    {CLONE_HOST}\n"
            "      (config.d/50-clone.yaml:5, over config.yaml:7)\n") not in screen  # it fits after the key
    assert (f"  target.host = {CLONE_HOST}\n"
            "      (config.d/50-clone.yaml:5, over config.yaml:7)\n") in screen
    assert "  mapping.on_infeasible = fail   (default)\n" in screen and "More:" not in screen
    assert screen.endswith(_left(path := tmp_path / "config.yaml"))     # the one next:, after the values
    assert all(len(line) <= 76 for line in screen.splitlines()), screen
    assert "  target.database = postgres   (default)\n" in screen


def test_verbose_leaves_out_the_database_a_mysql_target_never_reads(tmp_path: Path) -> None:
    """Retest P12: ``target.database = postgres (default)`` under an aurora-mysql target read as a
    wrong setting; it is not listed. Asked for by its key, and in --json, it stays."""
    path = _installed(tmp_path, extra={"target": {"engine": "aurora-mysql"}})
    code, text = _view(path, "--verbose")
    assert code == 0 and "  target.engine = aurora-mysql   (config.yaml:" in text
    assert "target.database" not in text, text
    assert "  target.database = postgres   (default)" in _view(path, keys=("target.database",))[1]
    values = json.loads(_view(path, "--json")[1])["values"]
    assert {"key": "target.database", "value": "postgres", "origin": "default", "default": True,
            "over": []} in values


def test_a_key_90_local_replaces_needs_a_look_with_the_command_that_takes_it_out(tmp_path: Path) -> None:
    """OP12: an edit of config.yaml there does nothing, so it is shown without --verbose too."""
    path = _installed(tmp_path, {"mapping": {"exclude_tables": ["app.audit", "app.tmp"]}})
    assert _set(path, "mapping.exclude_tables-=app.audit")[0] == 0
    code, text = _view(path)
    assert code == 0
    # One row for the look, its command as the one next: (conventions §2: the rows carry none).
    assert _screen(text, tmp_path) == (
        TITLE +
        "config OK: 1 item needs a look\n"
        "  ! mapping.exclude_tables: config.d/90-local.yaml:5 replaces config.yaml:13\n"
        "\n"
        "next: [host] take mapping.exclude_tables out of 90-local.yaml:\n"
        "    dfr config set mapping.exclude_tables=\n")
    _commands_run(text)
    # --verbose (and the record) keep the item whole, its code and its remedy (V2-06).
    verbose = _screen(_view(path, "--verbose")[1], tmp_path)
    assert ("  ! mapping.exclude_tables\n"
            "                    config.yaml:13 sets [app.audit, app.tmp];\n"
            "                    config.d/90-local.yaml:5 sets [app.tmp] and comes later\n"
            "                    [config_replaced]\n"                       # alone, not with a word (V2-06)
            "                    → to let config.yaml's list apply again, take it out\n"   # → is 2 cells
            "                      of 90-local.yaml:\n"
            "    dfr config set mapping.exclude_tables=\n") in verbose
    document = json.loads(_view(path, "--json")[1])
    [item] = [i for i in document["items"] if i["mark"] == "warn"]
    assert item["code"] == "config_replaced"
    assert item["commands"] == [{"text": "dfr config set mapping.exclude_tables=", "where": "host"}]
    # The key asked for: its look and its value, under the verdict.
    code, text = _view(path, keys=("mapping.exclude_tables",))
    assert _screen(text, tmp_path).startswith(TITLE + "config OK: 1 item needs a look\n  ! mapping.exclude_tables\n")
    assert text.endswith("  mapping.exclude_tables = [app.tmp]\n"
                         "      (config.d/90-local.yaml:5, over config.yaml:13)\n")
    assert "! mapping" not in _view(path, keys=("target.host",))[1]


def test_an_operator_drop_in_or_an_env_file_variable_that_replaces_a_key_names_its_file(tmp_path: Path) -> None:
    path = _installed(tmp_path, {"target": {"port": 5432}, "concurrency": {"workers": 4}})
    directory = tmp_path / "config.d"
    directory.mkdir(mode=0o750)
    (directory / "20-mine.yaml").write_text("target:\n  port: 5433\n")
    (directory / "20-mine.yaml").chmod(0o640)
    env = tmp_path / "env"
    env.write_text("DFR__CONCURRENCY__WORKERS=8\n")
    env.chmod(0o600)
    code, text = _view(path, environ={"DFR_ENV_FILE": str(env)})
    assert code == 0
    # A row each, one line (shorter when the whole would wrap); the first look's edit is the one
    # next: (conventions §2: next: clears the first).
    assert _screen(text, tmp_path) == (
        TITLE +
        "config OK: 2 items need a look\n"
        "  ! target.port: config.d/20-mine.yaml:2 replaces config.yaml:10\n"
        "  ! concurrency.workers: DFR__CONCURRENCY__WORKERS (env file) replaces it\n"
        "\n"
        "next: [host] change it in 20-mine.yaml:\n"
        f"    sudoedit {ETC}/config.d/20-mine.yaml\n")
    _commands_run(text)
    # --verbose has each look whole, with its own edit.
    verbose = _screen(_view(path, "--verbose", environ={"DFR_ENV_FILE": str(env)})[1], tmp_path)
    assert ("  ! concurrency.workers\n"
            "                    config.yaml:14 sets 4; DFR__CONCURRENCY__WORKERS (env\n"
            "                    file) sets 8 and comes later [config_replaced]\n"
            "                    → the variable DFR__CONCURRENCY__WORKERS in\n"
            f"                      {ETC}/env (line 1) replaces\n"
            "                      it; take that line out to let config.yaml's\n"
            "                      value apply:\n"                           # no word alone (V2-03)
            f"    sudoedit {ETC}/env\n") in verbose


def test_a_candidate_on_standard_input_is_checked_with_the_installed_drop_ins(tmp_path: Path) -> None:
    """D33: the wrapper passes FILE on standard input with --label; the next step installs it."""
    path = _installed(tmp_path, clone=True)
    candidate = tmp_path / "home" / "config.yaml"
    candidate.parent.mkdir()
    candidate.write_text(path.read_text())
    code, text = _view(path, file="-", label=str(candidate), stdin=path.read_text())
    assert code == 0
    # Line 1 never wraps: the candidate by its name under the title that names it whole.
    assert _screen(text, tmp_path) == (
        f"dfr 0.1.0 config: {ETC}/home/config.yaml\n"
        "config OK: config.yaml and 1 drop-in (50-clone.yaml) installed\n"
        "\n"
        "next: [host] install it:\n"
        + _from(3) +
        "    sudo install -b -m 0640 -o root -g dfr \\\n"
        f"      {ETC}/home/config.yaml \\\n"
        f"      {ETC}/config.yaml\n" + TO)
    _commands_run(text)


def test_a_candidate_before_the_first_install(tmp_path: Path) -> None:
    service = tmp_path / "config.yaml"                   # not installed yet: no file, no config.d
    text = _installed(tmp_path).read_text()
    (tmp_path / "config.yaml").unlink()
    candidate = tmp_path / "home" / "config.yaml"
    candidate.parent.mkdir()
    code, screen = _view(service, file="-", label="/home/ssm-user/config.yaml", stdin=text)
    assert code == 0
    assert _screen(screen, tmp_path) == (
        "dfr 0.1.0 config: /home/ssm-user/config.yaml\n"
        "config OK: /home/ssm-user/config.yaml (no drop-in installed yet)\n"
        "\n"
        "next: [host] install it:\n"
        + _from(2) +
        "    sudo install -b -m 0640 -o root -g dfr /home/ssm-user/config.yaml \\\n"
        f"      {ETC}/config.yaml\n" + TO)
    _commands_run(screen)
    # Without the wrapper the file is read directly, and named by its absolute path.
    candidate.write_text(text)
    direct = _view(service, file=str(candidate))
    assert direct == _view(service, file="-", label=str(candidate), stdin=text)
    # Its path whole on the title; line 1, which never wraps, names it short when the path is long.
    assert direct[1].startswith(f"dfr 0.1.0 config: {candidate}\nconfig OK: config.yaml (no drop-in installed yet)\n")
    # A label that is the installed file itself: nothing to install.
    installed = _installed(tmp_path)
    assert "next:" not in _view(installed, file="-", label=str(installed), stdin=text)[1]
    # No label: the note says where it goes, with no command to guess.
    assert f"next: install it as {installed}, owner root, group dfr, mode 0640" in \
        " ".join(_view(installed, file="-", stdin=text)[1].split())


def test_an_invalid_configuration_exits_2_and_names_each_problem_with_its_file(tmp_path: Path) -> None:
    path = _installed(tmp_path)
    directory = tmp_path / "config.d"
    directory.mkdir(mode=0o750)
    local = directory / "90-local.yaml"
    local.write_text("baseline:\n  mode: snapshot\n  start: at-timestamp\n  cutover_at: 2026-11-01T09:00:00\n"
                     "mapping:\n  exclude_tabels: [x]\n")
    local.chmod(0o640)
    code, text = _view(path)
    assert code == ExitCode.CONFIG_ERROR
    assert _screen(text, tmp_path) == (
        TITLE +
        "config invalid: 2 problems; replication would not start with it\n"
        "  ✗ mapping.exclude_tabels\n"
        "                    unknown key; did you mean mapping.exclude_tables?\n"
        "                    (config.d/90-local.yaml:6)\n"                 # no [code] (decision 1)
        # One remedy for both: printed once, under the last (the 2026-12-07 output review, NS6).
        "  ✗ baseline.cutover_at\n"
        "                    2026-11-01T09:00:00 has no timezone: add one, e.g.\n"
        "                    2026-12-03 04:59 UTC (config.d/90-local.yaml:4)\n"
        "                    → take it out of config.d/90-local.yaml (the tool\n"
        "                      cannot write to a configuration that does not load):\n"
        f"    sudoedit {ETC}/config.d/90-local.yaml\n"
        "\n"
        "next: [host] every setting, explained:\n"
        "    dfr configure --example\n")
    _commands_run(text)
    # A key asked for of an invalid configuration: the same report (there is no value to show).
    assert _view(path, keys=("baseline.mode",)) == (code, text)
    # Why not dfr config set KEY=: a write loads the configuration first, and this one does not load.
    with pytest.raises(ConfigError, match="is invalid"):
        _set(path, "baseline.cutover_at=")
    code, raw = _view(path, "--json")
    document = json.loads(raw)
    assert code == 2 and document["exit_code"] == 2 and document["ok"] is False
    assert document["command"] == "config" and document["schema_version"] == 1
    assert [item["label"] for item in document["items"]] == ["mapping.exclude_tabels", "baseline.cutover_at"]
    assert document["files"] == [] and document["values"] == []


def test_a_problem_in_config_yaml_or_in_a_candidate_names_the_edit_that_fixes_it(tmp_path: Path) -> None:
    """Every blocking item has its command: the main file's edit, or the candidate's check again."""
    path = _installed(tmp_path, {"concurrency": {"workers": 0}})
    code, text = _view(path)
    assert code == 2
    assert _screen(text, tmp_path).endswith(
        "  ✗ concurrency.workers\n"
        "                    Input should be greater than or equal to\n"
        "                    1 (config.yaml:13)\n"
        "                    → change it in config.yaml:\n"
        f"    sudoedit {ETC}/config.yaml\n"
        "\n"
        "next: [host] every setting, explained:\n"
        "    dfr configure --example\n")
    _commands_run(text)
    candidate = tmp_path / "home" / "config.yaml"
    candidate.parent.mkdir()
    candidate.write_text(path.read_text())
    code, text = _view(path, file="-", label=str(candidate), stdin=candidate.read_text())
    assert code == 2
    assert "→ change it in " in text and "then check it again:\n" in text
    assert f"    dfr config --file {candidate}\n" in text and "sudoedit" not in text
    _commands_run(text)
    # From standard input with no label there is no file to name: the note alone.
    code, text = _view(path, file="-", stdin=candidate.read_text())
    assert code == 2 and "→ change it in (standard input)\n" in text


def test_json_holds_the_check_report_the_files_and_the_values(tmp_path: Path) -> None:
    """S18: a superset of both older documents: the check's (items, data.files) and show's (files, values)."""
    code, raw = _view(_installed(tmp_path, clone=True), "--json")
    document = json.loads(raw)
    assert code == 0 and document["ok"] is True and document["exit_code"] == 0
    assert document["command"] == "config" and document["schema_version"] == 1
    files = [{"file": "config.yaml", "written_by": None, "written_at": None, "written_as": None},
             {"file": "config.d/50-clone.yaml", "written_by": "dfr setup clone", "written_at": "2026-12-01T05:02:11Z",
              "written_as": None}]
    assert document["data"]["files"] == files and document["files"] == files
    assert document["data"]["candidate"] is False
    assert {"key": "target.host", "value": CLONE_HOST, "origin": "config.d/50-clone.yaml:5", "default": False,
            "over": ["config.yaml:7"]} in document["values"]
    assert len(document["values"]) > 50 and {item["label"] for item in document["items"]} >= {"values"}
    keyed = json.loads(_view(_installed(tmp_path, clone=True), "--json", keys=("target.host",))[1])
    assert keyed["values"] == [{"key": "target.host", "value": CLONE_HOST, "origin": "config.d/50-clone.yaml:5",
                                "default": False, "over": ["config.yaml:7"]}]
    assert keyed["verdict"] == document["verdict"]


def test_a_configuration_that_does_not_load_is_one_item_with_its_commands(tmp_path: Path) -> None:
    code, text = _view(tmp_path / "config.yaml")
    assert code == 2
    screen = _screen(text, tmp_path)
    assert f"config invalid: configuration file {ETC}/config.yaml\ndoes not exist\n" in screen
    assert f"    /opt/dsql-fallback-replicator/bin/dsql-fallback-replicator \\\n      {ETC}/config.yaml configure\n" \
        in screen
    assert "::" not in screen and "More:" not in screen
    _commands_run(text)


def test_an_env_file_run_could_not_read_is_a_check_item_and_the_writes_refuse(tmp_path: Path) -> None:
    """dfr config reports it (exit 2, --json too); a write raises it, for main to print."""
    path = _installed(tmp_path)
    env = tmp_path / "env"
    env.mkdir()
    code, text = _view(path, environ={"DFR_ENV_FILE": str(env)})
    assert code == 2
    screen = _screen(text, tmp_path)
    assert screen.startswith(TITLE + "config invalid: ")
    assert f"config invalid: the environment file {ETC}/env (DFR_ENV_FILE) is not a regular file ✗ configuration" \
        in " ".join(screen.split())
    code, raw = _view(path, "--json", environ={"DFR_ENV_FILE": str(env)})
    document = json.loads(raw)
    assert code == 2 and document["ok"] is False and document["items"][0]["label"] == "configuration"
    assert document["values"] == []
    with pytest.raises(ConfigError, match="is not a regular file"):
        _set(path, "concurrency.workers=8", environ={"DFR_ENV_FILE": str(env)})


def test_a_secret_arn_without_its_suffix_needs_a_look(tmp_path: Path) -> None:
    short = "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:dfr-run"
    path = _installed(tmp_path, {"target": {"credentials": {"secret_arn": short}}})
    code, text = _view(path)
    assert code == 0 and "config OK: 1 item needs a look" in text
    # The row is the warning's first clause; no command clears it, so next: is bare dfr's.
    assert _screen(text, tmp_path) == (TITLE + "config OK: 1 item needs a look\n"
                                       "  ! target.credentials.secret_arn has no -XXXXXX suffix\n" + _left(path))
    verbose = _view(path, "--verbose")[1]
    assert "  ! target.credentials.secret_arn\n" in verbose and "[config_warning]" in verbose
    assert "partial" in " ".join(verbose.split())


# --------------------------------------------------------------------------- dfr config KEY, --changed

def test_a_key_shows_the_verdict_then_its_value_with_the_value_alone_when_it_is_long(tmp_path: Path,
                                                                                    monkeypatch: pytest.MonkeyPatch
                                                                                    ) -> None:
    """§2.9's screen: a value that does not fit after its key goes on the next line, at indent 4."""
    from dsql_fallback_replicator.cli import report

    host = "app-fallback.cluster-c1a2b3c4d5e6.us-east-1.rds.amazonaws.com"
    path = _installed(tmp_path, clone=True)
    (tmp_path / "config.d" / "50-clone.yaml").write_text(CLONE_HEADER + f"target:\n  host: {host}\n")
    monkeypatch.setattr(report, "HOST_CONFIG", str(path))
    code, text = _view(path, keys=("target.host",))
    assert code == 0
    assert text == ("config OK: config.yaml and 1 drop-in\n"
                    "  target.host =\n"
                    f"    {host}\n"
                    "      (config.d/50-clone.yaml:5, over config.yaml:7)\n")
    _commands_run(text)


def test_changed_lists_each_value_that_differs_from_its_default(tmp_path: Path) -> None:
    path = _installed(tmp_path, clone=True)
    code, text = _view(path, changed=True)
    assert code == 0
    assert _screen(text, tmp_path) == (
        TITLE +
        "config OK: config.yaml and 1 drop-in\n"
        "  source.cluster_id = exampleclusterid0123456789   (config.yaml:2)\n"
        "  source.cdc_stream_id = str-abc123   (config.yaml:3)\n"
        "  source.kinesis_stream_arn =\n"
        "    arn:aws:kinesis:ap-northeast-2:111122223333:stream/dfr-cdc\n"
        "      (config.yaml:4)\n"
        "  target.engine = aurora-postgresql   (config.yaml:6)\n"
        f"  target.host = {CLONE_HOST}\n"
        "      (config.d/50-clone.yaml:5, over config.yaml:7)\n"
        "  target.credentials.secret_arn =\n"
        "    arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:dfr-run-AbCdEf\n"
        "      (config.yaml:9)\n"
        "  observability.activity_log = null   (config.yaml:11)\n")


def test_keys_are_prefixes_and_an_unknown_one_says_the_closest(tmp_path: Path) -> None:
    path = _installed(tmp_path, clone=True)
    mapping = _view(path, keys=("mapping",))[1]
    assert "  mapping.on_infeasible = fail   (default)\n" in mapping
    assert _view(path, keys=("target.port",), changed=True)[1].endswith(
        "  target.port: the default (no file sets it)\n")
    with pytest.raises(ConfigError, match="no setting is called mapping.exclude_tabels") as refused:
        _view(path, keys=("mapping.exclude_tabels",))
    assert refused.value.why == "did you mean mapping.exclude_tables?"


@pytest.mark.parametrize(("words", "command"), [
    (["observability.log_level=DEBUG"], "dfr config set observability.log_level=DEBUG"),
    (["mapping.exclude_tables+=app.audit", "target.host"], "dfr config set mapping.exclude_tables+=app.audit"),
    (["mapping.exclude_tables-=app.audit"], "dfr config set mapping.exclude_tables-=app.audit"),
    (["observability.sns_topic_arn="], "dfr config set observability.sns_topic_arn="),
])
def test_a_change_typed_without_set_is_refused_with_the_set_that_makes_it(words: list[str], command: str,
                                                                          tmp_path: Path) -> None:
    """S18: dfr config only shows; nothing is read before the refusal."""
    with pytest.raises(ConfigError) as refused:
        _view(tmp_path / "missing.yaml", keys=tuple(words))
    assert refused.value.what.startswith("dfr config only shows values: ") and "is a change" in refused.value.what
    assert refused.value.exit_code == ExitCode.CONFIG_ERROR
    assert [c.text for c in refused.value.commands] == [command]
    assert refused.value.action == "to make it"            # no reassurance in next: (conventions §3)
    assert problems(refused.value.commands) == []


def test_the_change_refusal_through_main_prints_the_screen_of_the_design(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["/nonexistent/config.yaml", "config", "observability.log_level=DEBUG"]) == ExitCode.CONFIG_ERROR
    err = capsys.readouterr().err
    assert err.startswith("error: dfr config only shows values:\nobservability.log_level=DEBUG is a change\n")
    assert "    dfr config set observability.log_level=DEBUG\n" in err


def test_the_older_actions_check_and_show_are_the_view(tmp_path: Path) -> None:
    path = _installed(tmp_path)
    for action in ("check", "show"):
        out = io.StringIO()
        assert config_cmd.run_config(action, config_path=str(path), file=None, label=None, keys=[], assignments=[],
                                     changed=False, as_json=False, by=None, environ={}, out=out, err=io.StringIO(),
                                     stdin=io.StringIO()) == 0
        assert out.getvalue() == _view(path)[1]
    with pytest.raises(ValueError):
        config_cmd.run_config("add", config_path=str(path), file=None, label=None, keys=[], assignments=[],
                              changed=False, as_json=False, by=None, environ={}, out=io.StringIO(),
                              err=io.StringIO(), stdin=io.StringIO())


def test_the_view_writes_nothing(tmp_path: Path) -> None:
    """A read-only command: no file appears or changes, whatever it is asked."""
    path = _installed(tmp_path, clone=True)
    before = {p: p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()}
    for words, keys in (((), ()), (("--verbose",), ()), (("--json",), ()), ((), ("target",))):
        _view(path, *words, keys=keys)
    assert {p: p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()} == before


# --------------------------------------------------------------------------- dfr config set: the question

def test_in_a_terminal_set_shows_the_change_asks_then_writes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """§7.2's screen: the preview, Type yes to write it, then what changed, its undo and next."""
    monkeypatch.setattr(config_cmd, "unit_phase", lambda: "active")
    monkeypatch.setattr(config_cmd, "replication_started", lambda cfg, environ, **kw: True)
    path = _installed(tmp_path)
    screen = Terminal()
    code, text = _set(path, "baseline.mode=snapshot", "mapping.exclude_tables+=app.audit",
                      gate=Gate("ask", Terminal("yes\n"), screen))
    assert code == 0
    assert _screen(screen.getvalue(), tmp_path) == (
        f"dfr 0.1.0 config set: {ETC}/config.yaml\n"
        "would change config.d/90-local.yaml:\n"
        "  baseline.mode           declared (default) → snapshot\n"
        "  mapping.exclude_tables  [] (default) → [app.audit]\n"
        "\n"                                                  # before the question (V2-04)
        "Type yes to write it (Enter cancels): ")              # the one question form (conventions §4)
    assert text == (
        "changed in config.d/90-local.yaml (a new file):\n"
        "  baseline.mode           declared (default) → snapshot\n"
        "  mapping.exclude_tables  [] (default) → [app.audit]\n"
        "to undo:\n"
        "    dfr config set mapping.exclude_tables-=app.audit baseline.mode=\n"
        "\n"
        "next: [host] restart replication to apply it:\n"
        "    dfr start\n")
    _commands_run(screen.getvalue().replace("(Enter cancels): ", "(Enter cancels): yes\n") + text)
    written = yaml.safe_load((tmp_path / "config.d" / "90-local.yaml").read_text())
    assert written == {"baseline": {"mode": "snapshot"}, "mapping": {"exclude_tables": ["app.audit"]}}
    # The undo, run as printed, puts the values in effect back.
    assert _set(path, "mapping.exclude_tables-=app.audit", "baseline.mode=")[0] == 0
    after = load_layers(path, environ={})
    assert after.value_of(("baseline", "mode")) == "declared" and after.value_of(("mapping", "exclude_tables")) == []


def test_enter_at_the_question_writes_nothing_and_exits_0(tmp_path: Path) -> None:
    path = _installed(tmp_path)
    screen = Terminal()
    code, text = _set(path, "observability.log_level=DEBUG", gate=Gate("ask", Terminal("\n"), screen))
    assert code == 0 and text == ""
    assert screen.getvalue().endswith("Type yes to write it (Enter cancels): cancelled: nothing changed (got an "
                                      "empty line, not yes)\n")
    assert not (tmp_path / "config.d").exists()
    code, _ = _set(path, "observability.log_level=DEBUG", gate=Gate("ask", Terminal("y\n"), Terminal()))
    assert code == 0 and not (tmp_path / "config.d").exists()


def test_a_cancel_of_the_service_s_change_offers_it_again(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The conventions' cancel (canonical 5's form): the command typed, to run it again."""
    path = _installed(tmp_path)
    monkeypatch.setattr(config_cmd, "HOST_CONFIG", str(path))
    screen = Terminal()
    code, text = _set(path, "observability.log_level=DEBUG", gate=Gate("ask", Terminal("\n"), screen))
    assert code == 0 and text == "" and not (tmp_path / "config.d").exists()
    assert screen.getvalue().endswith("cancelled: nothing changed (got an empty line, not yes)\n\n"
                                      "next: [host] to go ahead after all, run it again:\n"
                                      "    dfr config set observability.log_level=DEBUG\n")


def test_without_a_terminal_and_without_yes_it_previews_and_exits_2(tmp_path: Path) -> None:
    """S5: the preview, dry run: nothing changed, and the confirmed command in next:."""
    path = _installed(tmp_path)
    screen = io.StringIO()
    code, text = _set(path, "observability.log_level=DEBUG", gate=Gate("preview", io.StringIO(), screen))
    assert code == ExitCode.CONFIG_ERROR and text == ""
    assert _screen(screen.getvalue(), tmp_path) == (
        f"dfr 0.1.0 config set: {ETC}/config.yaml\n"
        "dry run: nothing changed (no terminal to ask in)\n"
        "  observability.log_level  INFO (default) → DEBUG\n"
        "\n"
        # The question's offer alone (G06: line 1 says it is a dry run; the command carries --yes).
        "next: [host] write it:\n"
        "    dfr config set observability.log_level=DEBUG --yes\n")
    assert rendered_problems(screen.getvalue(), strict_width=True) == []
    assert not (tmp_path / "config.d").exists()


def test_through_main_a_pipe_previews_and_yes_writes(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    path = _installed(tmp_path)
    assert main([str(path), "config", "set", "observability.log_level=DEBUG"]) == ExitCode.CONFIG_ERROR
    assert "dry run: nothing changed" in capsys.readouterr().out and not (tmp_path / "config.d").exists()
    assert main([str(path), "config", "set", "observability.log_level=DEBUG", "--yes"]) == 0
    assert capsys.readouterr().out.startswith("changed in config.d/90-local.yaml (a new file):\n")


def test_nothing_to_change_asks_nothing_and_exits_0(tmp_path: Path) -> None:
    path = _installed(tmp_path)
    _set(path, "observability.log_level=DEBUG")
    screen = Terminal()
    assert _set(path, "observability.log_level=DEBUG", gate=Gate("ask", Terminal(), screen)) == (
        0, "nothing changed: observability.log_level is DEBUG already\n(config.d/90-local.yaml:5)\n")
    assert screen.getvalue() == ""


def test_edits_that_cancel_out_ask_nothing_and_write_nothing(tmp_path: Path) -> None:
    """KEY+=ITEM KEY-=ITEM on a list 90-local.yaml sets: the file as it is, so no empty preview
    and no question."""
    path = _installed(tmp_path)
    _set(path, "mapping.exclude_tables+=app.audit")
    local = tmp_path / "config.d" / "90-local.yaml"
    before = local.read_bytes()
    screen = Terminal()
    code, text = _set(path, "mapping.exclude_tables+=app.tmp", "mapping.exclude_tables-=app.tmp",
                      gate=Gate("ask", Terminal("yes\n"), screen))
    assert code == 0 and screen.getvalue() == ""
    assert text == "nothing changed: config.d/90-local.yaml has these values already\n"
    assert local.read_bytes() == before and not (tmp_path / "config.d" / "90-local.yaml.bak").exists()


def test_a_value_the_file_has_that_a_later_layer_replaces_is_still_refused(tmp_path: Path) -> None:
    """D11 comes before "the file has it already": 90-local.yaml's value is not the one in effect."""
    path = _installed(tmp_path)
    _set(path, "concurrency.workers=2")
    env = tmp_path / "env"
    env.write_text("DFR__CONCURRENCY__WORKERS=8\n")
    env.chmod(0o600)
    with pytest.raises(ReplicatorError, match="concurrency.workers is not in effect"):
        _set(path, "concurrency.workers=2", environ={"DFR_ENV_FILE": str(env)},
             gate=Gate("ask", Terminal("yes\n"), Terminal()))


def test_key_equals_takes_a_key_out_and_says_what_key_null_would_do(tmp_path: Path) -> None:
    """§7.2: KEY= on a key that takes a null: the preview says the value below applies again."""
    topic = "arn:aws:sns:ap-northeast-2:111122223333:dfr-alerts"
    path = _installed(tmp_path)
    _set(path, f"observability.sns_topic_arn={topic}")
    screen = io.StringIO()
    code, _ = _set(path, "observability.sns_topic_arn=", gate=Gate("preview", io.StringIO(), screen))
    assert code == 2
    text = screen.getvalue()
    assert "  observability.sns_topic_arn\n    before: " in text and "    after:  (none)\n" in text
    assert ("  observability.sns_topic_arn= takes it out of 90-local.yaml (the value\n"
            "    below it applies again); to set no value:\n"
            "    observability.sns_topic_arn=null\n") in text
    assert all(len(line) <= 76 for line in text.splitlines())


def test_key_equals_with_nothing_to_take_out_exits_2_with_key_null(tmp_path: Path) -> None:
    """S17: a typed KEY= that meant "empty" stops instead of doing nothing quietly."""
    topic = "arn:aws:sns:ap-northeast-2:111122223333:dfr-alerts"
    path = _installed(tmp_path, {"observability": {"activity_log": None, "sns_topic_arn": topic}})
    with pytest.raises(ConfigError) as refused:
        _set(path, "observability.sns_topic_arn=", gate=Gate("ask", Terminal("yes\n"), Terminal()))
    assert refused.value.exit_code == ExitCode.CONFIG_ERROR
    assert refused.value.what == ("nothing to take out: config.d/90-local.yaml does not set "
                                  "observability.sns_topic_arn (config.yaml:12 sets it)")
    assert [c.text for c in refused.value.commands] == ["dfr config set observability.sns_topic_arn=null"]
    assert not (tmp_path / "config.d").exists()
    # The unset alias keeps exit 0 for a key not set.
    assert _set(path, "observability.sns_topic_arn=", if_set=True) == (
        0, "nothing to unset: observability.sns_topic_arn comes from config.yaml:12\n")


def test_a_value_a_later_layer_replaces_is_refused_before_the_question(tmp_path: Path) -> None:
    """D11, with the env file the wrapper names: what the replicator would read decides; nothing is
    asked."""
    path = _installed(tmp_path)
    env = tmp_path / "env"
    env.write_text("DFR__CONCURRENCY__WORKERS=8\n")
    env.chmod(0o600)
    screen = Terminal()
    with pytest.raises(ReplicatorError, match="concurrency.workers is not in effect") as refused:
        _set(path, "concurrency.workers=2", environ={"DFR_ENV_FILE": str(env)},
             gate=Gate("ask", Terminal("yes\n"), screen))
    assert refused.value.why == "nothing was written"
    assert [c.text for c in refused.value.commands] == [f"sudoedit {env}"]
    assert screen.getvalue() == "" and not (tmp_path / "config.d" / "90-local.yaml").exists()


# --------------------------------------------------------------------------- what it prints after the write

def test_a_list_item_and_a_value_print_the_change_its_undo_and_the_next_steps(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(config_cmd, "unit_phase", lambda: "active")
    monkeypatch.setattr(config_cmd, "replication_started", lambda cfg, environ, **kw: True)
    path = _installed(tmp_path)
    code, text = _set(path, "mapping.exclude_columns.app.customers+=full_name")
    assert code == 0
    assert text == (
        "changed in config.d/90-local.yaml (a new file):\n"
        "  mapping.exclude_columns.app.customers  (none) → [full_name]\n"
        "to undo:\n"
        "    dfr config set mapping.exclude_columns.app.customers-=full_name\n"
        "\n"
        "next: [host] restart replication to apply it:\n"
        "    dfr start\n")
    _commands_run(text)
    code, text = _set(path, "observability.log_level=DEBUG")
    assert text == (
        "changed in config.d/90-local.yaml (the previous one: 90-local.yaml.bak):\n"
        "  observability.log_level  INFO (default) → DEBUG\n"
        "to undo:\n"
        "    dfr config set observability.log_level=\n"
        "\n"
        "next: [host] restart replication to apply it:\n"
        "    dfr start\n")
    _commands_run(text)


def test_a_long_value_puts_the_values_on_lines_of_their_own(tmp_path: Path) -> None:
    path = _installed(tmp_path)
    text = _set(path, f"target.host={CLONE_HOST}")[1]
    assert text.splitlines()[1:5] == [
        "  target.host",
        "    before: app.cluster-c1a2b3.ap-northeast-2.rds.amazonaws.com",
        "            (config.yaml:7)",
        f"    after:  {CLONE_HOST}"]
    _commands_run(text)


def test_key_equals_undoes_a_set(tmp_path: Path) -> None:
    path = _installed(tmp_path)
    _set(path, "observability.log_level=DEBUG")
    code, text = _set(path, "observability.log_level=")
    assert code == 0 and "  observability.log_level  DEBUG → INFO (default)\n" in text
    assert "    dfr config set observability.log_level=DEBUG\n" in text


# The 2026-12-18 redesign (G02-running-config-changed, G03-configure-edit-change-written): the
# note says what to do, whether init's sections changed or not; dfr start's own screen says the rest.
_ACTIVE = "restart replication to apply it"
_STOPPED = "start replication to apply it"
_BEFORE = "replication uses it when it starts, on the cut over day; to see what the checks say now"


# S29: one command, dfr start once replication started, dfr check before the first start.
@pytest.mark.parametrize(("key", "phase", "started", "note", "texts"), [
    ("mapping.exclude_tables", "active", True, _ACTIVE, ["dfr start"]),
    ("mapping.exclude_tables", "stopped", True, _STOPPED, ["dfr start"]),
    ("mapping.exclude_tables", "never", False, _BEFORE, ["dfr check"]),
    ("mapping.exclude_tables", "stopped", False, _BEFORE, ["dfr check"]),
    ("policy.lossy", "active", True, _ACTIVE, ["dfr start"]),
    ("policy.dlq_threshold.count", "active", True, _ACTIVE, ["dfr start"]),
    ("concurrency.workers", "stopped", True, _STOPPED, ["dfr start"]),
    ("concurrency.workers", "never", False, _BEFORE, ["dfr check"]),
])
def test_the_next_step_follows_the_section_the_phase_and_whether_replication_started(
        key: str, phase: str, started: bool, note: str, texts: list[str], tmp_path: Path) -> None:
    """FE5, OP5, S29: the target asked only for what init checks; dfr start (it restarts
    replication if it is on, joining init when needed) once replication started, dfr check before."""
    cfg = load_layers(_installed(tmp_path), environ={}).config
    change = config_write.Change(key, 1, 2, *(load_layers(tmp_path / "config.yaml", environ={}).origin(key),) * 2)
    asked: list[bool] = []

    def probe(cfg: Any, environ: Any) -> Optional[bool]:
        asked.append(True)
        return started

    found = config_cmd.next_block([change], cfg, {}, phase=phase, probe=probe)  # type: ignore[arg-type]
    assert found == (note, tuple(Command(text) for text in texts))
    assert bool(asked) == (key in ("mapping.exclude_tables", "policy.lossy"))     # the target only for init's keys
    assert problems(found[1]) == []


def test_without_an_answer_from_the_target_a_unit_that_ran_counts_as_started(tmp_path: Path) -> None:
    cfg = load_layers(_installed(tmp_path), environ={}).config
    origin = load_layers(tmp_path / "config.yaml", environ={}).origin("mapping.exclude_tables")
    change = config_write.Change("mapping.exclude_tables", [], ["a.b"], origin, origin)
    for phase, first in (("stopped", "dfr start"), ("active", "dfr start"), ("never", "dfr check")):
        _, commands = config_cmd.next_block([change], cfg, {}, phase=phase,  # type: ignore[arg-type]
                                            probe=lambda cfg, environ: None)
        assert commands[0].text == first
    # A change that moved a value without changing it: nothing to apply.
    same = config_write.Change("mapping.exclude_tables", ["a.b"], ["a.b"], origin, origin)
    assert config_cmd.next_block([same], cfg, {}, phase="active") == ("the values in effect are the same: nothing "
                                                                       "to apply", ())


def test_the_target_is_asked_for_at_most_its_timeout(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Best effort, 5 s: a target that does not answer leaves the phase to decide."""
    from dsql_fallback_replicator.target import connect

    monkeypatch.undo()
    cfg = load_layers(_installed(tmp_path), environ={}).config
    monkeypatch.setattr(connect, "open_target", lambda *a, **kw: time.sleep(5))
    started = time.monotonic()
    assert config_cmd.replication_started(cfg, {}, timeout=0.2) is None
    assert time.monotonic() - started < 2

    class Db:
        def close(self) -> None:
            pass

    from dsql_fallback_replicator.meta import init_record

    monkeypatch.setattr(connect, "open_target", lambda *a, **kw: Db())
    monkeypatch.setattr(init_record, "replication_started", lambda db: True)
    assert config_cmd.replication_started(cfg, {}, timeout=2) is True
    monkeypatch.setattr(init_record, "replication_started", lambda db: (_ for _ in ()).throw(RuntimeError("no meta")))
    assert config_cmd.replication_started(cfg, {}, timeout=2) is None


def test_set_refuses_a_list_with_its_item_form(tmp_path: Path) -> None:
    path = _installed(tmp_path)
    with pytest.raises(ConfigError) as refused:
        _set(path, "mapping.exclude_tables=app.x")
    assert refused.value.what == "mapping.exclude_tables is a list: = sets single values"
    assert [c.text for c in refused.value.commands] == ["dfr config set mapping.exclude_tables+=app.x"]


# --------------------------------------------------------------------------- --by setup-clone

def test_by_setup_clone_writes_only_the_clone_s_keys_into_50_clone(tmp_path: Path) -> None:
    path = _installed(tmp_path)
    with pytest.raises(ConfigError) as refused:
        _set(path, f"target.host={CLONE_HOST}", "concurrency.workers=8", by="setup-clone")
    assert refused.value.what.startswith("--by setup-clone sets only target.host, target.credentials.secret_arn, ")
    assert refused.value.why == "not one of them: concurrency.workers"
    assert [c.text for c in refused.value.commands] == ["dfr config set concurrency.workers=8"]
    assert not (tmp_path / "config.d").exists()
    secret = "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:rds!cluster-clone-XyZ789"
    words = (f"target.host={CLONE_HOST}", f"target.credentials.secret_arn={secret}", "baseline.start=at-timestamp",
             "baseline.cutover_at=2026-12-01T04:59:00Z")
    # S6: without a terminal it needs --yes like every write: the preview, exit 2, nothing written.
    screen = io.StringIO()
    code, _ = _set(path, *words, by="setup-clone", gate=Gate("preview", io.StringIO(), screen))
    assert code == ExitCode.CONFIG_ERROR and not (tmp_path / "config.d").exists()
    # The no-terminal preview's line 1, then its rows (conventions §4: the header gives way).
    assert "dry run: nothing changed (no terminal to ask in)\n  target.host\n" in screen.getvalue()
    assert "--by setup-clone --yes" in " ".join(screen.getvalue().replace("\\\n", " ").split())
    assert rendered_problems(screen.getvalue()) == []
    # In a terminal it asks.
    asked = Terminal()
    assert _set(path, *words, by="setup-clone", gate=Gate("ask", Terminal("\n"), asked))[0] == 0
    assert asked.getvalue().endswith("Type yes to write it (Enter cancels): cancelled: nothing changed (got an "
                                     "empty line, not yes)\n")
    assert not (tmp_path / "config.d").exists()
    code, text = _set(path, *words, by="setup-clone")                       # --yes
    assert code == 0 and text.startswith("changed in config.d/50-clone.yaml (a new file):\n")
    assert "to undo:" not in text                           # the clone's step is not undone key by key
    written = (tmp_path / "config.d" / "50-clone.yaml").read_text()
    assert written.startswith("# dsql-fallback-replicator: written by dfr setup clone on ")
    assert yaml.safe_load(written)["target"]["host"] == CLONE_HOST
    assert not (tmp_path / "config.d" / "90-local.yaml").exists()
    _commands_run(text)
    # The same values again: nothing to change, nothing asked.
    assert _set(path, *words, by="setup-clone", gate=Gate("ask", Terminal(), Terminal())) == (
        0, "nothing changed: config.d/50-clone.yaml has these values already\n")


def test_through_main_by_setup_clone_without_yes_writes_nothing(tmp_path: Path) -> None:
    path = _installed(tmp_path)
    words = [str(path), "config", "set", f"target.host={CLONE_HOST}", "--by", "setup-clone"]
    assert main(words) == ExitCode.CONFIG_ERROR and not (tmp_path / "config.d").exists()
    assert main([*words, "--yes"]) == 0 and (tmp_path / "config.d" / "50-clone.yaml").exists()


# --------------------------------------------------------------------------- the activity line, the user

def test_each_write_adds_its_result_to_the_one_activity_line(tmp_path: Path) -> None:
    """D32: one line per command; the write's result is a note on it, not a line of its own."""
    log = tmp_path / "activity.log"
    path = _installed(tmp_path, {"observability": {"activity_log": str(log)}})
    assert main([str(path), "config", "set", "observability.log_level=DEBUG", "--yes"]) == 0
    assert main([str(path), "config", "set", "observability.log_level=DEBUG", "--yes"]) == 0
    # One line per command; under it, its screen (decision 1 of 2026-12-18: "    | " lines).
    lines = [line for line in log.read_text().splitlines() if not line.startswith(activity.OUTPUT_PREFIX)]
    assert len(lines) == 2
    assert re.search(r"  config set observability\.log_level=DEBUG --yes  → exit 0 · [0-9.]+s · changed "
                     r"config\.d/90-local\.yaml: observability\.log_level$", lines[0]), lines[0]
    # The second set changed nothing: its line has no note.
    assert re.search(r"  config set observability\.log_level=DEBUG --yes  → exit 0 · [0-9.]+s$", lines[1]), lines[1]
    assert f"{activity.OUTPUT_PREFIX}changed in config.d/90-local.yaml (a new file):" in log.read_text()
    # A write the configuration refuses: the line says so, and has no note of a change.
    assert main([str(path), "config", "set", "concurrency.workers=0", "--yes"]) == ExitCode.CONFIG_ERROR
    lines = [line for line in log.read_text().splitlines() if not line.startswith(activity.OUTPUT_PREFIX)]
    assert len(lines) == 3 and "changed" not in lines[2] and "→ exit 2" in lines[2], lines[2]


def test_a_write_by_another_user_than_root_is_refused_where_the_files_are_not_its_own(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(config_cmd, "_is_root", lambda: False)
    path = _installed(tmp_path)
    monkeypatch.setattr(os, "access", lambda p, mode: False)
    with pytest.raises(ReplicatorError) as refused:
        _set(path, "concurrency.workers=8")
    assert refused.value.what == f"dfr config set changes files under {tmp_path}: run it through dfr"
    assert refused.value.exit_code == ExitCode.CONFIG_ERROR and refused.value.commands == ()
    monkeypatch.setattr(config_cmd, "drop_in_dir", lambda p: Path(HOST_CONFIG).parent / "config.d")
    with pytest.raises(ReplicatorError) as service:
        config_cmd.change(config_path=HOST_CONFIG, assignments=["concurrency.workers=8"], by=None, environ={},
                          out=io.StringIO())
    assert [c.text for c in service.value.commands] == ["dfr config set concurrency.workers=8"]
    assert problems(service.value.commands) == []


# --------------------------------------------------------------------------- the 2026-12-07 output review

@pytest.mark.skipif(os.path.exists(HOST_CONFIG), reason="this host has the service's configuration")
def test_the_service_s_file_not_there_yet_is_a_not_yet_screen(capsys: pytest.CaptureFixture[str]) -> None:
    """CFG-1 (STYLE rule 1): no configuration yet is a state, not an invalid one: the verdict and
    the step that writes it, as dfr alone says it; --json keeps the failed item (its schema)."""
    assert main([HOST_CONFIG, "config"]) == ExitCode.CONFIG_ERROR
    out, err = capsys.readouterr()
    # Bare dfr's words for this state (G01-dfr-not-configured, G02-not-configured).
    assert out + err == ("not yet: the configuration is not written\n"
                         "\n"
                         "next: [host] write the configuration:\n"
                         "    dfr configure\n")
    assert rendered_problems(out + err, strict_width=True) == []
    assert main([HOST_CONFIG, "config", "--json"]) == ExitCode.CONFIG_ERROR
    document = json.loads(capsys.readouterr().out)
    assert [item["mark"] for item in document["items"]] == ["fail"]
    assert document["verdict"] == f"no configuration yet: {HOST_CONFIG} is not there"


def test_a_file_that_is_not_yaml_names_the_line_and_its_edit(tmp_path: Path,
                                                              capsys: pytest.CaptureFixture[str]) -> None:
    """E11: where (line and column, a hint for the usual cause), the edit of that file, and the
    snippet under --verbose."""
    bad = tmp_path / "bad.yaml"
    bad.write_text("source:\n  cluster_id: abc\n  kinesis_stream_arn: x: y\n")
    bad.chmod(0o640)
    assert main([str(bad), "config"]) == ExitCode.CONFIG_ERROR
    out = capsys.readouterr().out
    assert "  ✗ configuration  line 3, column 24: mapping values are not allowed here\n" in out
    # No More line (conventions §9): the snippet is --verbose's and the record's.
    assert " ".join(out.split()).endswith(
        "(often an indentation, or a ':' inside a value: quote the value) → change it in bad.yaml: "
        f"sudoedit {bad}")
    assert "More:" not in out
    assert "^" not in out
    assert main([str(bad), "config", "--verbose"]) == ExitCode.CONFIG_ERROR
    verbose = capsys.readouterr().out
    assert "                         kinesis_stream_arn: x: y\n" in verbose and "^\n" in verbose


def test_a_candidate_that_is_not_yaml_is_changed_by_its_owner_and_checked_again(
        tmp_path: Path) -> None:
    """E11, as an invalid key's item says it: the candidate of --file FILE is the person's own
    file, so no sudoedit (sudo refuses a file in a directory its user can write); the command
    checks it again. The text of --file - has no file: no command at all, never sudoedit
    "(standard input)", which would make a file of root's of that name."""
    path = _installed(tmp_path)
    broken = "source:\n  cluster_id: abc\n  kinesis_stream_arn: x: y\n"
    mine = tmp_path / "mine.yaml"
    mine.write_text(broken)
    code, text = _view(path, file=str(mine))
    assert code == ExitCode.CONFIG_ERROR
    assert "sudoedit" not in text
    assert f"→ change it in mine.yaml, then check it again: dfr config --file {mine}" in " ".join(
        text.replace("\\\n", " ").split())
    # No More line (conventions §9): the screen ends with the item's command.
    assert text.endswith(f"    dfr config --file {mine}\n") and "More:" not in text
    _commands_run(text)
    code, text = _view(path, file="-", stdin=broken)
    assert code == ExitCode.CONFIG_ERROR
    assert text.endswith("                   → change it in (standard input)\n")
    assert "sudoedit" not in text and "dfr config --file" not in text and "More:" not in text
    code, text = _view(path, "--json", file="-", stdin=broken)
    item = json.loads(text)["items"][0]
    assert (item["note"], item["commands"]) == ("change it in (standard input)", [])
    # The wrapper's form of --file FILE: the text on standard input, labelled with the real path.
    code, text = _view(path, file="-", label=str(mine), stdin=broken)
    assert f"dfr config --file {mine}" in " ".join(text.split()) and "sudoedit" not in text


def test_a_quote_left_open_names_where_it_starts(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """E11: PyYAML finds an unterminated quote at the end of the file, past its last line; the
    item says where the quote starts too, and --verbose shows that line, cut to fit the item's
    column. The error form of another command names the check of a rehearsal's file: the program
    with the file, as the service user, as the invalid-keys error does (runnable.program_command,
    S31; the review of 2026-12-08, R5-D)."""
    from dsql_fallback_replicator.runnable import program_command

    bad = tmp_path / "rehearsal.yaml"
    bad.write_text('source:\n  cluster_id: "abc\n')
    bad.chmod(0o640)
    assert main([str(bad), "config"]) == ExitCode.CONFIG_ERROR
    out = capsys.readouterr().out
    assert ("  ✗ configuration  line 3, column 1: found unexpected end of stream (in a\n"
            "                   quoted scalar from line 2, column 15)\n") in out
    assert main([str(bad), "config", "--verbose"]) == ExitCode.CONFIG_ERROR
    assert '                         cluster_id: "abc\n' in capsys.readouterr().out
    long = tmp_path / "long.yaml"
    long.write_text("source:\n  cluster_id: " + "a" * 120 + " b: " + "c" * 120 + "\n")
    long.chmod(0o640)
    assert main([str(long), "config", "--verbose"]) == ExitCode.CONFIG_ERROR
    out = capsys.readouterr().out
    snippet = [line for line in out.splitlines() if "..." in line or line.strip() == "^"]
    assert len(snippet) == 2 and snippet[0].rstrip().endswith(" ...") and all(len(line) <= 76 for line in snippet)
    assert main([str(bad), "status"]) == 3              # status: UNAVAILABLE
    err = capsys.readouterr().err
    # The command wraps to 4 lines: one block to copy, between the copy markers (R-A).
    lines = err.splitlines()
    assert lines[-1] == copy_marker(None, indent=2)
    start = lines.index(copy_marker(4, indent=2))
    assert lines[start - 1] == "next: [host] fix that line, then check the file:"
    shown = "\n".join(lines[:start] + lines[start + 1:-1])
    assert " ".join(shown.replace("\\\n", " ").split()).endswith(
        f"next: [host] fix that line, then check the file: {program_command(str(bad), 'config').text}")
    _commands_run(err)


@pytest.mark.parametrize("name, then", [("r;touch PWNED.yaml", None),
                                        ("rehearsal.yaml", "    cd ~/dfr-setup && ./dfr-run prepare-rehearsal")])
def test_a_preparation_key_set_in_a_file_whose_stem_a_shell_reads_keeps_what_was_written(
        tmp_path: Path, name: str, then: Optional[str]) -> None:
    """After the write the preparation's command holds the stem: a stem a shell reads drops the
    command only (runnable.run_commands, F1), never the "changed in" screen (SAFE-1)."""
    path = tmp_path / name
    _installed(tmp_path).rename(path)
    code, text = _set(path, "observability.sns_topic_arn=arn:aws:sns:ap-northeast-2:111122223333:dfr-notices")
    assert code == ExitCode.OK, text
    assert f"changed in {path.stem}.d/90-local.yaml" in text, text
    if then is None:
        assert "dfr-run" not in text and "PWNED" not in text.replace(f"{path.stem}.d", ""), text
    else:
        assert then in text.splitlines(), text


def test_a_refused_value_says_nothing_was_written_and_shows_where_it_is_set(
        tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """CFG-SET-1: the assignment typed is refused, not the installed configuration; the problem by
    its key, without the line of a drop-in that was never written."""
    path = _installed(tmp_path)
    assert main([str(path), "config", "set", "concurrency.workers=0", "--yes"]) == ExitCode.CONFIG_ERROR
    err = capsys.readouterr().err
    # The problem is a ✗ row (conventions §2), next: at column 0 with its tag.
    assert err == ("error: concurrency.workers=0 would make the configuration invalid;\n"
                   "nothing was written\n"
                   "  ✗ concurrency.workers: Input should be greater than or equal to 1\n"
                   "\n"
                   "next: [host] set another value; its value now and where it is set:\n"
                   "    dfr config concurrency.workers\n")
    assert not (tmp_path / "config.d" / "90-local.yaml").exists()


@pytest.mark.parametrize(("words", "note", "command"), [
    (("sett",), "to change a value", 'dfr config set "<key>=<value>"'),
    (("se",), "to change a value", 'dfr config set "<key>=<value>"'),
    (("set-pasword",), "to store a password in the env file", "dfr config set-password DFR_TARGET_PASSWORD"),
    # A read is no change: get is as close to set as sett is far (difflib), but starts otherwise.
    (("get",), "to see a value and where it is set", 'dfr config "<key>"'),
    (("get", "target.host"), "to see a value and where it is set", "dfr config target.host"),
    (("gett", "target.host", "zzz"), "to see a value and where it is set", 'dfr config "<key>"'),
])
def test_a_misspelled_subcommand_names_the_one_meant(words: tuple[str, ...], note: str, command: str,
                                                     tmp_path: Path) -> None:
    """CFG-3: dfr config sett is no setting; the command it was close to, on a line of its own,
    its placeholders quoted for the shell (an unquoted <key> is a redirection)."""
    with pytest.raises(ConfigError) as refused:
        _view(_installed(tmp_path), keys=words)
    assert refused.value.what == f"no setting is called {words[0]}"
    assert refused.value.action == note and [c.text for c in refused.value.commands] == [command]
    assert problems(refused.value.commands) == []


def test_an_unknown_section_names_the_sections(tmp_path: Path) -> None:
    """CFG-3: no close key and no such section: the sections, and the command that shows one."""
    with pytest.raises(ConfigError) as refused:
        _view(_installed(tmp_path), keys=("zzz.qqq",))
    assert (refused.value.why or "").startswith("the sections are source, target, mapping, ")
    assert [c.text for c in refused.value.commands] == ["dfr config target"]
    with pytest.raises(ConfigError) as section:
        _view(_installed(tmp_path), keys=("retry.foo",))
    assert section.value.why == "check the spelling"
    assert [c.text for c in section.value.commands] == ["dfr config retry"]
    # reset is close to set by difflib (0.75), but no change of a value: the sections.
    with pytest.raises(ConfigError) as reset:
        _view(_installed(tmp_path), keys=("reset",))
    assert [c.text for c in reset.value.commands] == ["dfr config target"]
