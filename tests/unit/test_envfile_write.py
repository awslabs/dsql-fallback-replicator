# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""envfile.set_value: what dfr password set writes, read back as systemd reads it (§2.2.6)."""

from __future__ import annotations

import os
import stat
from pathlib import Path

import pytest

from dsql_fallback_replicator import envfile
from dsql_fallback_replicator.envfile import ENV_FILE_ENV, parse, parse_lines, set_value
from dsql_fallback_replicator.errors import ConfigError

NAME = "DFR_TARGET_PASSWORD"


@pytest.mark.parametrize("value", [
    "plain", "with space", 'a"quote', "back\\slash", "tick`tock", "$HOME and ${X}", "semi;colon # not a comment",
    "single'quote", "trailing space ", " leading", "\\\"$`", "ünïcödé", "x" * 300, "=", "#",
])
def test_every_value_reads_back_as_written(tmp_path: Path, value: str) -> None:
    path = tmp_path / "env"
    assert set_value(path, NAME, value) == path
    assert parse(path.read_text()) == {NAME: value}
    line = path.read_text().splitlines()[0]
    assert line.startswith(f'{NAME}="') and line.endswith('"')


def test_the_escaping_is_a_backslash_before_the_four_characters(tmp_path: Path) -> None:
    path = tmp_path / "env"
    set_value(path, NAME, 'a"b\\c`d$e')
    assert path.read_text() == f'{NAME}="a\\"b\\\\c\\`d\\$e"\n'


def test_other_lines_and_their_comments_stay(tmp_path: Path) -> None:
    path = tmp_path / "env"
    path.write_text(f"# the service's environment\nDFR__CONCURRENCY__WORKERS=4\n\n; old style comment\n"
                    f"{NAME}='old'\nOTHER=\"x y\"\n{NAME}=older\n")
    path.chmod(0o640)
    set_value(path, NAME, "new one")
    assert path.read_text() == (f"# the service's environment\nDFR__CONCURRENCY__WORKERS=4\n\n; old style comment\n"
                                f'{NAME}="new one"\nOTHER="x y"\n')
    assert parse(path.read_text()) == {"DFR__CONCURRENCY__WORKERS": "4", NAME: "new one", "OTHER": "x y"}
    set_value(path, "DFR_ADMIN_PASSWORD", "second")
    assert path.read_text().endswith('OTHER="x y"\nDFR_ADMIN_PASSWORD="second"\n')
    assert parse_lines(path.read_text())[1] == {"DFR__CONCURRENCY__WORKERS": 2, NAME: 5, "OTHER": 6,
                                                "DFR_ADMIN_PASSWORD": 7}


@pytest.mark.parametrize(("name", "value", "said"), [
    (NAME, "", "is empty"),
    (NAME, "two\nlines", "line break or a NUL"),
    (NAME, "carriage\rreturn", "line break or a NUL"),
    (NAME, "nul\0byte", "line break or a NUL"),
    ("1BAD", "hunter2", "is not a variable name"),
    ("export X", "hunter2", "is not a variable name"),
])
def test_refused_values_write_nothing_and_show_nothing(tmp_path: Path, name: str, value: str, said: str) -> None:
    path = tmp_path / "env"
    with pytest.raises(ConfigError, match=said) as caught:
        set_value(path, name, value)
    assert not path.exists()
    shown = " ".join(str(part) for part in (caught.value.what, caught.value.why, caught.value.action))
    assert not value or value not in shown


def test_a_file_systemd_reads_differently_is_left_as_it_is(tmp_path: Path) -> None:
    path = tmp_path / "env"
    text = "A='unclosed\nB=1\n"
    path.write_text(text)
    with pytest.raises(ConfigError, match="cannot be read as systemd reads it") as caught:
        set_value(path, NAME, "secret")
    assert "nothing was written" in (caught.value.why or "") and "unclosed" not in (caught.value.why or "")
    assert path.read_text() == text


def test_the_file_is_written_whole_with_mode_0640(tmp_path: Path) -> None:
    path = tmp_path / "env"
    path.write_text("A=1\n")
    path.chmod(0o600)
    before = path.stat().st_ino
    set_value(path, NAME, "secret")
    assert stat.S_IMODE(path.stat().st_mode) == 0o640
    assert path.stat().st_ino != before                   # renamed into place
    assert sorted(p.name for p in tmp_path.iterdir()) == ["env"]   # no temporary file left, no backup
    mine = (os.geteuid(), os.getegid())
    set_value(path, NAME, "again", owner=mine)
    assert (path.stat().st_uid, path.stat().st_gid) == mine


def test_the_written_file_is_one_the_commands_read(tmp_path: Path) -> None:
    path = tmp_path / "env"
    set_value(path, NAME, "pa$$ word")
    environ = {ENV_FILE_ENV: str(path)}
    assert envfile.load(environ) == path and environ[NAME] == "pa$$ word"
    assert envfile.source_of(NAME, environ) == (path, 1)
    assert envfile.source_of(NAME, {NAME: "another"}) is None


def test_root_gives_the_file_to_group_dfr(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(os, "geteuid", lambda: 0)
    monkeypatch.setattr(envfile.grp, "getgrnam", lambda name: type("G", (), {"gr_gid": 990})())
    assert envfile.service_owner() == (0, 990)
    monkeypatch.setattr(os, "geteuid", lambda: 1000)
    assert envfile.service_owner() is None
