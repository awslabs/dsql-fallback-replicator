# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""A bug's crash file (``crash``; rank 3 of the 2026-12-09 CLI benchmark, D14 of batch B, STYLE
rule 32): always written, where the error names it, 0640, masked, at most 256 KiB, the newest 20
kept, and nothing else in its directory touched."""

from __future__ import annotations

import os
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest

from dsql_fallback_replicator import activity, crash, readonly

# Pinned: the names are made of it, and no test compares it with the real clock.
NOW = datetime(2026, 12, 9, 4, 12, 7, tzinfo=timezone.utc)


def _raised(exc: BaseException) -> BaseException:
    """``exc`` with a traceback, as a handler catches it."""
    try:
        raise exc
    except BaseException as caught:  # noqa: BLE001 - the test's own
        return caught


def _ours(directory: Path, name: str, *, at: float) -> Path:
    """A crash file the tool wrote before, last changed at ``at`` (seconds)."""
    path = directory / name
    path.write_text(f"{crash.HEADER}\ntime: earlier\n")
    os.utime(path, (at, at))
    return path


def test_the_file_is_named_by_the_minute_and_the_command_and_is_0640(crash_directory: Path) -> None:
    written = crash.write(_raised(KeyError("shard_id")), words="admin resync", config="/etc/x.yaml", now=NOW)
    assert written.path == str(crash_directory / "20261209-0412-admin-resync.txt") and written.reason is None
    assert written.line == written.path
    assert Path(written.path).stat().st_mode & 0o777 == 0o640
    # The directory, made on the first crash: 0750 whatever the umask (the unit's is 0077).
    assert crash_directory.stat().st_mode & 0o777 == 0o750
    text = Path(written.path).read_text()
    lines = text.splitlines()
    assert lines[0] == "dfr crash report" and lines[1] == "time: 2026-12-09 04:12:07 UTC"
    assert lines[2].startswith("version: dsql-fallback-replicator ")
    assert lines[4].startswith("by: ") and f"(pid {os.getpid()}, uid {os.geteuid()})" in lines[4]
    assert [line.split(":")[0] for line in lines[:8]] == ["dfr crash report", "time", "version", "command", "by",
                                                       "python", "os", "config"]
    assert lines[7] == "config: /etc/x.yaml" and lines[8] == ""
    assert "Traceback (most recent call last):" in text and text.rstrip().endswith("KeyError: 'shard_id'")


@pytest.mark.parametrize(("words", "slug"), [("rollback", "rollback"), ("admin resync", "admin-resync"),
                                             ("run --check", "run-check"), ("", "dfr")])
def test_the_command_words_make_the_name(words: str, slug: str) -> None:
    assert crash.slug(words) == slug and crash.NAME.fullmatch(f"20261209-0412-{slug}.txt")


def test_a_name_taken_in_the_same_minute_gets_a_number(crash_directory: Path) -> None:
    first = crash.write(_raised(KeyError("a")), words="rollback", now=NOW)
    second = crash.write(_raised(KeyError("b")), words="rollback", now=NOW)
    third = crash.write(_raised(KeyError("c")), words="rollback", now=NOW)
    assert [Path(w.path or "").name for w in (first, second, third)] == [
        "20261209-0412-rollback.txt", "20261209-0412-rollback-2.txt", "20261209-0412-rollback-3.txt"]
    assert "KeyError: 'b'" in Path(second.path or "").read_text()


def test_one_crash_writes_one_file_however_many_layers_report_it(crash_directory: Path) -> None:
    """run's fatal exit writes it, then main reports the same exception."""
    exc = _raised(RuntimeError("boom"))
    first = crash.write(exc, words="run", now=NOW)
    assert crash.write(exc, words="run", now=NOW + timedelta(minutes=1)) is first
    assert len(list(crash_directory.iterdir())) == 1


def test_a_file_is_at_most_256_kib_and_names_its_cut(crash_directory: Path) -> None:
    exc = _raised(ValueError("\n".join(f"row {n} password=hunter2pw" for n in range(40_000))))
    written = crash.write(exc, words="status", now=NOW)
    data = Path(written.path or "").read_bytes()
    assert len(data) <= crash.MAX_BYTES and b"hunter2pw" not in data
    # The first lines (the header, the traceback's start) and the last ones are kept.
    assert data.startswith(b"dfr crash report\n") and data.rstrip().endswith(b"row 39999 password=***")
    assert re.search(rb"\n\xe2\x80\xa6 [\d,]+ bytes of the middle are not kept \(at most 256 KiB a file\) \xe2\x80\xa6\n",
                     data)


def test_a_line_too_long_keeps_its_start_masked_and_takes_no_minutes(crash_directory: Path) -> None:
    """Masking is quadratic in a run of letters: a message of 600 KiB took minutes. A line past
    4,096 characters keeps its first 1,024, masked before the cut (a secret across it is masked
    whole)."""
    import time

    began = time.monotonic()
    tail = "x" * (600 * 1024)
    message = f"{'a' * 900} postgresql://dfr:hunter2pw@db.example/app {tail}"
    written = crash.write(_raised(ValueError(message)), words="status", now=NOW)
    assert time.monotonic() - began < 10
    text = Path(written.path or "").read_text()
    assert "hunter2pw" not in text and "postgresql://dfr:***@db.example" in text
    [line] = [line for line in text.splitlines() if line.startswith("ValueError: ")]
    assert line.endswith(f" … ({len('ValueError: ' + message) - crash.LINE_KEPT:,} more characters not kept)")
    assert len(line) < 1100 and len(text.encode()) < 10_000
    assert crash.shortened("short password=hunter2pw") == "short password=hunter2pw"     # masked later, whole


def test_the_newest_20_are_kept_and_nothing_else_is_touched(crash_directory: Path) -> None:
    crash_directory.mkdir()
    base = NOW.timestamp() - 10_000
    old = [_ours(crash_directory, f"20261208-{i:04d}-status.txt", at=base + i) for i in range(25)]
    # An operator's files: a note of their own under a crash file's name, a file of another name,
    # a symlink named as a crash file to a file the tool wrote (both stay, the target too).
    theirs = crash_directory / "20261201-0000-mine.txt"
    theirs.write_text("my own notes\n")
    os.utime(theirs, (base - 100, base - 100))
    other = crash_directory / "README"
    other.write_text("dfr crash report\n")
    elsewhere = crash_directory.parent / "kept.txt"
    elsewhere.write_text(f"{crash.HEADER}\n")
    link = crash_directory / "20261101-0000-status.txt"
    link.symlink_to(elsewhere)
    written = crash.write(_raised(KeyError("x")), words="status", now=NOW)
    left = sorted(path.name for path in crash_directory.iterdir())
    ours = [name for name in left if name.startswith("20261208-")]
    # 19 of the earlier ones and the new one: the 6 oldest went.
    assert ours == [path.name for path in old[6:]] and Path(written.path or "").name in left
    assert {"20261201-0000-mine.txt", "README", "20261101-0000-status.txt"} <= set(left)
    assert link.is_symlink() and elsewhere.read_text() == f"{crash.HEADER}\n"
    assert theirs.read_text() == "my own notes\n"


def test_a_planted_symlink_is_never_followed(crash_directory: Path, tmp_path: Path) -> None:
    """Root writes here too, in a directory the service user owns: neither a file nor the
    directory itself is opened through a symlink."""
    crash_directory.mkdir()
    victim = tmp_path / "victim"
    victim.write_text("keep me\n")
    (crash_directory / "20261209-0412-teardown.txt").symlink_to(victim)
    written = crash.write(_raised(KeyError("x")), words="teardown", now=NOW)
    assert Path(written.path or "").name == "20261209-0412-teardown-2.txt"
    assert victim.read_text() == "keep me\n"
    # The directory a symlink: not written, nothing created where it points.
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    planted = tmp_path / "logs2"
    planted.mkdir()
    (planted / "crash").symlink_to(elsewhere)
    refused = crash.write(_raised(KeyError("y")), words="teardown", now=NOW, directory=planted / "crash")
    assert refused.path is None and str(planted / "crash") in (refused.reason or "")
    assert list(elsewhere.iterdir()) == [] and refused.text.startswith("dfr crash report\n")


def test_root_gives_the_file_and_the_directory_to_dfr(crash_directory: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import grp
    import pwd

    given: list[tuple[int, int, int]] = []
    monkeypatch.setattr(crash.os, "geteuid", lambda: 0)
    monkeypatch.setattr(pwd, "getpwnam", lambda name: type("P", (), {"pw_uid": 993})())
    monkeypatch.setattr(grp, "getgrnam", lambda name: type("G", (), {"gr_gid": 991})())
    monkeypatch.setattr(crash.os, "fchown", lambda fd, uid, gid: given.append((fd, uid, gid)))
    written = crash.write(_raised(KeyError("x")), words="teardown", now=NOW)
    assert written.path is not None
    # The directory it created, then the file: both by descriptor, to dfr:dfr.
    assert [(uid, gid) for _, uid, gid in given] == [(993, 991), (993, 991)]
    given.clear()
    crash.write(_raised(KeyError("y")), words="teardown", now=NOW)
    assert len(given) == 1                  # the directory was there already: only the file


def test_no_secret_reaches_the_file(crash_directory: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(activity, "words", ["shell", "target", "--write", "-c",
                                            "ALTER ROLE app PASSWORD 'hunter2pw'", "--set",
                                            "target.password=hunter2pw"])
    exc = _raised(RuntimeError("connect to postgresql://dfr:hunter2pw@db.example:5432/app failed: "
                               "password=hunter2pw"))
    written = crash.write(exc, words="shell target", config="/etc/x.yaml", now=NOW)
    text = Path(written.path or "").read_text()
    assert "hunter2pw" not in text
    assert "postgresql://dfr:***@db.example" in text and "password=***" in text
    assert "command: dfr shell target --write -c " in text and "PASSWORD '***'" in text


def test_without_its_directory_the_report_comes_back_for_the_screen(tmp_path: Path) -> None:
    """A workstation or a checkout: no /var/log/dsql-fallback-replicator here."""
    written = crash.write(_raised(KeyError("x")), words="status", now=NOW, directory=tmp_path / "logs" / "crash")
    assert written.path is None and written.reason == f"no {tmp_path / 'logs'} here"
    assert written.line == f"not written (no {tmp_path / 'logs'} here)"
    assert written.text.startswith("dfr crash report\n") and "KeyError: 'x'" in written.text
    assert not (tmp_path / "logs").exists()
    assert crash.Written.read(written.line, written.text) == written
    assert crash.Written.read("/var/log/x.txt") == crash.Written("/var/log/x.txt")


def test_a_report_that_fails_never_raises(crash_directory: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """It runs in the handler of a bug: a failure of its own says so on the trace line."""
    monkeypatch.setattr(crash.activity, "who", lambda environ=None: (_ for _ in ()).throw(LookupError("no user")))
    written = crash.write(_raised(KeyError("x")), words="status", now=NOW)
    assert (written.path, written.line) == (None, "not written (its report failed: LookupError)")
    assert not crash_directory.exists()


def test_a_directory_it_cannot_write_says_why(crash_directory: Path) -> None:
    crash_directory.mkdir(mode=0o500)
    try:
        if os.access(crash_directory, os.W_OK):
            pytest.skip("root writes any directory")
        written = crash.write(_raised(KeyError("x")), words="status", now=NOW)
    finally:
        crash_directory.chmod(0o750)
    assert written.path is None and written.reason == f"{crash_directory}: Permission denied"


def test_a_read_only_command_writes_it_inside_its_scope_only(crash_directory: Path) -> None:
    """``readonly.allowing_crash``: the directory, a crash file and the pruning; nothing else, and
    nothing once the scope ends."""
    crash_directory.mkdir()
    base = NOW.timestamp() - 1_000
    for i in range(crash.KEEP):
        _ours(crash_directory, f"20261208-{i:04d}-status.txt", at=base + i)
    readonly.enter("status")
    try:
        written = crash.write(_raised(KeyError("x")), words="status", now=NOW)
        assert written.path is not None and readonly.refusals == []
        assert len(list(crash_directory.iterdir())) == crash.KEEP           # the oldest one went
        # Outside the scope, the same directory is refused: a file there, a removal, its mode.
        with pytest.raises(PermissionError):
            open(crash_directory / "20261209-0500-status.txt", "x")
        with pytest.raises(PermissionError):
            os.remove(written.path)
        # Inside it, only a crash file's name: no other file, no truncation, no rename.
        with readonly.allowing_crash(crash_directory, crash.NAME):
            with pytest.raises(PermissionError):
                open(crash_directory / "notes.txt", "x")
            with pytest.raises(PermissionError):
                open(written.path, "w")
            with pytest.raises(PermissionError):
                os.rename(written.path, crash_directory / "20261209-0412-other.txt")
            with pytest.raises(PermissionError):
                os.mkdir(crash_directory.parent / "elsewhere")
    finally:
        readonly.leave()
        refused = [r.what for r in readonly.refusals]
        readonly.refusals.clear()
    assert len(refused) == 6 and Path(written.path).is_file()


def test_a_bug_never_asks_to_run_it_again() -> None:
    from dsql_fallback_replicator.errors import ReplicatorError
    from dsql_fallback_replicator.runnable import Command, dfr

    def made(**kwargs: Any) -> ReplicatorError:
        return crash.bug(ReplicatorError("unexpected internal error: a bug in dfr"), **kwargs)

    wrote = made(written=crash.Written("/var/log/x.txt"), write=True, stands=dfr("rollback", "--dry-run"))
    assert (wrote.action, wrote.commands) == (crash.NOT_AGAIN, (dfr("rollback", "--dry-run"),))
    assert (wrote.then_note, wrote.then_commands) == (crash.ATTACH, (dfr("--version", "--verbose"),))
    assert (wrote.trace, wrote.trace_text, wrote.kind) == ("/var/log/x.txt", None, "internal")
    read = made(written=crash.Written(None, "no /var/log here", "report"), write=False, stands=Command("dfr"))
    assert (read.action, read.commands, read.then_note) == (crash.ATTACH_BELOW, (dfr("--version", "--verbose"),), None)
    assert (read.trace, read.trace_text) == ("not written (no /var/log here)", "report")
    # No report either (its own failure): nothing below to attach.
    none = made(written=crash.Written(None, "its report failed: LookupError"), write=False, stands=Command("dfr"))
    assert (none.action, none.trace_text) == (crash.ATTACH_NONE, "")
