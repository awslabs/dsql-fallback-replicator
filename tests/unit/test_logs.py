# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""run's JSON log: the key order, and the priority journald reads when stdout is the journal; and
the view ``dfr logs`` gives a person of it (``logs.render_journal``)."""

from __future__ import annotations

import io
import json
import logging
import os
from collections.abc import Iterator
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pytest

from dsql_fallback_replicator import logs


def _journal(stream: Any) -> dict[str, str]:
    """The JOURNAL_STREAM systemd would set for ``stream``."""
    found = os.fstat(stream.fileno())
    return {"JOURNAL_STREAM": f"{found.st_dev}:{found.st_ino}"}


def test_the_journal_is_detected_by_its_device_and_inode(tmp_path: Path) -> None:
    with open(tmp_path / "journal", "w") as journal, open(tmp_path / "other", "w") as other:
        assert logs.to_journal(journal, _journal(journal)) is True
        assert logs.to_journal(other, _journal(journal)) is False      # a pipe or a file of its own
        assert logs.to_journal(journal, {}) is False
        assert logs.to_journal(journal, {"JOURNAL_STREAM": "garbage"}) is False
    assert logs.to_journal(io.StringIO(), {"JOURNAL_STREAM": "1:2"}) is False      # no file at all


def test_detection_reads_the_environment_by_default(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    with open(tmp_path / "journal", "w") as journal:
        monkeypatch.setenv("JOURNAL_STREAM", _journal(journal)["JOURNAL_STREAM"])
        assert logs.to_journal(journal) is True
        monkeypatch.delenv("JOURNAL_STREAM")
        assert logs.to_journal(journal) is False


@pytest.mark.parametrize(("level", "prefix"), [
    (logging.CRITICAL, "<3>"), (logging.ERROR, "<3>"), (logging.WARNING, "<4>"), (logging.INFO, "<6>"),
    (logging.DEBUG, "<7>"), (5, "<7>"),
])
def test_journal_prefix(level: int, prefix: str) -> None:
    assert logs.journal_prefix(level) == prefix


def test_lines_to_the_journal_carry_their_priority(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """journalctl -p err (dfr logs --errors) finds only the lines that start with <3>."""
    path = tmp_path / "journal"
    with open(path, "w") as journal:
        monkeypatch.setenv("JOURNAL_STREAM", _journal(journal)["JOURNAL_STREAM"])
        log = logs.configure_logging("DEBUG", journal)
        logs.event(log, logging.ERROR, "run stopped after a fatal error", code=2)
        log.warning("slow")
        log.info("replicator started")
        log.debug("detail")
    rows = path.read_text().splitlines()
    assert [row[:3] for row in rows] == ["<3>", "<4>", "<6>", "<7>"]
    first = json.loads(rows[0][3:])
    assert (first["level"], first["msg"], first["code"]) == ("ERROR", "run stopped after a fatal error", 2)


def test_other_streams_get_plain_json() -> None:
    out = io.StringIO()
    logs.configure_logging("INFO", out).error("boom")
    assert out.getvalue().startswith('{"level": "ERROR", "msg": "boom", "ts": ')


def test_journal_can_be_forced_either_way(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    out = io.StringIO()
    logs.configure_logging("INFO", out, journal=True).error("boom")
    assert out.getvalue().startswith('<3>{"level": "ERROR"')
    with open(tmp_path / "journal", "w") as journal:
        monkeypatch.setenv("JOURNAL_STREAM", _journal(journal)["JOURNAL_STREAM"])
        logs.configure_logging("INFO", journal, journal=False).error("boom")
    assert (tmp_path / "journal").read_text().startswith("{")


def test_the_keys_come_in_the_order_level_msg_ts_logger_then_the_fields() -> None:
    out = io.StringIO()
    log = logs.configure_logging("INFO", out)
    logs.event(logs.get_logger("apply"), logging.INFO, "applied", table="app.orders", rows=3)
    try:
        raise ValueError("bad")
    except ValueError:
        log.exception("failed")
    first, second = (json.loads(row) for row in out.getvalue().splitlines())
    assert list(first) == ["level", "msg", "ts", "logger", "table", "rows"]
    assert first["logger"] == "dsql_fallback_replicator.apply"
    assert list(second) == ["level", "msg", "ts", "logger", "exc"]
    assert "ValueError: bad" in second["exc"]


def test_the_journal_line_is_still_redacted() -> None:
    out = io.StringIO()
    log = logs.configure_logging("INFO", out, journal=True)
    logs.event(log, logging.ERROR, "login failed for password=hunter2", dsn="postgresql://u:hunter2@h/db")
    assert "hunter2" not in out.getvalue() and out.getvalue().startswith("<3>")


# --------------------------------------------------------------------------- dfr logs, for a person (S15)

NOW = datetime(2026, 12, 7, 2, 0, tzinfo=timezone.utc)
AT = "2026-12-07T01:49:39.478+00:00"


def _entry(message: Any, *, priority: str = "6", at_us: int = 1_796_608_179_478_000) -> str:
    """One line of ``journalctl -o json``: MESSAGE is what run wrote, without journald's <N>;
    ``at_us`` is the journal's time, 2026-12-07 01:49:39.478 UTC."""
    return json.dumps({"__REALTIME_TIMESTAMP": str(at_us), "PRIORITY": priority, "MESSAGE": message,
                       "_SYSTEMD_UNIT": "dsql-fallback-replicator.service"})


def _record(level: int, message: str, *, ts: str = AT, **fields: Any) -> str:
    """A record as run writes it, its time made ``ts``."""
    out = io.StringIO()
    logs.event(logs.configure_logging("DEBUG", out, journal=False), level, message, **fields)
    found = json.loads(out.getvalue())
    found["ts"] = ts
    return json.dumps(found)


def _view(*lines: str) -> list[str]:
    out = io.StringIO()
    assert logs.render_journal(iter([line + "\n" for line in lines]), out, now=lambda: NOW) == 0
    return out.getvalue().splitlines()


def test_each_record_is_a_line_the_message_first_then_its_fields() -> None:
    """The journal keeps run's JSON; a person reads the time, the level, the message and the
    fields, without the logger and the second time stamp (the 2026-12-07 output review, S15)."""
    assert datetime.fromtimestamp(1_796_608_179.478, timezone.utc).isoformat(timespec="milliseconds") == AT
    lines = _view(_entry(_record(logging.ERROR, "run stopped after a fatal error", code=2), priority="3"),
                  _entry(_record(logging.INFO, "applied", table="app.orders", rows=3)),
                  _entry(_record(logging.WARNING, "slow apply", table="app.orders", note="a hold, then a retry",
                                 ok=True, extra=None), priority="4"))
    assert lines == ["01:49:39 UTC  ERROR  run stopped after a fatal error · code=2",
                     "01:49:39 UTC  INFO   applied · table=app.orders rows=3",
                     "01:49:39 UTC  WARN   slow apply · table=app.orders",
                     '                     note="a hold, then a retry" ok=true extra=null']      # a value whole
    assert all(len(line) <= 76 for line in lines)


def test_the_time_is_todays_without_a_date_and_another_days_with_it() -> None:
    assert _view(_entry(_record(logging.INFO, "applied")),
                 _entry(_record(logging.INFO, "applied", ts="2026-12-06T23:59:58.001+00:00"))) == [
        "01:49:39 UTC  INFO   applied", "2026-12-06 23:59:58 UTC  INFO   applied"]
    # Not one of run's records: the journal's own time.
    assert _view(_entry("Started dsql-fallback-replicator.service."))[0].startswith("01:49:39 UTC  INFO   Started")


def test_a_long_record_wraps_under_its_message_and_a_traceback_follows_it() -> None:
    out = io.StringIO()
    log = logs.configure_logging("INFO", out, journal=False)
    try:
        raise ValueError("bad")
    except ValueError:
        log.exception("failed")
    failed = json.loads(out.getvalue())
    failed["ts"] = AT
    lines = _view(_entry(_record(logging.ERROR, "a batch failed and goes to the dead-letter queue after its retries",
                                 table="app.orders", shard="shardId-000000000002", attempts=5)),
                  _entry(json.dumps(failed)))
    assert lines[:3] == ["01:49:39 UTC  ERROR  a batch failed and goes to the dead-letter queue after",
                         "                     its retries · table=app.orders",
                         "                     shard=shardId-000000000002 attempts=5"]
    assert lines[3] == "01:49:39 UTC  ERROR  failed"
    assert lines[4] == " " * 21 + "Traceback (most recent call last):" and lines[-1] == " " * 21 + "ValueError: bad"


def test_other_lines_keep_their_text_with_the_journals_time_and_priority() -> None:
    """systemd's own lines, and an error block on standard error (each line priority 3): as they
    are, a command of the block whole, so that it can be copied; a line that is not JSON as it is."""
    command = "    dfr status --verbose --and-a-very-long-option-list-that-goes-past-the-screen"
    lines = _view(_entry("Started dsql-fallback-replicator.service - dsql-fallback-replicator."),
                  _entry("error: cannot connect to the target", priority="3"), _entry(command, priority="3"),
                  _entry([0x62, 0x61, 0x64, 0xFF], priority="4"), "not json at all", "")
    assert lines == ["01:49:39 UTC  INFO   Started dsql-fallback-replicator.service -",
                     "                     dsql-fallback-replicator.",
                     "01:49:39 UTC  ERROR  error: cannot connect to the target",
                     f"01:49:39 UTC  ERROR  {command}",
                     "01:49:39 UTC  WARN   bad�",
                     "not json at all"]


def test_a_background_resync_s_lines_say_so_after_the_level() -> None:
    """other31 (batch D's D24): run's lines and a background resync's are in one list; the
    resync's read ``resync · `` after the level, the lines under them hang after it."""
    from dsql_fallback_replicator import systemd

    assert logs.RESYNC_UNIT == systemd.RESYNC_UNIT
    resync = json.loads(_entry(_record(logging.INFO, "resync table done", table="app.orders", rows=1_204_331)))
    resync["_SYSTEMD_UNIT"] = "dsql-fallback-replicator-resync.service"
    lines = _view(_entry(_record(logging.INFO, "batch applied", rows=12)), json.dumps(resync))
    assert lines == ["01:49:39 UTC  INFO   batch applied · rows=12",
                     "01:49:39 UTC  INFO   resync · resync table done · table=app.orders",
                     "                              rows=1204331"]


def test_a_message_journalctl_did_not_give_whole_says_where_it_is() -> None:
    """journalctl -o json writes null for a field of 4 KiB or more without --all (the wrapper
    passes it): a fatal error's traceback is just that record, which --errors is for, so it never
    shows as an empty line. A MESSAGE given twice is a list of strings: both are shown."""
    assert _view(_entry(None, priority="3"), _entry(["first", "second"])) == [
        f"01:49:39 UTC  ERROR  {logs.TOO_LONG}", "01:49:39 UTC  INFO   first second"]
    assert all(len(line) <= 76 for line in _view(_entry(None)))


def test_control_characters_in_a_message_are_shown_as_escapes() -> None:
    [line] = _view(_entry(_record(logging.INFO, "key \x1b[2Jcleared")))
    assert "\x1b" not in line and line.endswith("INFO   key \\x1b[2Jcleared")


def test_follow_gets_each_line_as_it_comes() -> None:
    """dfr logs -f: journalctl -f -o json through a pipe; each line is shown and flushed before
    the next one is read, and Ctrl-C ends it without a word."""
    seen: list[str] = []

    class Out(io.StringIO):
        def flush(self) -> None:
            seen.append(self.getvalue())

    def follow() -> Iterator[str]:
        yield _entry(_record(logging.INFO, "replicator started")) + "\n"
        assert seen and seen[-1].endswith("replicator started\n")      # shown before the next arrives
        yield _entry(_record(logging.INFO, "applied", rows=1)) + "\n"
        raise KeyboardInterrupt

    out = Out()
    assert logs.render_journal(follow(), out, now=lambda: NOW) == 0
    assert out.getvalue().splitlines() == ["01:49:39 UTC  INFO   replicator started",
                                           "01:49:39 UTC  INFO   applied · rows=1"]


def test_a_pager_that_quit_ends_it_quietly() -> None:
    class Closed(io.StringIO):
        def write(self, text: str) -> int:
            raise BrokenPipeError

    assert logs.render_journal(iter([_entry("x") + "\n"]), Closed(), now=lambda: NOW) == 0


def test_the_wrappers_render_reads_standard_input(monkeypatch: pytest.MonkeyPatch,
                                                  capsys: pytest.CaptureFixture[str]) -> None:
    """dfr logs --render (the wrapper's, hidden): nothing read but standard input, the view on stdout."""
    from dsql_fallback_replicator.cli.main import main

    monkeypatch.setenv("DFR_ACTIVITY", "off")
    monkeypatch.setattr("sys.stdin", io.StringIO(_entry(_record(logging.ERROR, "run stopped", code=2)) + "\n"))
    assert main(["/nonexistent/config.yaml", "logs", "--render"]) == 0
    captured = capsys.readouterr()
    assert captured.out.endswith("  ERROR  run stopped · code=2\n") and captured.err == ""


# --------------------------------------------------------------------------- G09 of the 2026-12-18 redesign

_ALIVE = {"owner": "<owner>", "verdict": "READY", "received_1m": 10, "applied_1m": 10, "lww_skipped_1m": 0,
          "max_millis_behind": 0, "canary_lag_seconds": 1.7, "dlq_pending": 0, "hold": 0, "incomplete_tx": 0,
          "record_balance": 0, "workers": 4}


def test_the_heartbeat_is_one_line_its_verdict_and_lag_first() -> None:
    """run's minute heartbeat (``alive``) took four lines a minute: one now, the fields that say
    most first (the verdict, the canary's lag) while they fit 76 cells, `` …`` where some are left
    out (``dfr logs -o cat`` shows every field). Another day's has its date, and fewer fields."""
    assert logs.HEARTBEAT == "alive" and logs.HEARTBEAT_ORDER[:2] == ("verdict", "canary_lag_seconds")
    lines = _view(_entry(_record(logging.INFO, "alive", **_ALIVE)),
                  _entry(_record(logging.INFO, "alive", ts="2026-12-06T23:59:58.001+00:00", **_ALIVE)),
                  _entry(_record(logging.INFO, "alive", verdict="READY", workers=4)),
                  _entry(_record(logging.WARNING, "alive", verdict="DEGRADED", canary_lag_seconds=12.5,
                                 dlq_pending=3), priority="4"))
    assert lines == ["01:49:39 UTC  INFO   alive · verdict=READY canary_lag_seconds=1.7 …",
                     "2026-12-06 23:59:58 UTC  INFO   alive · verdict=READY …",
                     "01:49:39 UTC  INFO   alive · verdict=READY workers=4",          # all fit: no …
                     "01:49:39 UTC  WARN   alive · verdict=DEGRADED canary_lag_seconds=12.5 …"]
    assert all(len(line) <= 76 for line in lines)


def test_a_field_with_spaces_too_long_for_its_line_breaks_at_them() -> None:
    """A field is kept on one line with its key (the glue) only when it fits the room after the
    message's column; a longer one (the target's engine and host) breaks at its own spaces, and a
    word longer than the line stays whole on its own line, never cut."""
    host = "dfr-handson-fallback.cluster-example0hash.ap-northeast-2.rds.amazonaws.com:3306"
    lines = _view(_entry(_record(logging.INFO, "replicator started", target=f"aurora-mysql {host}", workers=4)))
    assert lines == ['01:49:39 UTC  INFO   replicator started · target="aurora-mysql',
                     f'                     {host}"',
                     "                     workers=4"]
