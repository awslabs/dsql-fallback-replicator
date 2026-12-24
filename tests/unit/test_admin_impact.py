# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Commands that skip, replace or delete data say what they would do before they act.

`admin checkpoint reset` used to refuse with "records before the new position are not applied
again" and nothing else: which shards moved forward (changes skipped for good) and which moved
back (changes read again, harmless under last-writer-wins) was left to the operator. Now it
previews (D14): in a terminal it then asks for ``yes`` (D35), without one it exits 0 with the
command and ``--yes``. The database-side previews (snapshot, meta reset, dlq purge) are covered
against real databases in tests/integration.
"""

from __future__ import annotations

import io
import json
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, Optional

import pytest

from dsql_fallback_replicator.cli import admin_checkpoint
from dsql_fallback_replicator.cli.report import render_text
from dsql_fallback_replicator.errors import ReplicatorError
from dsql_fallback_replicator.source.aws import KinesisStreamInfo
from dsql_fallback_replicator.source.retention import ShardProgress

from .runnable_checks import rendered_problems
from .test_frozen_target import NOW, FakeDb, Target, config, lease


@dataclass
class Reset:
    code: int
    text: str
    resets: list[str]
    notes: list[dict[str, Any]] = field(default_factory=list)       # init_record.note_reset's keywords


class Tty(io.StringIO):
    def isatty(self) -> bool:
        return True


def _reset(monkeypatch: pytest.MonkeyPatch, progress: dict[str, ShardProgress], *, yes: bool,
           answers: Optional[str] = None, states: Optional[list[Any]] = None, started: bool = True,
           stdin: Optional[io.StringIO] = None, no_prompt: bool = False, **options: Any) -> Reset:
    """``answers``: what a terminal types (None: no terminal, a pipe); ``stdin``: a pipe's input."""
    target = Target(states=states or [lease()])
    resets: list[str] = []
    notes: list[dict[str, Any]] = []
    monkeypatch.setattr(admin_checkpoint.schema, "require_current", lambda db: None)
    monkeypatch.setattr(admin_checkpoint.lease, "read_state", target.read_state)
    monkeypatch.setattr(admin_checkpoint.stream_identity, "expected_identity", lambda cfg, info: "id")
    monkeypatch.setattr(admin_checkpoint.stream_identity, "read_identity", lambda db: "id")
    monkeypatch.setattr(admin_checkpoint.stream_identity, "mismatch_error", lambda a, b: None)
    monkeypatch.setattr(admin_checkpoint.checkpoint, "load_progress", lambda db: progress)
    monkeypatch.setattr(admin_checkpoint.checkpoint, "remove_except", lambda db, ids: 0)
    monkeypatch.setattr(admin_checkpoint.checkpoint, "reset",
                        lambda db, shard, position, at: resets.append(shard.shard_id))
    monkeypatch.setattr(admin_checkpoint.init_record, "replication_started", lambda db: started)
    monkeypatch.setattr(admin_checkpoint.init_record, "note_reset", lambda db, **kw: notes.append(kw))
    monkeypatch.setattr(admin_checkpoint, "_db_now", lambda db: NOW)
    services = SimpleNamespace(
        kinesis=lambda cfg: SimpleNamespace(list_shards=lambda: [SimpleNamespace(shard_id=s) for s in progress]),
        aws=SimpleNamespace(kinesis_stream=lambda arn: KinesisStreamInfo(arn, "ACTIVE", NOW, 168)),
        open_target=lambda cfg, admin=False: FakeDb(target))
    # A terminal is judged as run_reset judges it (stdin and stdout are terminals), not passed in.
    if no_prompt:
        monkeypatch.setenv("DFR_NO_PROMPT", "1")
    else:
        monkeypatch.delenv("DFR_NO_PROMPT", raising=False)
    out = Tty() if answers is not None or stdin is not None else io.StringIO()
    stdin = stdin if stdin is not None else Tty(answers) if answers is not None else io.StringIO()
    arguments: dict[str, Any] = {"shards": [], "all_shards": True, "to": None, "to_timestamp": None,
                                 "acknowledge_stream_replaced": False, **options}
    code = admin_checkpoint.run_reset(config(), services, yes=yes, out=out,  # type: ignore[arg-type]
                                      stdin=stdin, **arguments)
    return Reset(code, out.getvalue(), resets, notes)


PROGRESS = {"shard-0": ShardProgress("shard-0", last_arrival_at=NOW - timedelta(minutes=30)),
            "shard-1": ShardProgress("shard-1", last_arrival_at=NOW - timedelta(minutes=5)),
            "shard-2": ShardProgress("shard-2")}


def test_checkpoint_reset_previews_which_shards_skip_changes_and_exits_2(monkeypatch: pytest.MonkeyPatch) -> None:
    """Exit 2, as every write that only previewed (S5's 0 removed: the benchmark review of
    2026-12-09, rank 10); declined at the question stays 0."""
    at = (NOW - timedelta(minutes=10)).isoformat()
    done = _reset(monkeypatch, PROGRESS, yes=False, to_timestamp=at)
    assert done.code == 2 and done.resets == [] and done.notes == []        # nothing changed
    lines = done.text.splitlines()
    # Line 1 the dry run and why (the 2026-12-18 skeleton), the preview's verdict under it; no
    # More: line (no screen points to --verbose).
    assert lines[:2] == ["dry run: nothing changed (no terminal to ask in)", "checkpoint reset would move 3 shards"]
    assert lines[2].startswith("  ! shards   3 shards move to ")
    assert lines[3:5] == ["  ! skipped  shard-0 (20m) moves forward: the changes that arrived in",
                          "             between are never applied"]
    assert lines[-3:] == ["", "next: [host] reset them:",           # the offer alone: a dry run (G06)
                          f"    dfr admin checkpoint reset --all --to {at} --yes"]


def test_checkpoint_reset_shows_each_shard_with_verbose(monkeypatch: pytest.MonkeyPatch) -> None:
    at = (NOW - timedelta(minutes=10)).isoformat()
    done = _reset(monkeypatch, PROGRESS, yes=False, to_timestamp=at, verbose=True)
    lines = done.text.splitlines()
    shard_lines = [line.strip() for line in lines if line.strip().startswith("shard-")]
    assert shard_lines[0].startswith("shard-0  moves forward 20m: changes that arrived")
    assert any(line.startswith("shard-1  moves back 5m: read again from ") for line in shard_lines)
    assert any(line.startswith("shard-2  no position yet: starts at ") for line in shard_lines)
    assert not any(line.startswith("More:") for line in lines)


def test_checkpoint_reset_to_the_trim_horizon_only_reads_again(monkeypatch: pytest.MonkeyPatch) -> None:
    progress = {"shard-0": ShardProgress("shard-0", last_arrival_at=NOW - timedelta(minutes=30))}
    # The oldest record is the real clock less the retention, not the fixed NOW (set when the module
    # loaded, minutes behind in a long run): the minute of the call's start or of its end.
    before = datetime.now(timezone.utc)
    done = _reset(monkeypatch, progress, yes=False, to="trim-horizon")
    after = datetime.now(timezone.utc)
    assert done.resets == [] and "skipped" not in done.text
    assert " ".join(line.strip() for line in done.text.splitlines()[2:4]) in {
        f"! shards  1 shard moves to the oldest record Kinesis holds (about {oldest:%Y-%m-%d %H:%M} UTC)"
        for oldest in (before - timedelta(hours=168), after - timedelta(hours=168))}
    verbose = _reset(monkeypatch, progress, yes=False, to="trim-horizon", verbose=True)
    assert ("shard-0  moves back to the oldest record Kinesis holds: changes since then are read again; those "
            "already applied are skipped") in " ".join(line.strip() for line in verbose.text.splitlines())
    done = _reset(monkeypatch, progress, yes=True, to="trim-horizon")
    assert done.resets == ["shard-0"] and "moves back" not in done.text     # with --yes it acts, as before


def test_in_a_terminal_it_resets_only_when_yes_is_typed(monkeypatch: pytest.MonkeyPatch) -> None:
    done = _reset(monkeypatch, PROGRESS, yes=False, answers="yes\n", to="trim-horizon")
    assert done.code == 0 and done.resets == ["shard-0", "shard-1", "shard-2"]
    assert "Type yes to reset them (Enter cancels): " in done.text and "reset them, confirmed" not in done.text
    assert done.notes == [{"started_before": True, "at": NOW}]               # P0 still-open #21
    for typed in ("y\n", "\n", ""):
        declined = _reset(monkeypatch, PROGRESS, yes=False, answers=typed, to="trim-horizon")
        assert (declined.code, declined.resets, declined.notes) == (0, [], [])
        # The cancel says what it got, then how to go ahead after all (the 2026-12-18 skeleton).
        got = "got no answer" if not typed else "got an empty line" if typed == "\n" else 'got "y"'
        assert declined.text.endswith("Type yes to reset them (Enter cancels): " + ("\n" if not typed else "")
                                      + f"cancelled: nothing changed ({got}, not yes)\n\n"
                                      "next: [host] to go ahead after all, run it again:\n"
                                      "    dfr admin checkpoint reset --all --to oldest\n")


def test_a_pipe_into_a_terminal_or_dfr_no_prompt_previews_instead_of_asking(monkeypatch: pytest.MonkeyPatch) -> None:
    """``echo yes | dfr admin checkpoint reset …`` and the transient units never answer the question."""
    piped = _reset(monkeypatch, PROGRESS, yes=False, to="trim-horizon", stdin=io.StringIO("yes\n"))
    assert (piped.code, piped.resets, piped.notes) == (2, [], [])
    assert piped.text.startswith("dry run: nothing changed (") and "Type yes" not in piped.text
    unit = _reset(monkeypatch, PROGRESS, yes=False, answers="yes\n", to="trim-horizon", no_prompt=True)
    assert (unit.code, unit.resets) == (2, []) and unit.text.startswith("dry run: nothing changed (")


def test_with_yes_it_asks_nothing_and_notes_the_reset(monkeypatch: pytest.MonkeyPatch) -> None:
    done = _reset(monkeypatch, PROGRESS, yes=True, answers="", to="trim-horizon", started=False)
    assert done.resets == ["shard-0", "shard-1", "shard-2"] and "Type yes" not in done.text
    assert done.notes == [{"started_before": False, "at": NOW}]
    assert done.text.splitlines() == [
        "done: 3 shards reset; they start at the oldest record Kinesis holds",
        "  ! changes  changes that left Kinesis before its oldest record are not",
        "             read again",
        "             → if any may be missing, make every table equal to DSQL once",
        "               replication is on:",
        "    dfr admin resync --all",
        "",                                             # one blank line before next: (R-D)
        "next: [host] start replication:",
        "    dfr start"]


def test_a_reset_to_a_time_names_only_the_start(monkeypatch: pytest.MonkeyPatch) -> None:
    at = (NOW - timedelta(minutes=10)).isoformat()
    done = _reset(monkeypatch, PROGRESS, yes=True, to_timestamp=at)
    assert done.text.splitlines()[0].startswith("done: 3 shards reset; they start at ")
    assert done.text.splitlines()[-2:] == ["next: [host] start replication:", "    dfr start"]
    assert "admin resync" not in done.text


def test_the_preview_as_json_is_a_dry_run(monkeypatch: pytest.MonkeyPatch) -> None:
    done = _reset(monkeypatch, PROGRESS, yes=False, to="trim-horizon", as_json=True)
    document = json.loads(done.text)
    assert done.code == 2 and done.resets == [] and document["exit_code"] == 2 and document["ok"] is False
    assert document["verdict"] == "dry run: nothing changed; checkpoint reset would move 3 shards"
    # It carries its confirmation on purpose: marked so (S4).
    assert document["next"]["commands"] == [{"text": "dfr admin checkpoint reset --all --to oldest --yes",
                                             "where": "host", "confirmed": True}]


def test_a_reset_is_refused_while_replication_is_on(monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(ReplicatorError, match="refused: replication is on") as refused:
        _reset(monkeypatch, PROGRESS, yes=True, states=[lease(running=True)], to="trim-horizon")
    assert [c.text for c in refused.value.commands] == ["dfr stop"]


def test_replication_started_while_the_question_waited_refuses_the_reset(monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(ReplicatorError, match="refused: replication is on"):
        _reset(monkeypatch, PROGRESS, yes=False, answers="yes\n", states=[lease(), lease(running=True)],
               to="trim-horizon")


def test_after_a_stream_replacement_replication_starts_then_every_table_is_reloaded_and_nothing_follows() -> None:
    """D48: no then: block (v2's alarm redeploy line) after --accept-stream-replaced --yes."""
    streams = SimpleNamespace(cdc_stream_id="abcd2345efgh6789ijkl0mnopq",
                              kinesis_arn="arn:aws:kinesis:ap-northeast-2:111122223333:stream/dfr",
                              kinesis_created_at=NOW)
    shards = [SimpleNamespace(shard_id=f"shard-{i}") for i in range(4)]
    report = admin_checkpoint.done_report(shards, None, removed=2, streams=streams, frozen=False)
    assert report.verdict_line == ("reset 4 shards: they start at the oldest record Kinesis holds; the current "
                                   "streams are recorded")
    assert (report.next_note, [c.text for c in report.next]) == (
        "start replication, then make every table equal to DSQL (changes between the two streams never arrived)",
        ["dfr start", "dfr admin resync --all"])
    text = render_text(report)
    # One next:, its first step (the 2026-12-18 skeleton); the reload after it is a row to see,
    # with its command, as after a reset to the oldest record.
    assert text.splitlines() == [
        "done: 4 shards reset; they start at the oldest record Kinesis holds",
        "  ! changes  changes between the two streams never arrived",
        "             → make every table equal to DSQL once replication is on:",
        "    dfr admin resync --all",
        "",
        "next: [host] start replication:",
        "    dfr start"]
    assert "then:" not in text and "alarm" not in text.lower() and "More:" not in text
    # dfr start asks, so in the full rendering the resync is a block of its own under then: with
    # what it does (the asking-last rule), and that block is the last.
    full = render_text(report, verbose=True)
    assert full.endswith("    dfr start\nthen: load every table from DSQL:\n    dfr admin resync --all"), full
    assert full.count("then:") == 1 and "alarm" not in full.lower()
    assert "removed" in render_text(report, verbose=True)        # the old shards' checkpoints, with --verbose


def test_the_preview_of_a_stream_replacement_names_both_streams() -> None:
    shards = [SimpleNamespace(shard_id=f"shard-{i}") for i in range(4)]
    report = admin_checkpoint.preview_report(shards, {}, None, replaced=True,
                                             streams=("wxyz2345abcd6789efgh0ijklm", "abcd2345efgh6789ijkl0mnopq"),
                                             retention_hours=168, now=NOW)
    assert [(c.state, c.label, c.detail) for c in report.checks] == [
        ("warn", "stream", "the recorded streams become wxyz2345abcd6789efgh0ijklm → abcd2345efgh6789ijkl0mnopq"),
        ("warn", "shards", f"4 shards start at the oldest record Kinesis holds (about "
                           f"{NOW - timedelta(hours=168):%Y-%m-%d %H:%M} UTC): the old stream's positions do not "
                           "apply")]
    assert report.verdict_line == "checkpoint reset would move 4 shards to the new stream"


# --------------------------------------------------------------------------- the time grammar (STYLE rule 38)


def _refused_on_the_command_line(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
                                 words: list[str]) -> tuple[int, str]:
    """``words`` given to the program under the wrapper: its exit and standard error. The command
    never runs: the time is refused as the words are parsed, before the configuration or AWS."""
    from dsql_fallback_replicator.cli import main

    def never(*args: Any, **kwargs: Any) -> int:
        raise AssertionError("the command ran")

    monkeypatch.setenv("DFR_WRAPPER", "1")
    monkeypatch.setenv("NO_COLOR", "1")
    monkeypatch.setattr(admin_checkpoint, "run_reset", never)
    monkeypatch.setattr(admin_checkpoint, "run_replay", never)
    with pytest.raises(SystemExit) as caught:
        main.main(["c.yaml", *words])
    captured = capsys.readouterr()
    assert captured.out == ""
    return int(caught.value.code or 0), captured.err


def test_checkpoint_reset_takes_the_time_as_dfr_shows_it(monkeypatch: pytest.MonkeyPatch) -> None:
    """The benchmark review of 2026-12-09, other10: --to took ISO 8601 only, never the time dfr's
    screens show. Both forms of one moment give the same plan; the --yes line hands back the time as
    it was typed."""
    moment = (NOW - timedelta(minutes=10)).replace(second=0)
    shown, iso = f"{moment:%Y-%m-%d %H:%M} UTC", f"{moment:%Y-%m-%dT%H:%M:%S}Z"
    by_screen = _reset(monkeypatch, PROGRESS, yes=False, to_timestamp=shown)
    by_iso = _reset(monkeypatch, PROGRESS, yes=False, to_timestamp=iso)
    plan = [text.split("\nnext:")[0] for text in (by_screen.text, by_iso.text)]
    assert by_screen.code == by_iso.code == 2 and plan[0] == plan[1] and "would move 3 shards" in plan[0]
    assert f'    dfr admin checkpoint reset --all --to "{shown}" --yes' in by_screen.text
    from dsql_fallback_replicator.cli.main import parse_args

    assert parse_args(["c.yaml", "admin", "checkpoint", "reset", "--all", "--to", shown]).to == shown


def test_a_time_with_no_timezone_is_refused_with_the_same_command_in_utc(
        monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    """D2: never read as UTC. other11: it said ``'…' has no timezone: add Z or +09:00`` under a
    usage line. Now the value, and the same command with the time in UTC and without --yes (a line
    with --yes would move the checkpoints without the preview); exit 2, no usage line."""
    code, err = _refused_on_the_command_line(
        monkeypatch, capsys, ["admin", "checkpoint", "reset", "--all", "--to", "2026-12-03 04:59", "--yes"])
    assert code == 2
    assert err == ('error: --to "2026-12-03 04:59" has no timezone\n\n'
                   # What it takes the time for (D-UX-7): dfr added UTC to it, and converted nothing;
                   # one line under its tag (the 2026-12-18 skeleton).
                   "next: [host] if it is UTC as on dfr's screens (else give its offset):\n"
                   '    dfr admin checkpoint reset --all --to "2026-12-03 04:59 UTC"\n')
    # --to=VALUE, its other options kept, in their order.
    code, err = _refused_on_the_command_line(
        monkeypatch, capsys, ["admin", "checkpoint", "reset", "--shard", "s-1", "--to=2026-12-03T04:59", "-v"])
    assert code == 2 and err.endswith('    dfr admin checkpoint reset --shard s-1 --to "2026-12-03 04:59 UTC" -v\n')
    assert "usage:" not in err and "+09:00" not in err and "2026-11-" not in err
    assert rendered_problems(err, strict_width=True, tolerate=()) == []


@pytest.mark.parametrize(("given", "says"), [
    ("20261209", "error: --to 20261209 is a number, not a time"),
    ("latest", "error: --to latest is not a time dfr reads"),
    ("04:59 UTC", 'error: --to "04:59 UTC" has no date'),
    ("2026-02-30 04:59 UTC", 'error: --to "2026-02-30 04:59 UTC" is not a real date and time'),
])
def test_a_time_reset_cannot_read_names_oldest_and_the_example(
        monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], given: str, says: str) -> None:
    code, err = _refused_on_the_command_line(monkeypatch, capsys,
                                             ["admin", "checkpoint", "reset", "--all", "--to", given])
    assert code == 2
    assert err == f"{says}\n\nnext: give oldest, or a date and a time, e.g. 2026-12-03 04:59 UTC\n"


def test_an_in_process_reset_refuses_a_time_with_no_timezone_before_any_aws_call() -> None:
    """``run_reset`` reads the time with the same grammar (the command line has it checked): its
    refusal's next: is the same command in UTC, without --yes, and nothing was asked of AWS."""
    services = SimpleNamespace()       # any call to Kinesis or the target would fail
    with pytest.raises(ReplicatorError) as refused:
        admin_checkpoint.run_reset(config(), services, shards=["s-1"], all_shards=False,  # type: ignore[arg-type]
                                   to=None, to_timestamp="2026-12-03T04:59", yes=True,
                                   acknowledge_stream_replaced=False, out=io.StringIO())
    assert refused.value.what == "--to 2026-12-03T04:59 has no timezone" and refused.value.exit_code == 2
    assert [c.text for c in refused.value.commands] == [
        'dfr admin checkpoint reset --shard s-1 --to "2026-12-03 04:59 UTC"']
