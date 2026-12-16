"""The → notes of status's reasons are at most 2 lines (V2-10 c of the 2026-12-09 visual style v2).

A note says what to do; the explanation is the cited guide's. Measured where status prints it at
the widest label: the text column 20 (4 + ``status_cmd.MAX_LABEL`` + 2), within 76 columns, with
the commands of the reason's first block (``status_cmd._item_lines``: ``output.steps``; the admin
shell's group of stream_failed, and what follows a command that asks, go under ``then:``, which is
no part of the note)."""

from __future__ import annotations

from typing import Any

import pytest

from dsql_fallback_replicator.cli import status_cmd
from dsql_fallback_replicator.cli.output import command_lines, steps
from dsql_fallback_replicator.supervisor import health

COLUMN = 4 + status_cmd.MAX_LABEL + 2
WIDTH = 76


def note_lines(note: str, code: str, doc: dict[str, Any]) -> list[str]:
    """The lines of ``→ <note>:`` as status prints them, without the commands under it."""
    groups = steps(health.commands_for(code, doc))
    lines = command_lines(note, groups[0][1] if groups else (), here="host", label="→", label_indent=COLUMN,
                          width=WIDTH)
    return [line for line in lines if line.startswith(" " * COLUMN)]


def test_the_widest_label_puts_the_text_at_column_20() -> None:
    assert COLUMN == 20


@pytest.mark.parametrize("code", sorted(health.ACTIONS))
def test_every_note_is_at_most_2_lines(code: str) -> None:
    lines = note_lines(health.ACTIONS[code], code, {})
    assert 1 <= len(lines) <= 2, "\n".join(lines)
    assert all(len(line) <= WIDTH for line in lines)


@pytest.mark.parametrize("code", sorted(health._COUNTED))
def test_both_counted_forms_are_at_most_2_lines(code: str) -> None:
    one, many = health._COUNTED[code]
    for note in (one, many):
        assert len(note_lines(note, code, {})) <= 2, note


@pytest.mark.parametrize("columns", [{"app.a": ["c"]}, {"app.a": ["c", "d"], "app.b": ["e"]}])
def test_the_columns_note_is_at_most_2_lines(columns: dict[str, list[str]]) -> None:
    doc = {"tables": {"columns_not_replicated": columns}}
    assert len(note_lines(health.action_for("columns_not_replicated", doc), "columns_not_replicated", doc)) <= 2


@pytest.mark.parametrize("code", ["headroom_critical", "headroom_low"])
def test_run_is_behind_is_one_line(code: str) -> None:
    doc = {"process": {"alive": True}}
    assert health.action_for(code, doc) == "run is behind: see what slows it"
    assert len(note_lines(health.action_for(code, doc), code, doc)) == 1


# Each fixed wording of _process_down. Not the exit-2 branch, which quotes run's own error (up to
# 120 characters), and not config_not_applied, whose note is runnable.after_config_change's,
# shared with dfr start and dfr: both say what failed in the words of another part (V2-10 c names
# the notes of ACTIONS; the deviation is STYLE rule 17's).
@pytest.mark.parametrize("doc", [
    {},
    {"sentinel": True},
    {"service": {"load": "loaded", "active": "activating", "sub": "auto-restart"}},
    {"service": {"load": "loaded", "active": "active", "sub": "running"}},
    {"service": {"load": "loaded", "active": "inactive", "enabled": "disabled", "exited_at": "x"}},
    {"service": {"load": "loaded", "active": "inactive", "exited_at": None}},
    {"service": {"load": "loaded", "active": "inactive", "exited_at": "2026-12-01T05:00:00Z"}},
], ids=["no-systemd", "sentinel", "auto-restart", "up-not-replicating", "disabled", "never-started", "stopped"])
def test_every_fixed_process_down_note_is_at_most_2_lines(doc: dict[str, Any]) -> None:
    note = health.action_for("process_down", doc)
    assert len(note_lines(note, "process_down", doc)) <= 2, note


def test_the_notes_that_lost_their_explanation_name_where_it_is() -> None:
    """The why that a note no longer carries is where the note points (V2-15: no aside the why
    repeats; V2-10 c: the hold's note sends the operator to the holds)."""
    assert health.ACTIONS["hold"] == "wait a few minutes; for one that stays, see the holds"
    assert [c.text for c in health.COMMANDS["hold"]] == ["dfr status --verbose"]
    for code in ("frozen", "headroom_expired", "canary_writer", "stream_impaired", "verify_incomplete",
                 "lww_anomaly"):
        assert "(runbook, " in health.ACTIONS[code], code
