# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The status notes, labels and the texts around them cite no requirement, design section or
decision; a note names no command inline (the commands are lines of their own)."""

from __future__ import annotations

import re

from dsql_fallback_replicator.cli import status_cmd
from dsql_fallback_replicator.supervisor import health

from .user_text import references

DOCUMENT = {"service": {"load": "loaded", "active": "failed", "sub": "failed", "exit_code": 2,
                        "exited_at": "2026-12-01T12:31:02+00:00"},
            "last_run": {"error": "init has not passed on this target"}, "config": {"changed": ["mapping"]},
            "process": {"alive": True}}


def test_status_actions() -> None:
    assert len(health.ACTIONS) > 5           # the table is still where this test looks
    assert references("\n".join(health.ACTIONS.values())) == []


def test_every_note_as_it_is_filled_in() -> None:
    """The JSON's notes, and the screen's next: labels (``status_cmd.STEPS``, the 2026-12-18
    redesign): no citation, no command inline; a label for every reason, and each fits next:'s
    line with its tag (conventions §3)."""
    notes = [health.action_for(code, DOCUMENT) or "" for code in health.ACTIONS]
    notes += [status_cmd.NO_TOPIC, status_cmd.WAIT_LABEL, *status_cmd.STEPS.values()]
    assert references("\n".join(notes)) == []
    inline = re.compile(r"\b(?:dfr|sudo|aws|systemctl|journalctl) [a-z-]")
    assert [note for note in notes if inline.search(note)] == []
    assert set(status_cmd.STEPS) >= set(health.ACTIONS)
    for code, label in status_cmd.STEPS.items():
        commands = health.COMMANDS.get(code) or ()
        where = commands[0].where if commands else "host"
        assert len(f"next: [{where}] {label}:") <= 76, (code, label)
    assert not [label for label in status_cmd.STEPS.values() if "runbook" in label or "then:" in label]
