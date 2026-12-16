# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Every ``rollback`` scenario of ``test_cutback_output`` (text and JSON) and the lag actions cite
no requirement, design section or decision."""

from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

from dsql_fallback_replicator.cli import cutback_cmd
from dsql_fallback_replicator.cli.output import Checklist

from .test_cutback_output import CASES, cutback
from .user_text import _config, references


@pytest.mark.parametrize("case", CASES)
def test_cutback_output(monkeypatch: pytest.MonkeyPatch, case: str) -> None:
    """Checks, actions and notes, in the text and in the JSON report (cutback_log keeps the latter)."""
    scenario, mode, options = CASES[case]
    _, text = cutback(monkeypatch, scenario(), mode, **options)
    assert references(text) == [], text
    _, raw = cutback(monkeypatch, scenario(), mode, as_json=True, **options)
    document = json.loads(raw)
    shown = [c.get(k) or "" for c in document["checks"] for k in ("detail", "action")]
    shown += [a.get(k) or "" for a in document["actions"] for k in ("note", "error")]
    assert references("\n".join(shown)) == []


def test_cutback_lag_actions() -> None:
    cfg = _config("aurora-postgresql", evidence={"canary": False})
    checks = Checklist()
    for alive in (False, True):
        report = SimpleNamespace(doc={"process": {"alive": alive}, "lag": {}})
        cutback_cmd._check_lag(cfg, None, report, checks)      # type: ignore[arg-type]
    assert [c.state for c in checks.items] == ["fail", "fail"]
    assert references(checks.render()) == []
    assert references(cutback_cmd._definer_note("`app`@`%`", "`dfr_admin`@`%`")) == []
