# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Clone mode byte for byte (batch F, its plan's section 2.1; the spec's NC-17): every screen and
script of a configuration without ``target.existing`` renders as it did at the commit the hashes
name (tests/unit/data/clone_mode_golden.json), the replication into a database that exists now
(``target.existing``) being a mode of its own. The renders are pure: the scripts' header times are
pinned (``PRINTED_AT``), as the size tests leave them out, and no real clock is read.

The recorded tools (dfr-fetch and dfr-run, inside the preparation's text) include the access form
(re-recorded in re-test batch 2, together with the script renders whose words that batch changed:
182 of 218). A form added later (``NEW_FORMS``) is the one allowed change: the preparation and
``dfr setup tools`` are rendered again with it taken out wherever the tools read it, and must
equal the recorded hashes; and the change with it touches only lines inside the two heredocs.

Re-test batch 3 recorded them again, the last time: the 19 host renders whose words it changed
(configure's interview and file 12, the not-yet words, iam_auth_hint 2, migration_lines 2,
migration_preview 2); no later change moves a pinned render.

``python -m tests.unit.test_clone_mode_unchanged --record`` writes the hashes again; ``COMMIT``
names the commit whose renders they are (4178e7a, re-test batch 3, the last re-record), and a
re-record is followed by a commit that names its own, with the renders it moved and why in the
re-record's commit message."""

from __future__ import annotations

import difflib
import hashlib
import io
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterator, Optional

import pytest

DATA = Path(__file__).parent / "data" / "clone_mode_golden.json"
COMMIT = "4178e7a"
PRINTED_AT = "2026-12-01 05:00 UTC"
NOW = datetime(2026, 12, 1, 5, 0, tzinfo=timezone.utc)
# The forms the recorded tools do not have: none since re-test batch 2; a later form goes here
# (taken out to compare the tools with the recorded ones).
NEW_FORMS: tuple[str, ...] = ()
# The prepare renders, whose tools (the dfr-fetch and dfr-run heredocs) may name a new form.
TOOLS_RENDERS = ("prepare", "tools screen")


def _pinned() -> Iterator[None]:
    """The scripts' header time pinned (``setup_cmd._printed_at``, imported by setup_forms)."""
    from dsql_fallback_replicator.cli import setup_cmd, setup_forms

    saved = setup_cmd._printed_at, setup_forms._printed_at
    setup_cmd._printed_at = setup_forms._printed_at = lambda now=None: PRINTED_AT   # type: ignore[assignment]
    try:
        yield
    finally:
        setup_cmd._printed_at, setup_forms._printed_at = saved


def _script_renders() -> dict[str, str]:
    from dsql_fallback_replicator.cli import commands, setup_forms
    from dsql_fallback_replicator.cli import setup_cmd

    from .setup_harness import INSTANCE, SERVICE_CONFIG, clone_config
    from .test_setup_forms import record
    from .test_setup_scripts import LONG_PATH, LONG_ROLE, MATRIX, _large, _scripts

    found: dict[str, str] = {}
    groups = ["sg-0aaa1111bbbb2222c", "sg-0ddd3333eeee4444f"]
    for engine, platform, variant in MATRIX:
        cfg = _large(engine, platform, variant)
        for label in (SERVICE_CONFIG, LONG_PATH):
            for form, script in _scripts(cfg, label, LONG_ROLE, groups).items():
                found[f"{form} | {engine} {platform} {variant} | {label}"] = script
    for engine in ("aurora-mysql", "aurora-postgresql"):
        cfg = clone_config(engine)
        key = f"clone_config {engine}"
        found[f"prepare | {key}"] = setup_cmd.render_cli(cfg, SERVICE_CONFIG, role="dfr-host", instance_id=INSTANCE)
        found[f"clone | {key}"] = setup_cmd.render_clone(cfg, SERVICE_CONFIG, role="dfr-host", instance_id=INSTANCE,
                                                         host_groups=["sg-0aaa1111bbbb2222c"])
        found[f"stream | {key}"] = setup_forms.render_stream(cfg, SERVICE_CONFIG, role="dfr-host",
                                                             instance_id=INSTANCE)
        for canary in (None, "unchecked", "failed"):
            found[f"teardown {canary} | {key}"] = setup_forms.render_teardown(cfg, SERVICE_CONFIG,
                                                                              record=record(canary=canary))
        found[f"teardown before the clone | {key}"] = setup_forms.render_teardown(
            cfg, SERVICE_CONFIG, record=record(final_reports={}))
        found[f"tools screen | {key}"] = "\n".join(commands._tools_screen(cfg, SERVICE_CONFIG))
        found[f"sql | {key}"] = setup_cmd.render_sql(cfg, SERVICE_CONFIG)
    return found


ANSWERS = {
    "Target engine": "aurora-mysql",
    "AWS Region": "",
    "AWS account id": "",
    "Aurora DSQL cluster id": "exampleclusterid0123456789",
    "Kinesis stream": "",
    # The choice (batch F): absent before it, answer 1 (its default here) after.
    "Where does the replicator write": "",
    "Writer endpoint of the original": "app.cluster-c1a2b3c4d5e6.ap-northeast-2.rds.amazonaws.com",
    "Name for the clone": "",
    "Where should the replicator read": "",
    "ARN of the original cluster's admin user secret":
        "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:rds!cluster-1a2b-AbC123",
    "Admin user name": "",
    "Name of the variable": "",
    "PostgreSQL database": "",
    "DSQL schemas": "ecommerce",
    "SNS topic": "",
}
# The choice's question, which the transcript leaves out (it is new in batch F, answered 1).
CHOICE = "Where does the replicator write?"
# host_state's words at the recorded commit (the not-yet states and the notes beside them): the
# words batch F adds are its own.
WORDS = ("AWS_BLOCK_NOTE", "AWS_NOT_DONE", "AWS_NOT_DONE_WHY", "AWS_RUN_NOTE", "BINARY", "CDC_NOT_ACTIVE_WHY",
         "CLONE_DROP_IN", "DROP_MARKER", "ENV_FILE", "HOST_CONFIG", "NEXT_STEP_NOTE", "NOT_STARTED",
         "NOT_STARTED_REASON", "NOT_STARTED_TARGET", "NOT_YET", "NO_CLONE", "NO_CLONE_ACTION", "NO_CLONE_ITEM",
         "NO_CLONE_STATE", "NO_CLONE_WHY", "NO_TARGET", "OLDER_ACTION", "OLDER_VERSION", "RECORDED_NOTE",
         "RECORDED_STATE", "REHEARSAL_ACTION", "REHEARSAL_NO_CLONE_ACTION", "REHEARSAL_NO_CLONE_STATE",
         "REHEARSAL_OLDER_ACTION", "SERVICE_USER", "START_ACTION", "STATE_DIR", "TEARDOWN_NOTE", "TEARDOWN_REASON",
         "TEARDOWN_STATE", "TEARDOWN_WHY")


def _interview(engine: str, installed: Any = None, source: str = "") -> tuple[str, str]:
    from dsql_fallback_replicator.cli import configure_cmd

    asked: list[str] = []

    def ask(prompt: str, default: Optional[str], check: Callable[[str], Optional[str]]) -> str:
        key = next(k for k in ANSWERS if prompt.startswith(k))
        answer = (engine if key == "Target engine" else source if key == "Where should the replicator read" and source
                  else ANSWERS[key]) or (default or "")
        assert check(answer) is None, (prompt, answer)
        if not prompt.startswith(CHOICE):
            asked.append(f"{prompt} [{default}] -> {answer}")
        return answer

    told: list[str] = []
    data = configure_cmd.interview(ask, ("ap-northeast-2", "111122223333"), installed=installed, say=told.append)
    transcript = json.dumps({"asked": asked, "told": told, "data": data}, sort_keys=True, indent=1)
    return transcript, configure_cmd.render(data, now=NOW)


def _installed(tmp: Path, engine: str) -> Any:
    import yaml

    from dsql_fallback_replicator.cli import configure_cmd
    from dsql_fallback_replicator.config.layers import load_layers

    data = {"source": {"cluster_id": "exampleclusterid0123456789",
                       "kinesis_stream_arn": "arn:aws:kinesis:ap-northeast-2:111122223333:stream/dfr-cdc"},
            "target": {"engine": engine, "host": "app-fallback.cluster-c1a2b3.ap-northeast-2.rds.amazonaws.com",
                       "clone_of": "app",
                       "credentials": {"secret_arn": "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:"
                                                     "dfr-run-AbCdEf"}},
            "observability": {"activity_log": None}}
    path = tmp / engine / "config.yaml"
    path.parent.mkdir(parents=True)
    path.write_text(yaml.safe_dump(data, sort_keys=False))
    path.chmod(0o640)
    return configure_cmd.Installed(load_layers(path, environ={}))


def _host_renders(tmp: Path) -> dict[str, str]:
    from botocore.exceptions import ClientError

    from dsql_fallback_replicator import host_state, runnable
    from dsql_fallback_replicator.cli import commands, cutback_cmd, init_checks, init_cmd, next_cmd, startup_report
    from dsql_fallback_replicator.cli.report import render_text
    from dsql_fallback_replicator.config.model import CredentialsConfig, ReplicatorConfig
    from dsql_fallback_replicator.supervisor import health
    from dsql_fallback_replicator.target import credentials

    from .setup_harness import SERVICE_CONFIG, clone_config

    found: dict[str, str] = {}
    for engine in ("aurora-mysql", "aurora-postgresql"):
        transcript, text = _interview(engine)
        found[f"configure interview | {engine}"] = transcript
        found[f"configure render | {engine}"] = text
        transcript, text = _interview(engine, source="2")
        found[f"configure interview env file | {engine}"] = transcript
        found[f"configure render env file | {engine}"] = text
        transcript, text = _interview(engine, _installed(tmp, engine))
        found[f"configure interview installed | {engine}"] = transcript
        found[f"configure render installed | {engine}"] = text
        cfg = clone_config(engine)
        found[f"migration_lines | {engine}"] = "\n".join(init_cmd.migration_lines(cfg.target.host))
        found[f"migration_preview | {engine}"] = render_text(commands.migration_preview(cfg.target.host))
        iam = CredentialsConfig(iam_auth=True, username="dfr_run")
        found[f"iam_auth_hint | {engine}"] = init_checks.iam_auth_hint(engine, iam)
        ctx = next_cmd._Context(config_path=SERVICE_CONFIG, service=True, now=NOW, probes=None,  # type: ignore[arg-type]
                                cfg=cfg)
        for started in (False, True):
            facts = next_cmd.TargetFacts(schema_version=0, latest_version=1, started=started)
            found[f"row 16 started={started} | {engine}"] = repr(next_cmd._after_target(
                ctx, cfg, facts, None, None, None))
        found[f"target item | {engine}"] = repr(cutback_cmd._target_item(cfg))
    neither = ReplicatorConfig.model_validate({
        "source": {"cluster_id": "exampleclusterid0123456789",
                   "kinesis_stream_arn": "arn:aws:kinesis:ap-northeast-2:111122223333:stream/dfr-cdc"},
        "target": {"engine": "aurora-mysql", "host": "app.cluster-c1a2b3.ap-northeast-2.rds.amazonaws.com",
                   "credentials": {"secret_arn": "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:"
                                                 "dfr-run-AbCdEf"}}})
    found["target item | neither key"] = repr(cutback_cmd._target_item(neither))
    found["not yet words"] = json.dumps({name: getattr(host_state, name) for name in WORDS}, indent=1)
    denied = ClientError({"Error": {"Code": "AccessDeniedException", "Message":
                                    "User: arn:aws:sts::111122223333:assumed-role/dfr-host/i-0abc is not authorized "
                                    "to perform: secretsmanager:GetSecretValue on resource: x because no "
                                    "identity-based policy allows the secretsmanager:GetSecretValue action"}},
                         "GetSecretValue")
    arn = "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:dfr-run-AbCdEf"
    for name, place in (("clone", credentials.SecretPlace(clone=True)), ("no clone", credentials.SecretPlace()),
                        ("rehearsal clone", credentials.SecretPlace(clone=True, script="/etc/x/rehearsal.yaml"))):
        error = credentials.secret_error(denied, arn, place)
        found[f"secret_error | {name}"] = repr((error.what, error.why, error.action,
                                                [c.text for c in error.commands]))
    found["reach note"] = repr((startup_report.REACH_NOTE, startup_report.reach_note(),
                                startup_report.reach_note("start again")))
    found["after_config_change"] = repr([runnable.after_config_change(init_section=section, phase=phase,
                                                                      started=started)
                                         for section in (False, True) for phase in ("active", "inactive", "never")
                                         for started in (False, True)])
    found["inactive slots"] = repr((health.ACTIONS["inactive_slots"], health._COUNTED["inactive_slots"],
                                    [c.text for c in health.COMMANDS["inactive_slots"]]))
    return found


def renders(tmp: Path) -> dict[str, str]:
    """Every render the golden file pins, by name."""
    pin = _pinned()
    next(pin)
    try:
        return {**_script_renders(), **_host_renders(tmp)}
    finally:
        next(pin, None)


def _hash(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def _without_new_forms(monkeypatch: pytest.MonkeyPatch) -> None:
    """``access`` (and any later form) taken out of every place the tools read the forms."""
    from dsql_fallback_replicator import runnable
    from dsql_fallback_replicator.cli import setup_cmd

    forms = tuple(form for form in runnable.FETCH_FORMS if form not in NEW_FORMS)
    monkeypatch.setattr(runnable, "FETCH_FORMS", forms)
    monkeypatch.setattr(setup_cmd, "FETCH_FORMS", forms)
    monkeypatch.setattr(setup_cmd, "RUN_SUMMARIES", {form: text for form, text in setup_cmd.RUN_SUMMARIES.items()
                                                     if form not in NEW_FORMS})
    monkeypatch.setattr(setup_cmd, "_LISTED", f"{', '.join(forms[:-1])} or {forms[-1]}")


def _tools_render(name: str) -> bool:
    return name.split(" | ", 1)[0] in TOOLS_RENDERS


def test_every_clone_mode_render_is_the_recorded_one(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    golden = json.loads(DATA.read_text())
    assert golden["commit"] == COMMIT
    now = renders(tmp_path / "now")
    assert sorted(now) == sorted(golden["hashes"]), set(now) ^ set(golden["hashes"])
    differ = [name for name, text in now.items() if _hash(text) != golden["hashes"][name] and not _tools_render(name)]
    assert differ == [], differ
    with monkeypatch.context() as patch:
        _without_new_forms(patch)
        before = renders(tmp_path / "before")
    tools = [name for name, text in before.items() if _tools_render(name) and _hash(text) != golden["hashes"][name]]
    assert tools == [], tools
    # With the new forms: only lines inside the dfr-fetch and dfr-run heredocs differ.
    for name in (name for name in now if _tools_render(name) and now[name] != before[name]):
        lines = before[name].splitlines()
        inside = _heredoc_lines(lines)
        for group in difflib.SequenceMatcher(None, lines, now[name].splitlines()).get_opcodes():
            tag, start, end = group[0], group[1], group[2]
            if tag != "equal":
                assert all(index in inside for index in range(max(start - 1, 0), max(end, start + 1))), \
                    (name, group, lines[start:end])


def _heredoc_lines(lines: list[str]) -> set[int]:
    """The indexes of the lines inside the dfr-fetch and dfr-run heredocs of the preparation."""
    inside: set[int] = set()
    end: Optional[str] = None
    for index, line in enumerate(lines):
        if end is not None:
            if line.strip() == end:
                end = None
            else:
                inside.add(index)
            continue
        if "<<" in line and ("dfr-fetch" in line or "dfr-run" in line):
            end = line.rsplit("<<", 1)[1].strip().strip("'\"-")
            inside.add(index)
    return inside


def record(tmp: Path) -> None:
    found = renders(tmp)
    DATA.parent.mkdir(exist_ok=True)
    DATA.write_text(json.dumps({"commit": COMMIT, "hashes": {name: _hash(text) for name, text in sorted(found.items())}},
                               indent=1) + "\n")
    print(f"recorded {len(found)} renders into {DATA}")


if __name__ == "__main__":
    import tempfile

    if sys.argv[1:] != ["--record"]:
        raise SystemExit("usage: python -m tests.unit.test_clone_mode_unchanged --record")
    with tempfile.TemporaryDirectory() as directory:
        record(Path(directory))
    _ = io
