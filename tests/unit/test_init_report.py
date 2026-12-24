# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""init's screen (D34) and its judgement (§3.1, §3.2, §3.9 of the P1 design): what the default
screen shows (the verdict, what needs a look with its commands, next:) and what --verbose adds (the
title, the passed checks, the notes, the facts); zero items that need a look on a clean clone; the
start judgement at the end, as the replicator's account and as if this init's record were written;
one check's SQL error not hiding the others; the migration question before the long checks; after
the start, DSQL out of reach not asking for fixes (D28).

init runs for real through ``test_init_frozen``'s harness: only what it reads and writes is replaced.
"""

from __future__ import annotations

import io
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Optional

import mysql.connector
import pytest

from dsql_fallback_replicator import activity
from dsql_fallback_replicator.cli import init_cmd
from dsql_fallback_replicator.cli.output import when as when_text
from dsql_fallback_replicator.cli.report import Report, from_json, render_json, render_text
from dsql_fallback_replicator.config import layers
from dsql_fallback_replicator.config.digest import section_digests
from dsql_fallback_replicator.config.model import ReplicatorConfig
from dsql_fallback_replicator.errors import ReplicatorError, TargetUnavailable
from dsql_fallback_replicator.meta import schema
from dsql_fallback_replicator.meta.init_record import InitRecord
from dsql_fallback_replicator.runnable import HOST_CONFIG
from dsql_fallback_replicator.startup import StartupItem
from dsql_fallback_replicator.target.identity import ServerIdentity
from dsql_fallback_replicator.target.server import AccountFacts

from .runnable_checks import problems, rendered_problems
from .test_init_frozen import NOW, START_BEFORE, Target, config, harness, lease, lines, next_lines

SECRET = "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:dfr-run-AbCdEf"
TOPIC = "arn:aws:sns:ap-northeast-2:111122223333:dfr-alerts"
DEADLINE = f"{START_BEFORE:%Y-%m-%d %H:%M} UTC"


# The copy markers around a block of 2 or more command lines (R-A of the 2026-12-08 output batch),
# written out here: ASCII dashes to column 76 exactly.
def _copy(lines: int, *, at: int = 2) -> str:
    head = f"{' ' * at}-- copy from here: {lines} lines "
    return head + "-" * (76 - len(head))


def _to(*, at: int = 2) -> str:
    head = f"{' ' * at}-- to here "
    return head + "-" * (76 - len(head))


def clean(**sections: Any) -> ReplicatorConfig:
    """The fixture's configuration with a full secret ARN: nothing in it needs a look."""
    base = config()
    target = base.target.model_copy(update={"credentials": base.target.credentials.model_copy(
        update={"secret_arn": SECRET})})
    cfg = base.model_copy(update={"target": target})
    for name, values in sections.items():
        cfg = cfg.model_copy(update={name: getattr(cfg, name).model_copy(update=values)})
    return cfg


def marks(text: str) -> list[str]:
    """The marks of the items on a screen."""
    return [line.split()[0] for line in text.splitlines() if line[:4].strip() in ("✓", "!", "✗", "·")
            and line.startswith("  ") and not line.startswith("    ")]


def json_of(text: str) -> dict[str, Any]:
    return json.loads(text)


@pytest.fixture
def init(monkeypatch: pytest.MonkeyPatch) -> Any:
    return harness(monkeypatch)


# --------------------------------------------------------------------------- the goldens


def test_a_clean_first_init_by_default(init: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(activity, "_kept", [])
    code, text = init(Target(triggers=(), consumed=False), clean(), label=HOST_CONFIG, forward_cdc_stopped=True)
    assert code == 0
    # The 2026-12-18 redesign: a note (·) and the passed checks are the record's and --verbose's; no
    # More: line.
    assert text.splitlines() == [
        "init passed; dfr start would start replication",
        "",                                 # one blank line before next: (R-D)
        f"next: [host] start replication before {DEADLINE} (in 6d 23h); it",
        "tries the conversion first:",
        "    dfr start"]
    assert rendered_problems(text) == []
    assert "  · notices         no SNS topic" in activity.kept_text()      # the record keeps the note


def test_a_clean_first_init_with_verbose(init: Any) -> None:
    code, text = init(Target(triggers=(), consumed=False), clean(), label=HOST_CONFIG, forward_cdc_stopped=True,
                      verbose=True)
    assert code == 0
    screen = text.splitlines()
    assert screen[0] == "init passed; dfr start would start replication"      # no title: the service's configuration
    # F17, X15 (the 2026-12-07 output review): real plurals, one Kinesis line in the setup
    # script's units, and no "sentinel".
    assert "  ✓ configuration   aurora-mysql target, 0 warnings" in screen
    assert "  ✓ baseline        row counts match in 1 table" in screen
    assert "  ✓ Kinesis stream  dfr (ACTIVE): kept 168h, records up to 10 MiB" in screen
    assert "  ✓ DSQL catalog    1 table read" in screen
    assert "  ✓ restarts        no restart stop" in screen          # the tool's name for it (re-test Q-50)
    assert [line for line in screen if line.startswith("  ✓ start")] == ["  ✓ start           dfr start would start replication"]
    assert screen[screen.index("") - 3].startswith("  · notices")          # the notes last (X5)
    facts = screen[screen.index("") + 1:screen.index(next_lines(text)[0])]
    # Each thing once (re-test Q-46, Q-48, Q-49): the fact knows no writer or original here, so it
    # names host:port, last; the Kinesis item says how long records are kept; the baseline without
    # "declared: ".
    assert facts == [
        "  target        TLS verify-full ·",
        "                db.cluster-x.ap-northeast-2.rds.amazonaws.com:3306",
        "  DSQL          db.cluster-x (fake) · canary dfr._dfr_canary",
        "  CDC stream    str-1 (ACTIVE) into dfr",
        "  tables        1 replicated · 0 excluded",
        "  baseline      row counts match in 1 table · migration confirmed",
        # The start margin (retention.START_MARGIN): a shard with no checkpoint starts 5m before cutover_at.
        "  reads from    5m before cutover_at 2026-12-01 04:59 UTC (baseline.start:",
        "                at-timestamp)",
        f"  start before  {START_BEFORE:%Y-%m-%d %H:%M} UTC (in 6d 23h; Kinesis retention 168h)",
        ""]                                 # one blank line before next: (R-D)
    assert next_lines(text) == [f"next: [host] start replication before {DEADLINE} (in 6d 23h); it",
                                "tries the conversion first:", "    dfr start"]
    assert not any(line.startswith("More:") for line in screen)


def _check_phase(monkeypatch: pytest.MonkeyPatch) -> None:
    """init as dfr check and start's check child run it: the check phase only (test_init_phases)."""
    real = init_cmd.init_report
    monkeypatch.setattr(init_cmd, "init_report", lambda *a, **k: real(*a, **{**k, "phase": "check"}))


def test_the_check_phase_before_dfr_meta_says_where_run_reads(init: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    """Before _dfr_meta exists no checkpoint or reset can, so where a fresh run reads is the
    configuration's, in the plan's words (re-test Q-42; startup.first_reads_from), in place of the
    item that said the judgement follows. The harness's cutover_at is NOW - 1h."""
    _check_phase(monkeypatch)
    before = ((init_cmd.schema, "schema_version", lambda db: 0),)
    code, text = init(Target(triggers=(), consumed=False), clean(), forward_cdc_stopped=True, verbose=True,
                      patches=before)
    assert code == 0, text
    reads = f"5m before cutover_at {NOW - timedelta(hours=1):%Y-%m-%d %H:%M} UTC (baseline.start: at-timestamp)"
    assert f"reads from {reads}" in " ".join(lines(text))
    assert "start judgement" not in text and "start before" not in text      # the deadline is the plan's (D3)
    assert rendered_problems(text, strict_width=True) == []
    _, text = init(Target(triggers=(), consumed=False), clean(), forward_cdc_stopped=True, as_json=True,
                   patches=before)
    assert {"label": "reads from", "value": reads} in json_of(text)["facts"]


def test_the_check_phase_on_an_older_dfr_meta_does_not_say_where_a_fresh_run_reads(
        init: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    """An older _dfr_meta may hold checkpoints: replication may have started there, and a fresh
    run's place would be a false fact (re-test Q-42). The judgement waits for the migration."""
    _check_phase(monkeypatch)
    code, text = init(Target(triggers=(), consumed=True), clean(), verbose=True,
                      patches=((init_cmd.schema, "schema_version", lambda db: schema.latest_version() - 1),))
    assert "migrate _dfr_meta from" in text, text
    assert "reads from" not in text and "cutover_at" not in text


HANDS_ON = "dfr-example-fallback.cluster-c1a2b3c4d5e6.ap-northeast-2.rds.amazonaws.com"


@pytest.mark.parametrize("connects", [True, False])
@pytest.mark.parametrize("clone_of", ["app", None])
def test_the_target_fact_names_host_port_only_when_it_knows_no_other_name(init: Any, connects: bool,
                                                                         clone_of: Optional[str]) -> None:
    """The target item names host:port, connected or not; the fact names the target by its writer
    or its original, and host:port only when it knows neither, last, a word alone on its line, so
    the hands-on Aurora endpoint keeps the screen within 76 columns (re-test Q-46: the fact began
    with it, 96 columns; its review: not twice when the target does not answer, never TLS alone)."""
    def refuse(cfg: ReplicatorConfig, **kwargs: Any) -> Any:
        raise TargetUnavailable(f"cannot connect to the target {HANDS_ON}:3306/app as admin",
                                why="2003 (HY000): Can't connect to MySQL server (timed out)")

    extra = {} if connects else {"open_target": refuse}
    _, text = init(Target(triggers=(), consumed=False), clean(target={"host": HANDS_ON, "clone_of": clone_of}),
                   forward_cdc_stopped=True, verbose=True, **extra)
    assert rendered_problems(text, strict_width=True) == []
    screen = text.splitlines()
    [at] = [n for n, line in enumerate(screen) if line.startswith("  target ")]
    # The item that did not connect names it (the fake's connection says db.cluster-x); the fact
    # names it only without a name of its own.
    assert sum(f"{HANDS_ON}:3306" in line for line in screen) == (not connects) + (clone_of is None)
    if clone_of:
        assert screen[at].split(None, 1)[1] == "clone of app · TLS verify-full"
        assert not screen[at + 1].startswith("   ")                  # one line: the next fact follows
    else:
        assert screen[at].endswith("  TLS verify-full ·")
        assert screen[at + 1].strip() == f"{HANDS_ON}:3306"


def test_a_cdc_stream_found_by_its_kinesis_stream_says_it_in_one_parenthesis(init: Any) -> None:
    """``(ACTIVE, found by its Kinesis stream)``, not two parentheses one after the other (re-test Q-49)."""
    _, text = init(Target(triggers=(), consumed=False), clean(source={"cdc_stream_id": None}),
                   forward_cdc_stopped=True, verbose=True)
    joined = " ".join(lines(text))                          # the item wraps at 76
    assert "✓ CDC stream str-1 on cluster abc (ACTIVE, found by its Kinesis stream)" in joined
    assert "(found by its Kinesis stream) (ACTIVE)" not in joined
    assert rendered_problems(text, strict_width=True) == []


def test_a_look_is_shown_with_its_commands(init: Any) -> None:
    """An account that is a superuser and not the cluster's admin user needs a look (D26)."""
    code, text = init(Target(triggers=(), consumed=False), clean(observability={"sns_topic_arn": TOPIC}),
                      label=HOST_CONFIG, forward_cdc_stopped=True, account=AccountFacts("dfr_run", superuser=True))
    assert code == 0
    assert text.splitlines() == [
        "init passed; dfr start would start replication; 1 item needs a look",
        "  ! account  dfr_run is a superuser: the replicator needs only DML on the",
        "             mapped tables and _dfr_meta",
        "             → expected with the admin user (the default setup); a",
        "               least-privilege account (runbook, Database accounts) needs",
        "               these grants:",
        "    dfr setup sql",
        "",
        f"next: [host] start replication before {DEADLINE} (in 6d 23h); it",
        "tries the conversion first:",
        "    dfr start"]


@pytest.mark.parametrize("error", [
    TargetUnavailable("cannot connect to the target db.cluster-x.ap-northeast-2.rds.amazonaws.com:3306/app as admin",
                      why="2003 (HY000): Can't connect to MySQL server (timed out)"),
    ReplicatorError(f"cannot read secret {SECRET}", why="AccessDeniedException",
                    action="check that the secret exists and the instance profile allows secretsmanager:GetSecretValue"),
])
def test_a_target_that_does_not_open_says_its_checks_did_not_run(init: Any, error: ReplicatorError) -> None:
    """F7 (the 2026-12-07 output review): the target's own checks did not run, said on next: (the
    2026-12-18 redesign: no More line), within 76 columns, on a fresh host without an SNS topic."""
    def refuse(cfg: ReplicatorConfig, **kwargs: Any) -> Any:
        raise error

    code, text = init(Target(triggers=(), consumed=False), clean(), label=HOST_CONFIG, forward_cdc_stopped=True,
                      open_target=refuse)
    assert code == 1
    screen = text.splitlines()
    assert screen[0] == "init failed: 1 item blocks it"
    assert next_lines(text)[:2] == ["next: [host] fix the item above, then run init again (the target's own",
                                    "checks run once it connects):"]
    assert not any(line.startswith("More:") for line in screen)
    assert "· notices" not in text                          # a failing screen leaves the note to --verbose
    assert rendered_problems(text, strict_width=True) == []


@pytest.mark.parametrize("cause, says", [
    ("network", "network path to Secrets Manager"),
    ("nocreds", "instance role is attached and that the host reaches its instance metadata service"),
])
def test_a_target_secret_out_of_reach_names_secrets_manager_not_the_target_s_port(
        init: Any, cause: str, says: str) -> None:
    """The target's credentials could not be read for now (TargetUnavailable.origin, S8): init's
    item gives the resolver's own note, never the target's security groups (R3-1/R5-A); before
    run's first start no "run retries" (F9)."""
    from botocore.exceptions import EndpointConnectionError, NoCredentialsError

    from dsql_fallback_replicator.target.credentials import SecretPlace, secret_error

    exc = (EndpointConnectionError(endpoint_url="https://secretsmanager.ap-northeast-2.amazonaws.com/")
           if cause == "network" else NoCredentialsError())
    error = secret_error(exc, SECRET, SecretPlace(clone=True))

    def refuse(cfg: ReplicatorConfig, **kwargs: Any) -> Any:
        raise error

    code, text = init(Target(triggers=(), consumed=False), clean(), label=HOST_CONFIG, forward_cdc_stopped=True,
                      open_target=refuse)
    assert code == 1
    flat = " ".join(text.split())
    assert "[target_unreachable]" not in flat and says in flat, text        # the [code] is --verbose's
    assert "[target_unreachable]" in init(Target(triggers=(), consumed=False), clean(), label=HOST_CONFIG,
                                          forward_cdc_stopped=True, open_target=refuse, verbose=True)[1]
    assert "target's port" not in flat and "security groups" not in flat and "retries this on its own" not in flat, text
    assert rendered_problems(text, strict_width=True) == [], text


def test_a_failed_init_names_what_blocks_and_init_with_its_options(init: Any) -> None:
    code, text = init(Target(triggers=(), consumed=False), clean(observability={"sns_topic_arn": TOPIC}),
                      label=HOST_CONFIG, accept_baseline_mismatch=True, strict=True)
    assert code == 1
    assert text.splitlines() == [
        "init failed: 1 item blocks it",
        "  ✗ migration  not confirmed complete",
        "               → finish the migration first: the application no longer",
        "                 writes to Aurora, and the migration's replication into DSQL",
        "                 has applied its last change and is stopped (while it runs,",
        "                 the two directions undo each other's changes); then",
        "                 confirm it:",
        _copy(2),                           # one command wrapped on 2 lines (R-A)
        "    dfr init --confirm-migration-complete --accept-row-count-mismatch \\",
        "      --strict",
        _to(),
        "",
        "next: [host] fix the item above, then run init again:",   # X18
        "    dfr init --accept-row-count-mismatch --strict"]
    assert rendered_problems(text) == []
    # The plan's own pass is as if this init passed: a failed init does not show it.
    _, text = init(Target(triggers=(), consumed=False), clean(observability={"sns_topic_arn": TOPIC}),
                   label=HOST_CONFIG, accept_baseline_mismatch=True, strict=True, verbose=True)
    assert "dfr start would start" not in text


def test_a_frozen_target(init: Any) -> None:
    code, text = init(Target(states=[lease(frozen=True)]), clean(observability={"sns_topic_arn": TOPIC}),
                      label=HOST_CONFIG)
    assert code == 0
    # check's words for the state, with init's lead (V2-01); nothing to run, so a closing sentence
    # in next:'s place and no next: (V2-10 a); the JSON keeps next.note.
    assert text.splitlines() == [
        "init: replication would not start: it is frozen by rollback",
        "",
        "the target belongs to the application now",
        "(runbook, Returning to DSQL after a rollback)"]
    assert "frozen by rollback" in text
    code, document = init(Target(states=[lease(frozen=True)]), clean(observability={"sns_topic_arn": TOPIC}),
                          label=HOST_CONFIG, as_json=True)
    assert json.loads(document)["next"] == {
        "note": "nothing to start: the target belongs to the application now (runbook, Returning to DSQL after a "
                "rollback)", "commands": []}


def test_dsql_out_of_reach_after_the_start_asks_for_no_fix(init: Any) -> None:
    """D28: the replicator reads Kinesis, not DSQL: init exits 3 ("could not check"), the record
    stays, and next is the plan's."""
    target = Target(triggers=())
    code, text = init(target, clean(observability={"sns_topic_arn": TOPIC}), label=HOST_CONFIG, dsql_down=True)
    assert code == 3
    screen = text.splitlines()
    assert screen[0] == "init: DSQL could not be checked; replication does not need it"       # X3
    assert [line.split()[:2] for line in screen if line.startswith("  ✗")] == [["✗", "DSQL"]]
    assert next_lines(text) == ["next: [host] start replication: the replicator reads Kinesis, not DSQL:",
                                "    dfr start"]
    assert target.outcomes[-1]["started"] is True and target.outcomes[-1]["passed"] is False
    # Running: nothing to do, so a closing sentence and no next: (V2-10 a); the JSON keeps next.note.
    code, text = init(Target(states=[lease(running=True)], triggers=()), dsql_down=True)
    assert code == 3 and "next:" not in text
    assert text.splitlines()[-2:] == ["", "replication is on; the replicator reads Kinesis, not DSQL"]  # no More: line
    _, document = init(Target(states=[lease(running=True)], triggers=()), dsql_down=True, as_json=True)
    assert json.loads(document)["next"] == {"note": "replication is on; the replicator reads Kinesis, not DSQL",
                                                 "commands": []}
    # Before the start a DSQL failure is a failure (the first init needs DSQL).
    code, _ = init(Target(triggers=(), consumed=False), forward_cdc_stopped=True, dsql_down=True)
    assert code == 1


def test_a_failed_cdc_stream_after_the_start_is_a_failure_not_an_outage(init: Any,
                                                                        monkeypatch: pytest.MonkeyPatch) -> None:
    """D28 is for DSQL out of reach: a CDC stream that was read and is FAILED needs its fix (exit 1)."""
    from dsql_fallback_replicator.source.aws import CdcStreamInfo

    from . import test_init_frozen

    monkeypatch.setattr(test_init_frozen, "CdcStreamInfo",
                        lambda c, s, status, e, arn, at: CdcStreamInfo(c, s, "FAILED", "gone", arn, at))
    code, text = init(Target(triggers=()), clean(observability={"sns_topic_arn": TOPIC}), label=HOST_CONFIG)
    assert code == 1
    assert text.splitlines()[0] == "init failed: 1 item blocks it"
    assert "[cdc_stream_failed]" not in text and "out of reach" not in text   # the [code] is --verbose's
    assert next_lines(text) == ["next: [host] fix the item above, then run init again:", "    dfr init"]
    assert "it cannot recover: create a new one into\n" in text and "dfr-fetch" not in text


@pytest.mark.parametrize("started", [True, False])
@pytest.mark.parametrize("named", [True, False])
def test_a_failed_cdc_stream_s_item_is_paste_safe(init: Any, monkeypatch: pytest.MonkeyPatch, started: bool,
                                                  named: bool) -> None:
    """NS5 (the 2026-12-07 output review): the stream's own script in the admin shell, then, once
    replication has started, the host's steps under ``then: [host]:`` (never a bare ``then:``);
    the new id of a file that names one is a step in words, never a command with ``<new-id>`` to
    fill in. Before the start the script alone: there is nothing to read again or reload."""
    from dsql_fallback_replicator.source.aws import CdcStreamInfo

    from . import test_init_frozen

    monkeypatch.setattr(test_init_frozen, "CdcStreamInfo",
                        lambda c, s, status, e, arn, at: CdcStreamInfo(c, s, "FAILED", "gone", arn, at))
    cfg = clean(observability={"sns_topic_arn": TOPIC})
    if not named:
        cfg = cfg.model_copy(update={"source": cfg.source.model_copy(update={"cdc_stream_id": None})})
    code, text = init(Target(triggers=(), consumed=started), cfg, label=HOST_CONFIG, forward_cdc_stopped=True)
    assert code == 1, text
    screen = text.splitlines()
    first = next(n for n, line in enumerate(screen) if line.startswith("  ✗ CDC stream  str-1 on cluster abc"))
    item = screen[first:screen.index(next_lines(text)[0])]
    item = item[next(n for n, line in enumerate(item) if line.strip().startswith("→")) - 1:]
    # Each of the three asks first, so each is a block of its own (the asking-last rule), under
    # then: with what it does (output.step_note).
    host = ["                then: [host] accept the new stream:",
            "    dfr admin checkpoint reset --all --to oldest --accept-stream-replaced",
            "                then: [host] start replication:",
            "    dfr start",
            "                then: [host] load every table from DSQL:",
            "    dfr admin resync --all"] if started else []
    if named:
        note = ["                → [admin shell] it cannot recover: create a new one into",     # → is 2 cells
                "                  the same Kinesis stream (runbook, CDC stream FAILED); then",
                "                  set source.cdc_stream_id to the new stream's id:"]
    else:
        note = ["                → [admin shell] it cannot recover: create a new one into",
                "                  the same Kinesis stream (runbook, CDC stream FAILED):"]
    # The item ends with the blank line before next: (R-D). The default screen has the first step
    # only (the 2026-12-18 redesign): the host's steps under then: are --verbose's and the record's.
    assert item[1:] == [*note, "    cd ~/dfr-setup && ./dfr-run stream", ""]
    assert "<new-id>" not in text and "then:" not in text
    assert rendered_problems(text, strict_width=True) == []
    _, verbose = init(Target(triggers=(), consumed=started), cfg, label=HOST_CONFIG, forward_cdc_stopped=True,
                      verbose=True)
    shown = verbose.splitlines()
    at = shown.index("    cd ~/dfr-setup && ./dfr-run stream")
    # --verbose aligns every label: its items hang 4 cells further.
    assert shown[at + 1:at + 1 + len(host)] == [line.replace(" " * 16, " " * 20, 1) for line in host]
    assert ("then: [host]" in verbose) is started and "then:\n" not in verbose
    assert rendered_problems(verbose, strict_width=True) == []
    report = from_json(json_of(init(Target(triggers=(), consumed=started), cfg, label=HOST_CONFIG,
                                    forward_cdc_stopped=True, as_json=True)[1]))
    [failed] = [check for check in report.checks if check.code == "cdc_stream_failed"]
    assert problems(failed.commands) == []


def test_init_again_is_plain_and_keeps_the_options_given() -> None:
    """S28: the commands that run init again are ``dfr init`` before and after the start (in a terminal
    it asks whether the migration finished); the options given stay (F43). start's children name
    ``dfr start``, which takes no --strict (S41)."""
    options = init_cmd.InitOptions
    assert options().rerun(started=False) == options().rerun(started=True) == ("init",)
    assert options(forward_cdc_stopped=True, strict=True).rerun() == ("init", "--confirm-migration-complete",
                                                                      "--strict")
    assert options(strict=True, accept_baseline_mismatch=True, again="start").rerun() == (
        "start", "--accept-row-count-mismatch")
    assert options(again="start").check_options().again("--exclude-unsupported-tables").text == \
        "dfr start --exclude-unsupported-tables"


def test_the_iam_hint_is_in_the_failed_connection_s_note(init: Any) -> None:
    """The default screen shows a failed item's note; a note item without commands needs --verbose."""
    from dsql_fallback_replicator.cli.output import Checklist

    cfg = config("aurora-postgresql")
    creds = cfg.target.credentials.model_copy(update={"iam_auth": True, "username": "dfr_run"})
    cfg = cfg.model_copy(update={"target": cfg.target.model_copy(update={"credentials": creds})})
    checks = Checklist()
    checks.add_error("account", ReplicatorError("cannot connect to the target as dfr_run", why="PAM failed",
                                                    action="Check the token."))
    init_cmd._iam_hint(cfg, cfg.target.credentials, "account", checks)
    [item] = checks.items
    assert item.state == "fail" and item.action.startswith("Check the token; IAM authentication needs")
    assert "GRANT rds_iam TO dfr_run;" in item.action


def test_json_has_everything(init: Any) -> None:
    code, text = init(Target(triggers=(), consumed=False), clean(), label=HOST_CONFIG, forward_cdc_stopped=True,
                      as_json=True)
    document = json_of(text)
    assert code == 0 and document["command"] == "init" and document["exit_code"] == 0 and document["ok"] is True
    assert document["verdict"] == "init passed; dfr start would start replication"
    assert {"first", "started", "frozen", "baseline", "would_change", "digest", "blocked", "phase",
            "migration_needed", "applied"} <= set(document["data"])
    assert document["data"]["phase"] == "all" and document["data"]["blocked"] is False
    assert document["data"]["started"] is False and document["data"]["frozen"] is False
    assert document["data"]["baseline"]["tables"] == 1 and document["data"]["baseline"]["differ"] == []
    assert any(item["mark"] == "ok" for item in document["items"])           # every item, the passed ones too
    assert [fact["label"] for fact in document["facts"]] == ["target", "DSQL", "CDC stream", "tables", "baseline",
                                                             "reads from", "start before"]
    assert [c["text"] for c in document["next"]["commands"]] == ["dfr start"]
    assert from_json(document).exit_code == 0


# --------------------------------------------------------------------------- what needs a look


def test_no_sns_topic_is_a_note_with_its_command_and_a_topic_a_passed_check(init: Any) -> None:
    """D48: without a topic nobody is told: a note shown by default, never a look."""
    _, text = init(Target(triggers=(), consumed=False), clean(), forward_cdc_stopped=True, as_json=True)
    [notices] = [item for item in json_of(text)["items"] if item["label"] == "notices"]
    assert notices["mark"] == "info" and notices["text"] == "no SNS topic: nobody is told when the verdict changes"
    assert [c["text"] for c in notices["commands"]] == ['dfr config set "observability.sns_topic_arn=<sns-topic-arn>"']
    assert problems([init_cmd.dfr("config", "set", "observability.sns_topic_arn=<sns-topic-arn>")]) == []
    _, text = init(Target(triggers=(), consumed=False), clean(observability={"sns_topic_arn": TOPIC}),
                   forward_cdc_stopped=True, verbose=True)
    assert "  ✓ notices         verdict changes go to dfr-alerts (ap-northeast-2)" in text.splitlines()
    _, text = init(Target(triggers=(), consumed=False), clean(observability={"sns_topic_arn": TOPIC}),
                   forward_cdc_stopped=True)
    assert "notices" not in text


@pytest.mark.parametrize("topic", [None, TOPIC])
def test_a_clean_clone_has_nothing_that_needs_a_look(init: Any, topic: Optional[str]) -> None:
    """The default fixture: zero items that need a look, with or without an SNS topic."""
    code, text = init(Target(triggers=(), consumed=False), clean(observability={"sns_topic_arn": topic}),
                      forward_cdc_stopped=True, as_json=True)
    assert code == 0
    assert [item for item in json_of(text)["items"] if item["mark"] in ("warn", "fail")] == []


# When the clone script wrote 50-clone.yaml: from the harness clock, so its cutover_at stays after the
# fake Kinesis stream was created (NOW - 10 days) and inside its retention, whatever the date.
CLONE_WRITTEN = NOW - timedelta(hours=2)


def _clone_files(tmp_path: Path, *, host_from_clone: bool = True) -> layers.LoadedConfig:
    """config.yaml as configure writes it, and config.d/50-clone.yaml as the clone script writes it."""
    clone = "app-fallback.cluster-c1a2b3c4d5e6.ap-northeast-2.rds.amazonaws.com"
    secret = "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:rds!cluster-0a1b2c3d-AbCdEf"
    main = tmp_path / "config.yaml"
    main.write_text("source:\n  cluster_id: abc\n  cdc_stream_id: str-1\n"
                    "  kinesis_stream_arn: arn:aws:kinesis:ap-northeast-2:111122223333:stream/dfr\n"
                    "target:\n  engine: aurora-mysql\n  database: app\n"
                    + ("" if host_from_clone else f"  host: {clone}\n") +
                    "observability:\n  sns_topic_arn: " + TOPIC + "\n")
    (tmp_path / "config.d").mkdir()
    (tmp_path / "config.d" / "50-clone.yaml").write_text(
        f"# dsql-fallback-replicator: written by dfr setup clone on {CLONE_WRITTEN:%Y-%m-%dT%H:%M:%SZ} through "
        "Session Manager.\n"
        "target:\n" + (f"  host: {clone}\n" if host_from_clone else "") +
        f"  clone_of: app\n  credentials:\n    secret_arn: {secret}\n"
        "baseline:\n  start: at-timestamp\n"
        f"  cutover_at: '{CLONE_WRITTEN - timedelta(minutes=3):%Y-%m-%dT%H:%M:%SZ}'\n")
    return layers.load_layers(main, environ={}, check_permissions=False)


def _aurora(monkeypatch: pytest.MonkeyPatch, loaded: layers.LoadedConfig, writer: str = "app-fallback-1") -> None:
    """The hands-on Aurora answers (OP20): the writer and the members, the files of the configuration."""
    monkeypatch.setattr(init_cmd, "_loaded", lambda cfg: loaded)
    monkeypatch.setattr(init_cmd.target_identity, "read_server",
                        lambda db: ServerIdentity(writer, (writer,), CLONE_WRITTEN + timedelta(minutes=5)))


def test_the_aurora_fakes_of_a_clean_clone_have_nothing_that_needs_a_look(init: Any, tmp_path: Path,
                                                                          monkeypatch: pytest.MonkeyPatch) -> None:
    """Writer app-fallback-1 of the clone dfr setup clone made, an rds_superuser account for the
    replicator whose secret is RDS-managed, target.host and the secret from 50-clone.yaml: no item
    needs a look (D26, OP20)."""
    loaded = _clone_files(tmp_path)
    _aurora(monkeypatch, loaded)
    target = Target(triggers=(), consumed=False)
    before = datetime.now(timezone.utc)
    code, text = init(target, loaded.config, forward_cdc_stopped=True, as_json=True,
                      account=AccountFacts("postgres", rds_superuser=True))
    after = datetime.now(timezone.utc)
    document = json_of(text)
    assert code == 0, document
    assert [item for item in document["items"] if item["mark"] in ("warn", "fail")] == []
    [admin] = [item for item in document["items"] if item["label"] == "account" and item["mark"] == "info"]
    assert admin["verbose"] is True and "the cluster's admin user" in admin["text"]
    facts = {fact["label"]: fact["value"] for fact in document["facts"]}
    # Connected: the target item names host:port, the fact does not (re-test Q-46).
    assert facts["target"] == "writer app-fallback-1 (made by dfr setup clone) · clone of app · TLS verify-full"
    # Rule 4's moment (re-test Q-49), by the code's own helper around the call: CLONE_WRITTEN is the
    # real clock's NOW - 2h, so whether it is today depends on the hour, and the call may pass midnight.
    assert facts["configuration"] in {f"config.yaml + config.d/50-clone.yaml (dfr setup clone, "
                                      f"{when_text(CLONE_WRITTEN, moment, ago=False)})" for moment in (before, after)}
    assert target.saved_identity is not None                    # the first init that passes records it


def test_a_writer_that_is_not_the_clone_s_blocks_the_first_init(init: Any, tmp_path: Path,
                                                                monkeypatch: pytest.MonkeyPatch) -> None:
    loaded = _clone_files(tmp_path)
    _aurora(monkeypatch, loaded, writer="app-1")
    target = Target(triggers=(), consumed=False)
    code, text = init(target, loaded.config, forward_cdc_stopped=True)
    assert code == 1
    joined = " ".join(lines(text))
    assert ("✗ target the writer instance app-1 is not an instance of the clone dfr setup clone made "
            "(app-fallback-1): target.host does not reach the clone") in joined
    assert "    dfr config target.host" in text.splitlines()
    assert "[target_not_clone]" not in text                 # the [code] is --verbose's and the record's
    assert "[target_not_clone]" in init(Target(triggers=(), consumed=False), loaded.config, forward_cdc_stopped=True,
                                        verbose=True)[1]
    assert target.saved_identity is None                        # a failed init records nothing


def test_a_host_typed_by_hand_needs_a_look_and_a_later_init_is_not_asked(init: Any, tmp_path: Path,
                                                                         monkeypatch: pytest.MonkeyPatch) -> None:
    loaded = _clone_files(tmp_path, host_from_clone=False)
    _aurora(monkeypatch, loaded)
    code, text = init(Target(triggers=(), consumed=False), loaded.config, forward_cdc_stopped=True)
    assert code == 0
    assert "! target target.host was not written by dfr setup clone: check that it is the clone" in " ".join(
        lines(text))
    assert "[target_manual]" not in text                    # the [code] is --verbose's and the record's
    assert "[target_manual]" in init(Target(triggers=(), consumed=False), loaded.config, forward_cdc_stopped=True,
                                     verbose=True)[1]
    # With INIT_KEY there: no first-init check.
    record = InitRecord(datetime(2026, 12, 1, 5, 20, tzinfo=timezone.utc), "0.1.0", None, {})
    code, text = init(Target(triggers=(), consumed=False, record=record), loaded.config, forward_cdc_stopped=True)
    assert code == 0 and "target_manual" not in text


def test_the_identity_is_recorded_once(init: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    loaded = _clone_files(tmp_path)
    _aurora(monkeypatch, loaded)
    target = Target(triggers=(), consumed=False)
    init(target, loaded.config, forward_cdc_stopped=True)
    assert target.saved_identity is not None
    again = Target(triggers=(), consumed=False, identity=target.saved_identity)
    init(again, loaded.config, forward_cdc_stopped=True)
    assert again.saved_identity is None                         # one is recorded already


def test_a_value_dfr_config_set_replaced_needs_a_look_and_the_clone_s_do_not(init: Any, tmp_path: Path,
                                                                             monkeypatch: pytest.MonkeyPatch) -> None:
    """OP12: config.yaml's value replaced by 90-local.yaml needs a look with the command that takes it
    out; the clone's replacements are by design."""
    loaded = _clone_files(tmp_path)
    (tmp_path / "config.yaml").write_text((tmp_path / "config.yaml").read_text() + "policy:\n  dlq_threshold:\n"
                                          "    count: 10\n")
    (tmp_path / "config.d" / "90-local.yaml").write_text("policy:\n  dlq_threshold:\n    count: 50\n")
    loaded = layers.load_layers(tmp_path / "config.yaml", environ={}, check_permissions=False)
    _aurora(monkeypatch, loaded)
    _, text = init(Target(triggers=(), consumed=False), loaded.config, forward_cdc_stopped=True, as_json=True)
    [item] = [i for i in json_of(text)["items"] if i["label"] == "configuration" and i["mark"] == "warn"]
    assert item["text"] == ("policy.dlq_threshold.count: config.yaml says 10, config.d/90-local.yaml:3 sets 50")
    assert [c["text"] for c in item["commands"]] == ["dfr config set policy.dlq_threshold.count=",
                                                     "dfr init --confirm-migration-complete"]


def test_the_last_load_is_used_only_for_its_own_configuration(monkeypatch: pytest.MonkeyPatch,
                                                              tmp_path: Path) -> None:
    from dsql_fallback_replicator.config import loader

    loaded = _clone_files(tmp_path)
    monkeypatch.setattr(loader, "last_loaded", lambda: loaded)
    assert init_cmd._loaded(loaded.config) is loaded
    assert init_cmd._loaded(clean()) is None


# --------------------------------------------------------------------------- the judgement


def test_the_end_of_init_is_run_s_judgement_as_the_run_account_as_if_recorded(init: Any) -> None:
    """FE1: the plan runs on a connection of the replicator's account (not the admin one), judged as
    if this init's record were written: the digests of the configuration as configured."""
    target = Target(triggers=(), consumed=False)
    opened: list[bool] = []
    from .test_init_frozen import FakeDb

    def open_target(cfg: Any, admin: bool = False) -> Any:
        opened.append(admin)
        db = FakeDb(target)
        db.admin = admin  # type: ignore[attr-defined]
        return db

    cfg = clean()
    init(target, cfg, open_target=open_target, forward_cdc_stopped=True)
    [call] = target.plans
    assert call["db"].admin is False
    record = call["as_if_init"]
    assert isinstance(record, InitRecord) and record.digests == section_digests(target.outcomes[0]["cfg"])
    assert call["kinesis"] is not None                          # the stream init read: not read again
    assert opened[0] is True and False in opened


def test_the_plan_s_failures_are_init_s_and_its_own_items_are_not_repeated(init: Any) -> None:
    dead = StartupItem("fail", "dlq_threshold", "dead letters", "12 pending, at or over the threshold (10)",
                       note="list them, fix the cause, then replay them",
                       commands=(init_cmd.dfr("admin", "dlq", "list"),))
    repeated = StartupItem("fail", "stream_identity", "stream identity", "init has not recorded the stream identity")
    target = Target(triggers=(), consumed=False, plan_items=(dead, repeated))
    code, text = init(target, clean(), forward_cdc_stopped=True)
    assert code == 1 and "    dfr admin dlq list" in text.splitlines()
    assert "[dlq_threshold]" in init(target, clean(), forward_cdc_stopped=True, verbose=True)[1]
    assert "init has not recorded" not in text
    assert target.outcomes == []            # a failing check phase records nothing, not even a failure (R3)


def test_the_plan_is_not_asked_when_the_run_account_cannot_connect(init: Any) -> None:
    target = Target(triggers=(), consumed=False)
    from .test_init_frozen import FakeDb

    def open_target(cfg: Any, admin: bool = False) -> Any:
        if not admin:
            raise ReplicatorError("cannot connect to the target as dfr_run", why="password authentication failed")
        return FakeDb(target)

    code, text = init(target, clean(), open_target=open_target, forward_cdc_stopped=True)
    assert code == 1 and target.plans == [] and "✗ account" in text


def test_one_sql_error_does_not_hide_the_others(init: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    """F39: the server facts fail to read; the state store, the mapping and the baseline still report."""
    def broken(db: Any) -> Any:
        raise mysql.connector.ProgrammingError(msg="SELECT command denied", errno=1142)

    monkeypatch.setattr(init_cmd, "read_server", broken)
    target = Target(triggers=(), consumed=False)
    code, text = init(target, clean(), forward_cdc_stopped=True, as_json=True, patch_server=False)
    items = json_of(text)["items"]
    assert code == 1
    [failed] = [item for item in items if item["mark"] == "fail"]
    assert failed["label"] == "target server" and "SELECT command denied" in failed["text"]
    labels = {item["label"] for item in items}
    assert {"_dfr_meta", "mapping", "baseline", "stream identity"} <= labels


def test_the_migration_question_comes_before_the_catalogs_and_the_counts(init: Any,
                                                                         monkeypatch: pytest.MonkeyPatch) -> None:
    order: list[str] = []
    real_collect = init_cmd.collect_dsql_catalog

    def ask(target: str) -> bool:
        order.append("asked")
        return True

    target = Target(triggers=(), consumed=False)
    code, _ = init(target, clean(), ask_migration_complete=ask, order=order)
    assert code == 0
    assert order.index("asked") < order.index("dsql catalog") < order.index("counted")
    assert real_collect is not None


def test_progress_lines_go_to_the_terminal_s_stderr(init: Any) -> None:
    progress = io.StringIO()
    init(Target(triggers=(), consumed=False), clean(), forward_cdc_stopped=True, progress=progress)
    assert progress.getvalue().splitlines() == ["checking AWS…", "checking DSQL…", "reading the catalogs…",
                                                "counting rows (1 table)…"]


def test_snapshot_mode_ends_with_the_load_of_the_tables(init: Any) -> None:
    """H19: the load was a backticked command in the baseline line; it is the last command of next:."""
    cfg = clean(baseline={"mode": "snapshot", "start": "at-timestamp",
                          "cutover_at": datetime.now(timezone.utc) - timedelta(hours=1)})
    code, text = init(Target(triggers=(), consumed=False), cfg, forward_cdc_stopped=True)
    assert code == 0
    # dfr start asks, so it is the last line of its block (the asking-last rule). The default screen
    # has the first step only (the 2026-12-18 redesign); the load follows it under then: in --verbose.
    assert next_lines(text)[-1] == "    dfr start" and "then:" not in text
    assert "load the tables from DSQL" in " ".join(next_lines(text))
    _, verbose = init(Target(triggers=(), consumed=False), cfg, forward_cdc_stopped=True, verbose=True)
    assert next_lines(verbose)[-3:] == ["    dfr start", "then: load every table from DSQL:",
                                        "    dfr admin resync --all"]
    assert "`" not in text


def test_a_running_run_with_another_configuration_is_told_to_restart(init: Any) -> None:
    other = InitRecord(datetime(2026, 12, 1, 5, 20, tzinfo=timezone.utc), "0.1.0", None, {"mapping": "x"})
    code, text = init(Target(states=[lease(running=True)], triggers=(), record=other), clean())
    assert code == 0 and text.splitlines()[0 if "init passed" in text.splitlines()[0] else 1].startswith(
        "init passed; replication is on")
    # It restarts replication when it is on (S8), with this configuration.
    assert next_lines(text) == [
        "next: [host] replication runs with the configuration it started with; dfr",
        "start restarts it with this one (it shows what changes, then asks):",
        "    dfr start"]


def test_unreachable_target_for_the_plan_is_reported_once(init: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    def gone(*args: Any, **kwargs: Any) -> Any:
        raise TargetUnavailable("the connection to the target was lost", why="server closed the connection")

    monkeypatch.setattr(init_cmd, "startup_plan", gone)
    code, text = init(Target(triggers=(), consumed=False), clean(), forward_cdc_stopped=True, patch_plan=False)
    assert code == 1 and "✗ start" in text and "the connection to the target was lost" in text


# --------------------------------------------------------------------------- what a rollback loses (D39)


def _derived(target_columns: list[Any], *, known: Optional[list[str]] = None) -> tuple[Any, Any]:
    from dsql_fallback_replicator.config.model import MappingConfig
    from dsql_fallback_replicator.mapping.derive import derive_mappings

    from .catalog_builders import col, snapshot, table

    dsql = snapshot("dsql", "aurora-dsql",
                    table("app.customers", [col("id", "int8", nullable=False), col("first", "text"),
                                            col("full_name", "text")], ("id",)),
                    table("app.new_t", [col("id", "int8", nullable=False)], ("id",)))
    target = snapshot("target", "aurora-postgresql", table("app.customers", target_columns, ("id",)))
    return derive_mappings(dsql, target, MappingConfig(), "aurora-postgresql",
                           known_source_tables=known), dsql


def _step(monkeypatch: pytest.MonkeyPatch, mappings: Any, dsql: Any, *, started: bool = False) -> list[Any]:
    from .test_init_checks import _mapping_step

    checks, went_on = _mapping_step(monkeypatch, config("aurora-postgresql"), mappings, dsql, consumed=started)
    assert went_on
    return checks.items


def test_a_generated_target_column_is_a_note_with_verbose_only(monkeypatch: pytest.MonkeyPatch) -> None:
    """H17, D-D: the target computes full_name from the replicated columns: nothing to decide, no warning,
    and status, rollback and the metric do not name it (catalog_refresh.columns_not_replicated)."""
    from dsql_fallback_replicator.supervisor.catalog_refresh import columns_not_replicated

    from .catalog_builders import col

    mappings, dsql = _derived([col("id", "int8", nullable=False, cast_type="bigint"), col("first", "text"),
                               col("full_name", "text", generated=True)], known=["app.customers"])
    customers = mappings.tables["app.customers"]
    assert customers.computed_source_columns == ("full_name",) and customers.warnings == ()
    assert columns_not_replicated(mappings) == {}
    items = _step(monkeypatch, mappings, dsql)
    [note] = [item for item in items if "computed on the target" in item.detail]
    assert (note.state, note.label, note.detail, note.verbose) == ("info", "mapping",
                                                                   "app.customers.full_name: computed on the target",
                                                                   True)
    assert not [item for item in items if item.state == "warn" and "full_name" in item.detail]


def test_a_dsql_column_the_target_lacks_needs_a_look_with_both_remedies(monkeypatch: pytest.MonkeyPatch) -> None:
    from .catalog_builders import col

    mappings, dsql = _derived([col("id", "int8", nullable=False, cast_type="bigint"), col("first", "text")],
                              known=["app.customers"])
    items = _step(monkeypatch, mappings, dsql, started=True)
    [look] = [item for item in items if item.code == "columns_not_replicated"]
    assert look.state == "warn" and look.detail == (
        "app.customers.full_name: a DSQL column the target does not have; a rollback loses its values")
    # Each remedy a → block of its own (Check.alternatives, S13; V2 P3), not "the first three; ...
    # the last two" over one list.
    assert [(note, [c.text for c in commands]) for note, commands in look.remedies] == [
        ("to keep its values, add it on the target, then map and copy the table",
         ["dfr shell target --write", "dfr admin mapping refresh", "dfr admin resync --tables app.customers"]),
        ("or leave it out on purpose", ["dfr config set mapping.exclude_columns.app.customers+=full_name", "dfr init"])]
    assert problems([c for _, commands in look.remedies for c in commands]) == []
    # derive's warning for it is not repeated as a note
    assert not [item for item in items if item.state == "info" and "has no target column" in item.detail]
    # Read back from the document (dfr start's preview of its check child), each remedy is still a
    # block of its own: one block of all five commands, pasted whole, ran both ways at once (add the
    # column and copy the table, then leave it out). The JSON's fields are as before, its one note
    # naming where each remedy's commands are (the review of the visual style v2, SAFE-1).
    report = Report(command="check", config=HOST_CONFIG, checks=[look], verdict="check: replication would start; "
                    "1 item needs a look")
    document = render_json(report)
    item = document["items"][0]
    assert item["note"] == ("to keep its values, add it on the target, then map and copy the table (the first 3 "
                            "commands); or leave it out on purpose (the last 2 commands)")
    assert [c["text"] for c in item["commands"]] == [c.text for _, commands in look.remedies for c in commands]
    assert "alternatives" not in item
    back = from_json(json.loads(json.dumps(document)))
    assert back.checks[0].remedies == look.remedies
    assert render_text(back) == render_text(report)
    assert render_text(back).count("→") == 2 and "copy from here: 5 lines" not in render_text(back)


def test_a_new_dsql_table_the_target_lacks_needs_a_look(monkeypatch: pytest.MonkeyPatch) -> None:
    from .catalog_builders import col

    mappings, dsql = _derived([col("id", "int8", nullable=False, cast_type="bigint"), col("first", "text"),
                               col("full_name", "text")], known=["app.customers"])
    items = _step(monkeypatch, mappings, dsql, started=True)
    [look] = [item for item in items if item.code == "new_tables"]
    assert look.detail == "app.new_t: a new DSQL table the target does not have; a rollback loses its rows"
    assert look.action == "to keep its rows, create it on the target, then map and copy it"
    assert [(note, [c.text for c in commands]) for note, commands in look.alternatives] == [
        ("or leave it out on purpose", ["dfr config set mapping.exclude_tables+=app.new_t", "dfr init"])]
    assert problems([c for _, commands in look.remedies for c in commands]) == []


def test_a_generated_target_key_column_stays_infeasible() -> None:
    from .catalog_builders import col

    mappings, _ = _derived([col("id", "int8", nullable=False, cast_type="bigint", generated=True)])
    customers = mappings.tables["app.customers"]
    assert customers.classification.value == "infeasible"
    assert "target primary key column id is a generated column" in customers.reasons
