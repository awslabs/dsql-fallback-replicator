# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""NC-33 over the existing-mode screens (batch F's review, F-07 and F-UX-14): no screen dfr
prints for a database it did not make says "the clone", "clone's" or "cut over day". The access
script in each of its stops and endings, the AWS part of its teardown, the host part's preview and
done screens, the rollback's dry run and apply, and the status notes. The words stay where they
are a name, not a screen's: ``--delete-clone``, ``target.clone_of``."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from dsql_fallback_replicator.supervisor import health
from dsql_fallback_replicator.target.triggers import RestoreAction

from . import test_existing_access as access
from . import test_rollback_existing as rollback
from . import test_teardown_existing as teardown_existing
from .test_cutback_output import Scenario, late, trigger
from .test_rollback_existing import existing  # noqa: F401  (the fixture)
from .test_setup_forms import run
from .test_teardown_existing import recorded  # noqa: F401  (the fixture)

CLONE_WORDS = re.compile(r"the clone|cut over day|clone's")
# Names, not words of a screen.
NAMES = re.compile(r"--delete-clone|target\.clone_of")


def _found(text: str) -> list[str]:
    return [line for line in text.splitlines() if CLONE_WORDS.search(NAMES.sub("", line))]


def _access_runs(tmp_path: Path) -> list[tuple[str, str]]:
    a = access
    master = a._config(credentials={"secret_arn": a.MASTER})
    iam = a._config("aurora-postgresql", credentials={"iam_auth": True, "username": "dfr"})
    iam_facts = a._facts(engine="aurora-postgresql", port=5432, iam="True")
    shared = a.account(groups=(a.DB_GROUP, a.SHARED_GROUP),
                       nics={a.SHARED_GROUP: "interface\\ti-0999888877776666a\\t123\\tx\\n"})
    runs = {
        "first": (a._script(), a.account(), None),
        "ready": (a._script(), a.account(), {"INGRESS_GROUP": a.DB_GROUP}),
        "master": (a._script(master), a.account(facts=a._facts(master=a.MASTER),
                                                 secrets={a.MASTER: "rds!cluster-1111\\tNone"}), None),
        "shared": (a._script(), shared, {"INGRESS_GROUP": a.SHARED_GROUP}),
        "vpc": (a._script(), a.account(vpcs={a.DB_GROUP: "vpc-2"}), {"INGRESS_GROUP": a.DB_GROUP}),
        "iam": (a._script(iam), a.account(facts=iam_facts), {"INGRESS_GROUP": a.DB_GROUP}),
        "rehearsal": (a._script(path="/etc/dsql-fallback-replicator/rehearsal.yaml"), a.account(),
                      {"INGRESS_GROUP": a.DB_GROUP}),
        "offline": (a._script(), a.account(online=False), None),
        "instance": (a._script(a._config(host=a.DB_INSTANCE, platform="rds")),
                     a.account(facts=a._facts(endpoint=a.DB_INSTANCE, part_of="reporting-db-cluster")), None),
    }
    said = []
    for label, (script, cases, env) in runs.items():
        ran = a._run(tmp_path / label, script, cases, env)
        said.append((label, ran.out + ran.err))
    return said


def test_no_access_screen_says_clone_words(tmp_path: Path) -> None:
    for label, text in _access_runs(tmp_path):
        assert _found(text) == [], (label, text)


def test_no_screen_of_the_existing_teardown_s_aws_part_says_clone_words(tmp_path: Path) -> None:
    t = teardown_existing
    cases = [t.rule_is(t.facts()), *t.EXISTING_ACCOUNT]
    for label, env, rule in (("plan", None, t.facts()), ("go", {"TEARDOWN": "yes"}, t.facts()),
                             ("kept", {"TEARDOWN": "yes"}, t.facts(source="sg-0eee0000eeee0000e"))):
        ran = run(t.script(), tmp_path / label, [t.rule_is(rule), *cases[1:]], env=env)
        assert _found(ran.out + ran.err) == [], (label, ran.out + ran.err)


def test_no_screen_of_the_existing_teardown_s_host_part_says_clone_words(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch, recorded: None) -> None:  # noqa: F811
    t = teardown_existing
    _, preview, _ = t.teardown(tmp_path / "preview", t.existing_host(), cfg=t.existing_config(),
                               monkeypatch=monkeypatch)
    _, done, _ = t.teardown(tmp_path / "done", t.existing_host(), yes=True, cfg=t.existing_config(),
                            monkeypatch=monkeypatch)
    for label, text in (("preview", preview), ("done", done)):
        assert _found(text) == [], (label, text)


def test_no_rollback_screen_says_clone_words(monkeypatch: pytest.MonkeyPatch, existing: None) -> None:  # noqa: F811
    _, dry = rollback._cutback(monkeypatch, late())
    statement = trigger("orders_bu").statement
    rollback._restores(monkeypatch, [
        RestoreAction("app.orders_bi", "app.orders", True, "`app`@`%`", "`app`@`%`"),
        RestoreAction("app.orders_bu", "app.orders", False, "`app`@`%`", None,
                      "1227 (42000): Access denied; you need the SET_USER_ID privilege", statement=statement)], [])
    _, apply = rollback._cutback(monkeypatch, Scenario(saved=[trigger("orders_bi"), trigger("orders_bu")]), "apply",
                                 reason="DSQL incident INC-1", verbose=True)
    for label, text in (("dry run", dry), ("apply", apply)):
        assert _found(text) == [], (label, text)


def test_no_status_note_says_clone_words() -> None:
    doc = {"aurora": {"inactive_slots": ["dfr_slot", "other"]},
           "tables": {"unmapped_new": 2, "unmapped_new_tables": ["app.a", "app.b"],
                      "columns_not_replicated": {"app.a": ["c"]}},
           "verify": {"failing_tables": {"app.a": "x"}, "mismatching_tables": ["app.a"]}}
    for code in sorted(set(health.ACTIONS) | set(health.COMMANDS)):
        note = health.action_for(code, doc, existing="reporting-db") or ""
        commands = " ".join(c.text for c in health.commands_for(code, doc, existing="reporting-db"))
        assert _found(f"{note}\n{commands}") == [], code
