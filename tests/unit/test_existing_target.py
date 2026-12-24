# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Batch F, group G1: replication into a database that exists now (``target.existing``, no clone).

The key and its validators (NC-01..05, NC-51), the digests (NC-06), the access record's trust and
the target lock (NC-49, NC-50), ``dfr configure``'s existing branch (NC-08..14), and init and start
in existing mode (NC-35..40, NC-60, NC-61, NC-63), with the guidance that names no new form
(NC-33, NC-34). Clone mode byte for byte is test_clone_mode_unchanged.py's."""

from __future__ import annotations

import copy
import io
import json
import os
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Callable, Optional

import pytest
import yaml
from pydantic import ValidationError

from dsql_fallback_replicator import host_state, runnable
from dsql_fallback_replicator.cli import (commands, config_cmd, configure_cmd, init_checks, init_cmd, next_cmd,
                                          password_cmd, setup_cmd, startup_report)
from dsql_fallback_replicator.cli.output import Checklist
from dsql_fallback_replicator.cli.start_cmd import StartOptions
from dsql_fallback_replicator.config.digest import all_digests, section_digests, touches_init
from dsql_fallback_replicator.config.layers import load_layers
from dsql_fallback_replicator.config.model import ReplicatorConfig
from dsql_fallback_replicator.errors import ConfigError, ReplicatorError
from dsql_fallback_replicator.meta import stream_identity
from dsql_fallback_replicator.supervisor import health
from dsql_fallback_replicator.target import identity as target_identity
from dsql_fallback_replicator.target import triggers
from dsql_fallback_replicator.target.catalog import TriggerInfo
from dsql_fallback_replicator.target.server import AccountFacts, ForeignKeyChild, ServerFacts

from .conftest import _MINIMAL

NOW = datetime(2026, 12, 1, 5, 0, tzinfo=timezone.utc)
CLUSTER = "reporting-db.cluster-c1a2b3c4d5e6.ap-northeast-2.rds.amazonaws.com"
INSTANCE = "reporting-db.c1a2b3c4d5e6.ap-northeast-2.rds.amazonaws.com"
# The words NC-33 keeps off every existing-mode screen.
CLONE_WORDS = re.compile(r"the clone|cut over day|clone's")


def _config(engine: str = "aurora-mysql", *, host: str = CLUSTER, platform: str = "aurora", mode: str = "snapshot",
            **target: Any) -> ReplicatorConfig:
    data = copy.deepcopy(_MINIMAL)
    data["target"].update(engine=engine, host=host, platform=platform, existing="reporting-db", **target)
    data["baseline"] = {"mode": mode}
    if mode == "declared":
        data["baseline"].update(start="at-timestamp", cutover_at="2026-11-30T09:00:00Z")
    return ReplicatorConfig.model_validate(data)


def _refused(**changes: Any) -> str:
    data = copy.deepcopy(_MINIMAL)
    target = changes.pop("target", {})
    data["target"].update(target)
    data.update(changes)
    with pytest.raises(ValidationError) as caught:
        ReplicatorConfig.model_validate(data)
    return str(caught.value)


# --------------------------------------------------------------------------- the key (NC-01..05, NC-51)


def test_target_existing_names_the_database_whose_rds_endpoint_target_host_is() -> None:
    assert _config().target.existing == "reporting-db"
    assert _config(host=INSTANCE, platform="rds").target.platform == "rds"
    china = _config(host="reporting-db.cluster-c1a2b3.cn-north-1.rds.amazonaws.com.cn")
    assert china.target.noun() == "reporting-db"
    clone = ReplicatorConfig.model_validate({**copy.deepcopy(_MINIMAL), "target": {
        **_MINIMAL["target"], "host": "app-fallback.cluster-c1a2b3.ap-northeast-2.rds.amazonaws.com",
        "clone_of": "app"}})
    assert clone.target.noun() == "the clone"
    assert ReplicatorConfig.model_validate(copy.deepcopy(_MINIMAL)).target.noun() == "the target"


def test_the_screens_name_the_target_by_its_clone_or_its_database() -> None:
    """The re-test's P-6: the would-change list, the migration question and status's Target row
    named the target by its endpoint only. The clone's id is its RDS endpoint's first name part;
    a CNAME names no identifier, so it is the host; a bare database id (``dsql``) would read as
    DSQL, so it is ``the database <id>``."""
    clone = {**copy.deepcopy(_MINIMAL), "target": {
        **_MINIMAL["target"], "host": "app-fallback.cluster-c1a2b3.ap-northeast-2.rds.amazonaws.com",
        "clone_of": "app"}}
    assert ReplicatorConfig.model_validate(clone).target.place() == "the clone app-fallback of app"
    # The migration question's name says the Region the endpoint held (the review of re-test batch 8, S1).
    assert (ReplicatorConfig.model_validate(clone).target.place(region=True)
            == "the clone app-fallback of app in ap-northeast-2")
    clone["target"]["host"] = "db.example.com"
    assert ReplicatorConfig.model_validate(clone).target.place() == "db.example.com"
    assert ReplicatorConfig.model_validate(clone).target.place(region=True) == "db.example.com"
    assert _config().target.place() == "the database reporting-db"
    assert ReplicatorConfig.model_validate(copy.deepcopy(_MINIMAL)).target.place() == _MINIMAL["target"]["host"]
    assert (ReplicatorConfig.model_validate(copy.deepcopy(_MINIMAL)).target.place(region=True)
            == _MINIMAL["target"]["host"])


@pytest.mark.parametrize(("host", "words"), [
    ("reporting.example.com", "a CNAME or an address cannot be checked"),
    ("10.0.0.12", "a CNAME or an address cannot be checked"),
    ("reporting-db.cluster-custom-c1a2b3.ap-northeast-2.rds.amazonaws.com", "is a custom endpoint"),
    ("reporting-db.proxy-c1a2b3.ap-northeast-2.rds.amazonaws.com", "is an RDS Proxy endpoint"),
    ("other-db.cluster-c1a2b3.ap-northeast-2.rds.amazonaws.com", "but target.host names other-db"),
])
def test_a_host_that_does_not_name_the_database_is_refused(host: str, words: str) -> None:
    assert words in _refused(target={"host": host, "existing": "reporting-db"})


def test_an_instance_endpoint_needs_platform_rds_and_one_key_of_the_two() -> None:
    text = _refused(target={"host": INSTANCE, "existing": "reporting-db"})
    assert "set target.platform=rds" in text
    assert "target.clone_of" in _refused(target={"existing": "app", "clone_of": "app"})
    assert "an RDS identifier" in _refused(target={"existing": "2-db"})


def test_a_declared_baseline_needs_the_time_the_database_held_what_dsql_held() -> None:
    text = _refused(target={"host": CLUSTER, "existing": "reporting-db"}, baseline={"mode": "declared"})
    assert "the time the database last held what DSQL held" in text
    assert _config(mode="declared").baseline.mode == "declared"


def test_the_digests_and_touches_init_leave_out_existing_and_access() -> None:
    plain = ReplicatorConfig.model_validate({**copy.deepcopy(_MINIMAL), "target": {
        **_MINIMAL["target"], "host": CLUSTER}, "baseline": {"mode": "snapshot"}})
    keyed = _config("aurora-postgresql", access={"database": "reporting-db", "reached": True})
    assert section_digests(plain) == section_digests(keyed)
    assert all_digests(plain) == all_digests(keyed)
    assert not touches_init(["target.existing", "target.access.reached", "target.access"])
    assert touches_init(["target.host"])


def test_existing_assignments_validate_on_a_default_configuration() -> None:
    data = copy.deepcopy(_MINIMAL)
    data["target"]["host"] = INSTANCE
    cfg = ReplicatorConfig.model_validate(data)
    words = config_cmd.existing_assignments(cfg, "reporting-db")
    assert "target.existing=reporting-db" in words and "target.platform=rds" in words
    for word in words:
        key, value = word.split("=", 1)
        section, _, name = key.partition(".")
        node = data.setdefault(section, {})
        for part in name.split(".")[:-1]:
            node = node.setdefault(part, {})
        node[name.split(".")[-1]] = value
    assert ReplicatorConfig.model_validate(data).target.existing == "reporting-db"


# --------------------------------------------------------------------------- the record and the lock (NC-49, NC-50)


def _installed(tmp_path: Path, *, access: Optional[str] = None, mode: int = 0o644) -> Path:
    data = copy.deepcopy(_MINIMAL)
    data["target"].update(host=CLUSTER, existing="reporting-db")
    data["baseline"] = {"mode": "snapshot"}
    data["observability"] = {"activity_log": None}
    path = tmp_path / "config.yaml"
    path.write_text(yaml.safe_dump(data, sort_keys=False), encoding="utf-8")
    path.chmod(0o640)
    if access is not None:
        directory = tmp_path / "config.d"
        directory.mkdir(mode=0o750, exist_ok=True)
        drop_in = directory / "50-access.yaml"
        drop_in.write_text(f"target:\n  access:\n    database: {access}\n    reached: true\n", encoding="utf-8")
        drop_in.chmod(mode)
    return path


@pytest.fixture
def root_is_me(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(host_state, "ROOT_UID", os.getuid())


def test_the_access_record_is_trusted_only_from_roots_own_file(tmp_path: Path, root_is_me: None) -> None:
    path = _installed(tmp_path, access="reporting-db")
    loaded = load_layers(path, environ={})
    assert host_state.access_record(loaded, path) is not None
    # A value from the environment is not the record's.
    assert host_state.access_record(load_layers(path, environ={"DFR__TARGET__ACCESS__REACHED": "false"}),
                                    path) is None
    # A file its group can write is refused by the loader itself, and never trusted.
    drop_in = tmp_path / "config.d" / "50-access.yaml"
    drop_in.chmod(0o664)
    assert not host_state._root_file(drop_in)
    with pytest.raises(ConfigError):
        load_layers(path, environ={})


def test_the_record_of_another_database_is_no_record(tmp_path: Path, root_is_me: None) -> None:
    path = _installed(tmp_path, access="other-db")
    assert host_state.access_record(load_layers(path, environ={}), path) is None


def test_a_file_not_roots_is_not_trusted(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(host_state, "ROOT_UID", os.getuid() + 1)
    path = _installed(tmp_path, access="reporting-db")
    assert host_state.access_record(load_layers(path, environ={}), path) is None


def test_the_target_is_locked_by_the_record_and_by_existing_init(tmp_path: Path, root_is_me: None) -> None:
    path = _installed(tmp_path, access="reporting-db")
    loaded = load_layers(path, environ={})
    state = tmp_path / "state"
    state.mkdir()
    locked = host_state.target_lock(loaded.config, loaded, path, state)
    assert isinstance(locked, ReplicatorError) and "the access to reporting-db is recorded" in locked.what
    assert [c.text for c in locked.commands] == ["dfr teardown"]
    (tmp_path / "bare").mkdir()
    bare = _installed(tmp_path / "bare")
    loaded = load_layers(bare, environ={})
    assert host_state.target_lock(loaded.config, loaded, bare, state) is None
    host_state.write_existing_init(state, database="reporting-db", host=CLUSTER, port=3306, at=NOW,
                                   config_path=bare)
    locked = host_state.target_lock(loaded.config, loaded, bare, state)
    assert locked is not None and locked.what.startswith("init ran on reporting-db (target.existing)")
    assert host_state.remove_existing_init(state, bare)
    assert host_state.target_lock(loaded.config, loaded, bare, state) is None


def test_another_configuration_s_init_file_locks_nothing_here(tmp_path: Path) -> None:
    """F-3: the lock is the configuration's own file (existing-init-<stem>.json): a rehearsal's
    init, or another file's, neither locks this one nor is read or removed for it, in either mode."""
    state = tmp_path / "state"
    state.mkdir()
    (tmp_path / "rehearsal").mkdir()
    rehearsal = _installed(tmp_path / "rehearsal").rename(tmp_path / "rehearsal" / "rehearsal.yaml")
    host_state.write_existing_init(state, database="reporting-db", host=CLUSTER, port=3306, at=NOW,
                                   config_path=rehearsal)
    assert host_state.existing_init_path(state, rehearsal).name == "existing-init-rehearsal.json"
    (tmp_path / "service").mkdir()
    service = _installed(tmp_path / "service")
    loaded = load_layers(service, environ={})
    assert host_state.read_existing_init(state, service) is None
    assert host_state.target_lock(loaded.config, loaded, service, state) is None
    assert host_state.remove_existing_init(state, service) is False
    assert host_state.read_existing_init(state, rehearsal) is not None
    # A clone-mode configuration is not locked by it either.
    data = copy.deepcopy(_MINIMAL)
    data["target"].update(host="app-fallback.cluster-c1a2b3c4d5e6.ap-northeast-2.rds.amazonaws.com",
                          clone_of="app")
    (tmp_path / "clone").mkdir()
    clone = tmp_path / "clone" / "config.yaml"
    clone.write_text(yaml.safe_dump(data, sort_keys=False), encoding="utf-8")
    clone_loaded = load_layers(clone, environ={})
    assert host_state.target_lock(clone_loaded.config, clone_loaded, clone, state) is None
    # Two files with one stem in two directories: the record names its file, so neither is the other's.
    (tmp_path / "twin").mkdir()
    twin = _installed(tmp_path / "twin").rename(tmp_path / "twin" / "rehearsal.yaml")
    assert host_state.read_existing_init(state, twin) is None
    with pytest.raises(FileExistsError):
        host_state.write_existing_init(state, database="reporting-db", host=CLUSTER, port=3306, at=NOW,
                                       config_path=twin)


def test_config_set_refuses_a_locked_key_and_keeps_port_and_credentials(tmp_path: Path,
                                                                         monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(config_cmd, "unit_phase", lambda: "never")
    monkeypatch.setattr(config_cmd, "replication_started", lambda cfg, environ, **kw: None)
    monkeypatch.setattr(config_cmd, "_is_root", lambda: True)
    path = _installed(tmp_path)
    state = tmp_path / "state"
    state.mkdir()
    host_state.write_existing_init(state, database="reporting-db", host=CLUSTER, port=3306, at=NOW,
                                   config_path=path)
    environ = {"DFR_STATE_DIR": str(state)}

    said: list[str] = []

    def set_(*words: str, by: Optional[str] = None) -> int:
        from dsql_fallback_replicator.cli.prompt import Gate

        out, err = io.StringIO(), io.StringIO()
        try:
            return config_cmd.run_config("set", config_path=str(path), file=None, label=None, keys=[],
                                         assignments=list(words), changed=False, as_json=False, by=by,
                                         environ=environ, out=out, err=err, stdin=io.StringIO(), gate=Gate("go"),
                                         if_set=False, stream=lambda cfg: None)
        finally:
            said.append(" ".join((out.getvalue() + err.getvalue()).split()))

    with pytest.raises(ReplicatorError) as caught:
        set_("target.host=reporting-db-2.cluster-c1a2b3.ap-northeast-2.rds.amazonaws.com",
             "target.existing=reporting-db-2")
    assert "init ran on reporting-db" in caught.value.what
    assert [c.text for c in caught.value.commands] == ["dfr teardown"]
    assert set_("target.port=3307") == 0
    # The access again first, then the check, which passes only after it (F-UX-17).
    assert said[-1].index("next: [admin shell] grant the access again (getting started, Grant access to an"
                          " existing database): cd ~/dfr-setup && ./dfr-run access") \
        < said[-1].index("then: replication uses it when it starts; to see what the checks say now: dfr check")
    assert set_("target.credentials.secret_arn=arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:"
                "dfr-other-AbCdEf") == 0
    with pytest.raises(ConfigError) as access:
        set_("target.access.reached=true")
    assert "only ./dfr-run access writes it" in access.value.what


# --------------------------------------------------------------------------- configure (NC-08..14)


def _ask(answers: dict[str, str], asked: list[str]) -> Callable[[str, Optional[str], Callable[[str], Optional[str]]],
                                                                  str]:
    def ask(prompt: str, default: Optional[str], check: Callable[[str], Optional[str]]) -> str:
        asked.append(prompt)
        answer = next((value for key, value in answers.items() if prompt.startswith(key)), "") or (default or "")
        refusal = check(answer)
        assert refusal is None, (prompt, answer, refusal)
        return answer
    return ask


EXISTING_ANSWERS = {
    "Target engine": "aurora-mysql",
    "AWS Region": "",
    "AWS account id": "",
    "Aurora DSQL cluster id": "exampleclusterid0123456789",
    "Kinesis stream": "",
    "Where does the replicator write": "2",
    "Writer endpoint of that database": INSTANCE,
    "Does reporting-db hold": "1",
    "Where should the replicator read the target's password": "2",
    "User name of the account": "dfr_run",
    "Name of the variable": "",
    "DSQL schemas": "ecommerce",
    "SNS topic": "",
}


def test_configure_writes_an_instance_endpoint_as_platform_rds() -> None:
    asked: list[str] = []
    data = configure_cmd.interview(_ask(EXISTING_ANSWERS, asked), ("ap-northeast-2", "111122223333"), now=NOW)
    target = data["target"]
    assert target["existing"] == "reporting-db" and target["host"] == INSTANCE and target["platform"] == "rds"
    assert "clone_of" not in target
    assert data["baseline"]["mode"] == "snapshot"
    assert not any(prompt.startswith("Name for the clone") for prompt in asked)
    text = configure_cmd.render(data, now=NOW)
    assert "on a database others use" in text and "(runbook, Database accounts)." in text
    ReplicatorConfig.model_validate(yaml.safe_load(text))


def test_the_target_host_option_is_said_and_refused_when_not_a_writer_endpoint() -> None:
    told: list[str] = []
    asked: list[str] = []
    answers = {key: value for key, value in EXISTING_ANSWERS.items() if not key.startswith("Where does")}
    data = configure_cmd.interview(_ask(answers, asked), ("ap-northeast-2", "111122223333"), say=told.append,
                                   target_host=CLUSTER, now=NOW)
    assert data["target"]["existing"] == "reporting-db"
    assert not any(prompt.startswith("Where does the replicator write") for prompt in asked)
    assert any(line.startswith("· the target: reporting-db, a database that exists now") for line in told)
    assert asked[0].startswith(configure_cmd.ENGINE_HINTED)
    for host in ("reporting-db.cluster-ro-c1a2b3.ap-northeast-2.rds.amazonaws.com",
                 "reporting-db.proxy-c1a2b3.ap-northeast-2.rds.amazonaws.com", "reporting.example.com"):
        assert isinstance(configure_cmd.target_host_refusal(host), ConfigError), host
    assert configure_cmd.target_host_refusal(CLUSTER) is None


def test_a_declared_time_in_the_future_is_refused_against_the_given_clock() -> None:
    later = (NOW + timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
    earlier = (NOW - timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
    seen: list[Optional[str]] = []

    def ask(prompt: str, default: Optional[str], check: Callable[[str], Optional[str]]) -> str:
        if prompt.startswith("Time of the cut over"):
            seen.append(check(later))
            assert check(earlier) is None
            return earlier
        if prompt.startswith("Does reporting-db hold"):
            return "2"
        return _ask(EXISTING_ANSWERS, [])(prompt, default, check)

    data = configure_cmd.interview(ask, ("ap-northeast-2", "111122223333"), now=NOW)
    assert seen and seen[0] is not None and "not in the future" in seen[0]
    assert data["baseline"] == {"mode": "declared", "start": "at-timestamp", "cutover_at": earlier}
    # The preview shows what is written, the declared time too (F-UX-02).
    preview = "\n".join(configure_cmd._preview_lines(data, None))
    assert re.search(rf"^  baseline\.cutover_at +{earlier}$", preview, flags=re.M), preview
    assert re.search(r"^  baseline\.mode +declared$", preview, flags=re.M)


def test_the_clone_s_preview_has_no_baseline() -> None:
    data = {"target": {"host": "h", "clone_of": "orig"}, "source": {"cluster_id": "c"}}
    assert not [line for line in configure_cmd._preview_lines(data, None) if "baseline" in line]


def test_the_target_host_line_wraps_within_76_columns_and_the_secret_question_says_what_access_takes() -> None:
    long_id = "r" * 63
    host = f"{long_id}.cluster-c1a2b3c4d5e6.ap-northeast-2.rds.amazonaws.com"
    told: list[str] = []
    asked: list[str] = []
    answers = {**{key: value for key, value in EXISTING_ANSWERS.items() if not key.startswith("Where does")},
               "Where should the replicator read the target's password": "1",
               "ARN of the secret": "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:dfr-run-QwE456",
               "Does " + long_id + " hold": "1"}
    configure_cmd.interview(_ask(answers, asked), ("ap-northeast-2", "111122223333"), say=told.append,
                            target_host=host, now=NOW)
    lines = [line for line in told if line.startswith("· the target:") or line.startswith("  ")]
    assert lines[0].startswith("· the target:") and len(lines) >= 2
    assert all(len(line) <= 76 for line in lines), lines
    assert " ".join(" ".join(lines).split()) == configure_cmd.TARGET_HOST_LINE.format(id=long_id)
    # The master user's secret is what the access script refuses without MASTER_SECRET=yes (F-UX-08).
    [secret] = [prompt for prompt in asked if prompt.startswith("ARN of the secret")]
    assert f"a dedicated account for the replicator on {long_id} (dfr setup sql prints its statements for" in secret
    assert "refuses the master user's secret unless MASTER_SECRET=yes" in secret and "for now" not in secret


# --------------------------------------------------------------------------- init: the pure checks


def test_existing_lines_by_engine_triggers_foreign_keys_and_baseline() -> None:
    data = {"would_change": [{"where": CLUSTER, "what": "save and drop 2 MySQL triggers of replicated tables",
                              "names": ["app.orders.audit", "app.items.audit"]}],
            "fk_children": ["app.notes"]}
    lines = init_cmd.existing_lines(_config(), data)
    text = "\n".join(lines)
    assert lines[0] == "The target is reporting-db, a database that exists now (target.existing)."
    assert "saves and drops 2 triggers (app.orders.audit, app.items.audit)" in " ".join(text.split())
    assert "rows of 1 table outside the replication (app.notes)" in " ".join(text.split())
    assert "the first load (dfr admin resync --all)" in text
    declared = "\n".join(init_cmd.existing_lines(_config("aurora-postgresql", mode="declared"), {}))
    assert "init creates the schema _dfr_meta on it" in declared
    assert "first load" not in declared and "foreign keys" not in declared
    assert all(len(line) <= 76 for line in lines)
    assert not CLONE_WORDS.search(text + declared)


def test_existing_rows_and_foreign_keys_fail_until_accepted() -> None:
    cfg = _config()
    for accepted in (False, True):
        checks = Checklist()
        options = init_checks.CheckOptions(rerun=("init",), accept_target_rows=accepted)
        init_checks.existing_rows(cfg, ["app.orders"], 3, checks, options)
        init_checks.existing_fk_children(cfg, [ForeignKeyChild("app.notes", "app.orders", "CASCADE")], checks,
                                         options)
        rows, keys = checks.items
        assert rows.code == "existing_rows" and keys.code == "existing_fk_children"
        assert {rows.state, keys.state} == {"warn" if accepted else "fail"}
        assert "1 of 3 replicated tables on reporting-db holds rows (app.orders)" in rows.detail
        assert "ON DELETE CASCADE" in keys.detail
        assert [c.text for c in rows.commands] == ([] if accepted else ["dfr init --accept-target-rows"])


def test_the_definers_are_disclosed_only_when_not_the_connected_account() -> None:
    checks = Checklist()
    init_checks.existing_triggers(_config(), ["`app`@`%`", "`dfr_admin`@`%`"], "dfr_admin@%", checks)
    (item,) = checks.items
    assert item.code == "existing_triggers" and "1 of the saved triggers" in item.detail and "`app`@`%`" in item.detail
    quiet = Checklist()
    init_checks.existing_triggers(_config(), ["`dfr_admin`@`%`"], "dfr_admin@%", quiet)
    assert quiet.items == []


def test_the_owner_remedies_carry_no_command_that_changes_the_database() -> None:
    cfg = _config()
    checks = Checklist()
    facts = ServerFacts("aurora-mysql", "8.0.36", (8, 0, 36), "3.06.0", binlog="ROW", max_allowed_packet=4 << 20)
    init_checks.server(cfg, facts, checks, init_checks.CheckOptions())
    statement = Checklist()
    init_checks.server(cfg, ServerFacts("aurora-mysql", "8.0.36", (8, 0, 36), "3.06.0", binlog="STATEMENT"), statement,
                       init_checks.CheckOptions())
    slots = Checklist()
    pg = _config("aurora-postgresql")
    init_checks.server(pg, ServerFacts("aurora-postgresql", "16.4", (16, 4), "16.4", inactive_slots=(("old", 1 << 30),)),
                       slots, init_checks.CheckOptions())
    items = [*checks.items, *statement.items, *slots.items]
    notes = " ".join(item.action or "" for item in items)
    assert "reporting-db's owner" in notes and "dfr does not change its settings" in notes
    assert "it keeps WAL on reporting-db: ask its owner whether it is still used" in notes
    assert not [c.text for item in items for c in item.commands]
    assert "parameter group" not in notes
    assert init_checks.log_bin_note("reporting-db").startswith("reporting-db's owner sets "
                                                                "log_bin_trust_function_creators = 1")


def test_the_master_user_as_run_account_is_a_warn_with_setup_sql() -> None:
    for facts, admin in ((AccountFacts("admin"), False), (AccountFacts("dfr", rds_superuser=True), False),
                         (AccountFacts("app"), True)):
        checks = Checklist()
        init_checks.account(facts, checks, admin_user=admin, existing="reporting-db",
                            engine="aurora-postgresql" if facts.rds_superuser else "aurora-mysql")
        (item,) = checks.items
        assert item.state == "warn" and "the replicator logs in as reporting-db's master user" in item.detail
        assert [c.text for c in item.commands] == ["dfr setup sql"]
    quiet = Checklist()
    init_checks.account(AccountFacts("dfr_run"), quiet, existing="reporting-db")
    assert quiet.items == []


def test_the_first_init_finds_the_database_not_a_clone() -> None:
    server = target_identity.ServerIdentity(instance="reporting-db-instance-1", members=(), started_at=None)
    check = target_identity.first_init_check(_config(), server, host_from_clone=False)
    assert check is not None and (check.code, check.mark) == ("target_existing", "ok")
    assert check.text == "writer reporting-db-instance-1 of reporting-db (target.existing: teardown leaves it and its data)"


def test_another_setups_meta_is_refused_without_the_reset() -> None:
    old = stream_identity.StreamIdentity("otherclusterid0123456789ab", "a" * 26, "arn:k", NOW, "aurora-mysql")
    new = stream_identity.StreamIdentity("exampleclusterid0123456789", "a" * 26, "arn:k", NOW, "aurora-mysql")
    error = stream_identity.mismatch_error(old, new, existing="reporting-db")
    assert error is not None and error.what.startswith("this _dfr_meta belongs to another replication setup")
    assert "another dfr deployment uses reporting-db" in error.what and error.commands == ()
    assert error.action == stream_identity.ONE_PER_DATABASE
    assert stream_identity.mismatch_error(old, new).commands == stream_identity.OTHER_SETUP_COMMANDS


def test_cutover_remedies_by_mode() -> None:
    clone = ReplicatorConfig.model_validate(copy.deepcopy(_MINIMAL))
    assert init_cmd.cutover_remedies(clone) == (init_cmd.CUTOVER_SET, init_cmd.CUTOVER_WRONG, init_cmd.CUTOVER_OLDER)
    declared = init_cmd.cutover_remedies(_config(mode="declared"))
    assert declared[0] == "set the time reporting-db last held what DSQL held, then check again"
    assert declared[1].startswith("if the time is wrong, set the time reporting-db")
    snapshot = init_cmd.cutover_remedies(_config())
    assert snapshot[0].startswith("set a time that is not in the future (now is fine")
    assert not any(CLONE_WORDS.search(text) for text in (*declared, *snapshot))


# --------------------------------------------------------------------------- init: the typed name (NC-35, NC-36)


def test_confirm_target_must_name_the_database_and_only_in_existing_mode() -> None:
    clone = ReplicatorConfig.model_validate(copy.deepcopy(_MINIMAL))
    assert init_cmd.confirm_target_refusal(_config(), None) is None
    assert init_cmd.confirm_target_refusal(_config(), "reporting-db") is None
    wrong = init_cmd.confirm_target_refusal(_config(), "reporting")
    assert wrong is not None and wrong.what == "--confirm-target is reporting, but the target is reporting-db"
    outside = init_cmd.confirm_target_refusal(clone, "app")
    assert outside is not None and outside.what == "--confirm-target is for target.existing"
    assert int(wrong.exit_code) == 2


def _migration(options: init_cmd.InitOptions) -> Any:
    checks = Checklist()
    init_cmd._check_migration(_config(), checks, options)
    (item,) = checks.items
    return item


def test_the_migration_is_confirmed_only_by_name_on_an_existing_database() -> None:
    assert _migration(init_cmd.InitOptions(forward_cdc_stopped=True)).state == "fail"
    item = _migration(init_cmd.InitOptions())
    assert item.code == init_cmd.MIGRATION_NOT_CONFIRMED
    assert [c.text for c in item.commands] == ["dfr init --confirm-migration-complete --confirm-target reporting-db"]
    assert _migration(init_cmd.InitOptions(forward_cdc_stopped=True, confirm_target="reporting-db")).state == "ok"
    assert _migration(init_cmd.InitOptions(migration_at_question=True)).state == "info"
    assert init_cmd.InitOptions(confirm_target="reporting-db", accept_target_rows=True).as_args() == (
        "--accept-target-rows", "--confirm-target", "reporting-db")
    assert init_cmd.InitOptions(accept_target_rows=True).check_options().accept_target_rows


def test_init_preview_asks_for_the_database_by_name() -> None:
    from dsql_fallback_replicator.cli.report import Report

    check = Report(command="init", config="/etc/x/config.yaml", checks=[], verdict="init would pass",
                   data={"migration_needed": True, "would_change": [], "fk_children": []})
    preview, ask = init_cmd.init_preview(_config(), check, init_cmd.InitOptions(), config_label="/etc/x/config.yaml",
                                         state_dir="/nonexistent")
    assert ask.word == "reporting-db"
    assert ask.question == "Type reporting-db to make the changes above, or press Enter to stop"
    assert [c.text for c in ask.with_flag] == [
        "dfr init --confirm-migration-complete --confirm-target reporting-db --yes"]
    assert preview.sections[-1][1][0].startswith("The target is reporting-db")
    from dsql_fallback_replicator.cli import prompt

    out = io.StringIO()
    outcome = prompt.preview_then_ask(preview, ask, yes=False, out=out, stdin=io.StringIO("yes\n"),
                                      interactive=True)
    assert outcome == "declined" and 'cancelled: nothing changed (got "yes", not reporting-db)' in out.getvalue()
    assert prompt.preview_then_ask(preview, ask, yes=False, out=io.StringIO(), stdin=io.StringIO("reporting-db\n"),
                                   interactive=True) == "go"


def test_the_migration_question_names_the_database() -> None:
    out = io.StringIO()
    assert commands.ask_migration_complete(CLUSTER, stdin=io.StringIO("reporting-db\n"), out=out,
                                           existing="reporting-db")
    assert "the target is reporting-db, a database that exists now" in " ".join(out.getvalue().split())
    assert not commands.ask_migration_complete(CLUSTER, stdin=io.StringIO("yes\n"), out=io.StringIO(),
                                               existing="reporting-db")


def test_start_passes_the_new_flags_to_its_children() -> None:
    options = StartOptions(accept_target_rows=True, confirm_migration=True, confirm_target="reporting-db")
    assert options.accept_flags() == ("--accept-target-rows",)
    assert options.start_words() == ["start", "--confirm-migration-complete", "--confirm-target", "reporting-db",
                                     "--accept-target-rows"]
    assert StartOptions().start_words(confirm=True, target="reporting-db") == [
        "start", "--confirm-migration-complete", "--confirm-target", "reporting-db"]


# --------------------------------------------------------------------------- the trigger drop (NC-39, NC-45)


class _LockDb:
    """MySQL as save_and_drop sees it: the drop of ``waits`` times out (1205)."""

    def __init__(self, waits: Optional[str] = None) -> None:
        self.sql: list[str] = []
        self.waits = waits
        self.dialect = SimpleNamespace(is_mysql=True, now="UTC_TIMESTAMP(6)", meta=lambda n: f"`_dfr_meta`.`{n}`")

    def fetchone(self, sql: str, params: Any = None) -> Any:
        self.sql.append(sql)
        if sql.startswith("SHOW CREATE TRIGGER"):
            return ("t", "STRICT_TRANS_TABLES", "CREATE DEFINER=`app`@`%` TRIGGER t AFTER UPDATE ON x FOR EACH ROW SET @a=1")
        if "lock_wait_timeout" in sql:
            return (31536000,)
        if "information_schema.triggers" in sql:
            return (2, "AFTER", "UPDATE")
        return None

    def execute(self, sql: str, params: Any = None) -> int:
        self.sql.append(sql if params is None else f"{sql} {params}")
        if sql.startswith("DROP TRIGGER") and self.waits and self.waits in sql:
            error = Exception("Lock wait timeout exceeded")
            error.errno = 1205  # type: ignore[attr-defined]
            raise error
        return 1

    def commit(self) -> None:
        pass

    def rollback(self) -> None:
        pass


def _mapped(name: str) -> triggers.MappedTrigger:
    return triggers.MappedTrigger("app.orders", TriggerInfo(name, "AFTER", ("UPDATE",), definer="`app`@`%`"))


def test_a_lock_wait_stops_the_drop_and_deletes_only_that_saved_row() -> None:
    db = _LockDb(waits="`t2`")
    with pytest.raises(triggers.TriggerLockWait) as caught:
        triggers.save_and_drop(db, [_mapped("t1"), _mapped("t2"), _mapped("t3")], lock_wait=10)  # type: ignore[arg-type]
    assert (caught.value.name, caught.value.kept, caught.value.seconds) == ("app.t2", 1, 10)
    assert [s for s in db.sql if s.startswith("DELETE")] == [
        "DELETE FROM `_dfr_meta`.`saved_objects` WHERE object_type = %s AND object_name = %s ('trigger', 'app.t2')"]
    sets = [s for s in db.sql if s.startswith("SET SESSION")]
    assert sets == ["SET SESSION lock_wait_timeout = 10", "SET SESSION lock_wait_timeout = 31536000"] * 2
    assert not any("`t3`" in s for s in db.sql)


def test_the_order_fields_are_saved_and_clone_mode_never_sets_the_wait() -> None:
    db = _LockDb()
    assert triggers.save_and_drop(db, [_mapped("t1")]) == ["app.t1"]  # type: ignore[arg-type]
    assert not any("lock_wait_timeout" in s for s in db.sql)
    saved = next(s for s in db.sql if s.startswith("INSERT INTO `_dfr_meta`.`saved_objects`"))
    definition = json.loads(re.search(r"'(\{.*\})'", saved).group(1))  # type: ignore[union-attr]
    assert (definition["action_order"], definition["timing"], definition["event"]) == (2, "AFTER", "UPDATE")


# --------------------------------------------------------------------------- the guidance (NC-33, NC-34)


def test_the_guidance_names_the_database_and_no_clone() -> None:
    cfg = _config("aurora-postgresql")
    texts = [
        startup_report.reach_note(cfg=cfg),
        runnable.after_config_change(init_section=True, phase="never", started=False, existing="reporting-db")[0],
        password_cmd.next_step("never", existing="reporting-db")[0],
        init_checks.iam_auth_hint("aurora-postgresql", SimpleNamespace(iam_auth=True, username="dfr_run"),
                                  "reporting-db"),
        health.action_for("inactive_slots", {"aurora": {"inactive_slots": ["a", "b"]}}, existing="reporting-db") or "",
    ]
    assert "the access script checks this" in texts[0]
    assert texts[1] == "replication uses it when it starts; to see what the checks say now"
    assert "enabled on reporting-db by its owner" in texts[3]
    assert texts[4] == "they keep WAL on reporting-db: ask its owner whether each is still used"
    assert health.commands_for("inactive_slots", {"aurora": {"inactive_slots": ["a"]}}, existing="reporting-db") == ()
    sql = setup_cmd.render_sql(cfg, "/etc/dsql-fallback-replicator/config.yaml")
    flat_sql = " ".join(line.removeprefix("--").strip() for line in sql.splitlines())
    assert "On reporting-db, a database others use, reporting-db's owner runs these" in flat_sql
    assert not any(CLONE_WORDS.search(text) for text in texts)
    # On MySQL the rollback creates the triggers again as their definers, not as the account
    # (F-UX-11), with one account or two. PostgreSQL's triggers have no definer: no note there.
    admin = "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:dfr-admin-QwE456"
    assert "the dropped triggers" not in flat_sql
    for accounts in (_config(), _config(admin_credentials={"secret_arn": admin})):
        said = " ".join(line.removeprefix("--").strip()
                        for line in setup_cmd.render_sql(accounts, "/etc/dsql-fallback-replicator/config.yaml")
                        .splitlines())
        assert "rollback --apply creates the dropped triggers again only as their definers, never as" in said
        assert "its statement is printed for reporting-db's owner, who creates it as that definer" in said
        assert "re-creates the dropped triggers as" not in said and "what the trigger bodies read" not in said


def test_dfr_alone_before_the_first_start_checks_first_then_starts() -> None:
    cfg = _config()
    ctx = next_cmd._Context(config_path=runnable.HOST_CONFIG, service=True, now=NOW, probes=None,  # type: ignore[arg-type]
                            cfg=cfg)
    found = next_cmd._after_target(ctx, cfg, next_cmd.TargetFacts(schema_version=0, latest_version=1, started=False),
                                   None, None, None)
    assert found.state == "not_prepared"
    # One next: (no then:, the 2026-12-18 redesign): the check first; once it passes, dfr gives the start.
    assert found.headline == host_state.NOT_STARTED
    assert found.note == "see what reporting-db's owner must change first"
    assert [c.text for c in found.commands] == ["dfr check"] and found.then == () and found.then_note is None
    assert not CLONE_WORDS.search(found.note)


# --------------------------------------------------------------------------- init end to end (test_init_frozen's harness)


@pytest.fixture
def existing_init(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Any:
    """init on a database that exists now (``db``, the harness's host), its state directory a
    temporary one; ``rows`` and ``children`` are what the target holds from outside."""
    from .test_init_frozen import NOW as HARNESS_NOW
    from .test_init_frozen import harness
    from .test_init_report import clean

    monkeypatch.setenv("DFR_STATE_DIR", str(tmp_path / "state"))
    (tmp_path / "state").mkdir()
    run = harness(monkeypatch)
    found: dict[str, Any] = {"modes": [], "rows_read": 0}

    def init(target: Any, *, mode: str = "snapshot", rows: tuple[tuple[str, str], ...] = (),
             children: tuple[ForeignKeyChild, ...] = (), mismatch: Any = None, **kwargs: Any) -> tuple[int, str]:
        base = clean()
        cfg = base.model_copy(update={
            "target": base.target.model_copy(update={"existing": base.target.host_label}),
            "baseline": base.baseline.model_copy(update={"mode": mode, "start": "at-timestamp",
                                                         "cutover_at": HARNESS_NOW - timedelta(hours=1)})})

        def read_rows(db: Any, tables: Any) -> list[tuple[str, str]]:
            found["rows_read"] += 1
            return list(rows)

        # ``mismatch``: the comparison with the identity another setup recorded, given what init
        # passes it (existing= on target.existing, NC-61).
        patches = ((init_cmd.stream_identity, "mismatch_error",
                    lambda a, b, existing=None: mismatch(existing) if mismatch else None),
                   (init_cmd, "tables_with_rows", read_rows),
                   (init_cmd, "foreign_key_children", lambda db, tables: list(children)),
                   (init_cmd.init_record, "record_target_mode",
                    lambda db, **kw: found["modes"].append(kw)))
        return run(target, cfg, patches=patches, **kwargs)

    init.found = found  # type: ignore[attr-defined]
    init.state = tmp_path / "state"  # type: ignore[attr-defined]
    return init


def test_the_first_init_records_the_mode_and_the_lock_and_a_later_one_only_the_mode(existing_init: Any) -> None:
    from .test_init_frozen import PASSED, Target

    code, text = existing_init(Target(consumed=False), forward_cdc_stopped=True, confirm_target="db")
    assert code == 0, text
    assert host_state.read_existing_init(existing_init.state)["database"] == "db"
    assert existing_init.found["modes"] and existing_init.found["modes"][0]["existing"] == "db"
    assert "writer" not in text or "made by dfr setup clone" not in text
    assert not CLONE_WORDS.search(text)
    host_state.remove_existing_init(existing_init.state)
    code, text = existing_init(Target(consumed=False, record=PASSED), forward_cdc_stopped=True, confirm_target="db")
    assert code == 0, text
    assert host_state.read_existing_init(existing_init.state) is None
    assert len(existing_init.found["modes"]) == 2


def test_another_deployment_s_meta_fails_init_without_the_reset(existing_init: Any) -> None:
    """F-13 (batch F's review), NC-61 through a whole init: _dfr_meta on the database another
    setup recorded (another DSQL cluster) fails init as other_setup_existing, one deployment per
    database, and never offers admin state reset (which empties that setup's state) or a write."""
    from dsql_fallback_replicator.meta.stream_identity import StreamIdentity

    from .test_init_frozen import PASSED, Target

    made = datetime(2026, 11, 1, tzinfo=timezone.utc)
    arn = "arn:aws:kinesis:ap-northeast-2:111122223333:stream/x"
    theirs = StreamIdentity("another-dsql-cluster", "x", arn, made, "aurora-mysql")
    ours = StreamIdentity("this-dsql-cluster", "x", arn, made, "aurora-mysql")
    compare = stream_identity.mismatch_error          # the real one: the harness patches it
    code, text = existing_init(Target(consumed=False, record=PASSED), forward_cdc_stopped=True, confirm_target="db",
                               mismatch=lambda existing: compare(theirs, ours, existing=existing), as_json=True)
    document = json.loads(text)
    [item] = [i for i in document["items"] if i.get("code") == init_cmd.OTHER_SETUP_EXISTING]
    assert code == 1, text                               # init failed: an item blocks it
    assert item["mark"] == "fail" and "another dfr deployment uses db" in item["text"], item
    assert "one dfr deployment per database" in (item.get("note") or ""), item
    commands = [c["text"] for c in item.get("commands") or ()]
    assert not any("reset" in c or "--write" in c for c in commands), commands


def test_rows_on_the_database_fail_the_first_init_until_accepted(existing_init: Any) -> None:
    from .test_init_frozen import Target

    held = (("app", "orders"),)
    code, text = existing_init(Target(consumed=False), rows=held, forward_cdc_stopped=True, confirm_target="db")
    assert code == 1 and "1 of 1 replicated table on db holds rows (app.orders)" in " ".join(text.split())
    code, text = existing_init(Target(consumed=False), rows=held, forward_cdc_stopped=True, confirm_target="db",
                               accept_target_rows=True)
    assert code == 0, text
    before = existing_init.found["rows_read"]
    existing_init(Target(consumed=False), mode="declared", rows=held, forward_cdc_stopped=True, confirm_target="db")
    assert existing_init.found["rows_read"] == before                    # declared mode never reads them


def test_the_typed_name_applies_and_another_word_changes_nothing(existing_init: Any) -> None:
    from .test_init_frozen import Target
    from .test_init_phases import ask

    gate, screen = ask("yes")
    target = Target(consumed=False)
    code, text = existing_init(target, gate=gate)
    shown = " ".join(screen.getvalue().split())
    assert code == 0 and target.dropped == [] and existing_init.found["modes"] == []
    assert "The target is db, a database that exists now (target.existing)." in shown
    # The database by name (re-test P-6), the trigger change without "of replicated tables".
    assert ("init would change: on the database db save and drop 1 MySQL trigger (teardown or a rollback creates "
            "it again as its definer)") in shown
    assert "Type db to make the changes above, or press Enter to stop" in shown
    assert screen.getvalue().endswith('cancelled: nothing changed (got "yes", not db)\n')
    gate, screen = ask("db")
    target = Target(consumed=False)
    code, text = existing_init(target, gate=gate)
    assert code == 0, text
    assert target.dropped and existing_init.found["modes"]


def test_without_a_terminal_both_flags_are_needed(existing_init: Any) -> None:
    from .test_init_frozen import Target

    code, text = existing_init(Target(consumed=False), forward_cdc_stopped=True)
    assert code == 1
    assert "dfr init --confirm-migration-complete --confirm-target db" in text


def _prompts(engine: str, answers: Optional[dict[str, str]] = None) -> tuple[list[tuple[str, Optional[str]]],
                                                                           dict[str, Any]]:
    seen: list[tuple[str, Optional[str]]] = []
    script = {**EXISTING_ANSWERS, "Target engine": engine, "Writer endpoint of that database": CLUSTER,
              **(answers or {})}

    def ask(prompt: str, default: Optional[str], check: Callable[[str], Optional[str]]) -> str:
        seen.append((prompt, default))
        return _ask(script, [])(prompt, default, check)

    return seen, configure_cmd.interview(ask, ("ap-northeast-2", "111122223333"), now=NOW)


def test_the_choice_defaults_to_the_clone_and_iam_is_offered_on_postgresql_only() -> None:
    seen, data = _prompts("aurora-mysql")
    choice = next(default for prompt, default in seen if prompt.startswith("Where does the replicator write"))
    assert choice == "1"
    source = next(prompt for prompt, _ in seen if prompt.startswith("Where should the replicator read the target's"))
    assert source.endswith("Type 1 or 2") and data["target"].get("platform", "aurora") == "aurora"
    seen, data = _prompts("aurora-postgresql", {"PostgreSQL database": "reporting"})
    source = next(prompt for prompt, _ in seen if prompt.startswith("Where should the replicator read the target's"))
    assert source.endswith("Type 1, 2 or 3")


def test_an_endpoint_in_another_region_is_refused() -> None:
    other = "reporting-db.cluster-c1a2b3c4d5e6.us-east-1.rds.amazonaws.com"
    said: list[Optional[str]] = []

    def ask(prompt: str, default: Optional[str], check: Callable[[str], Optional[str]]) -> str:
        if prompt.startswith("AWS Region"):
            said.append(default)
            said.append(check("ap-northeast-2"))
        return _ask({k: v for k, v in EXISTING_ANSWERS.items() if not k.startswith("Where does")}, [])(
            prompt, default, check)

    configure_cmd.interview(ask, ("ap-northeast-2", "111122223333"), target_host=other, now=NOW)
    assert said[0] == "us-east-1"
    assert said[1] is not None and "us-east-1" in said[1]


def test_the_mode_record_counts_on_its_host_when_the_configuration_says_clone(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """F-09 (batch F's review, NC-63): config.yaml edited by hand to target.clone_of after an init in
    existing mode, the target lock cannot see; the mode record init wrote on that host still makes
    teardown, admin state drop and rollback act as on a database dfr did not make. A record of
    another host (the database a clone was made from) leaves clone mode as it was; without
    clone_of the record counts wherever it was written."""
    from dsql_fallback_replicator.meta import init_record

    record = {"existing": "reporting-db", "host": CLUSTER.upper(), "at": "2026-12-01T05:00:00+00:00"}
    monkeypatch.setattr(init_record, "get_status", lambda db, key: record if key == init_record.TARGET_MODE_KEY
                        else None)
    db = SimpleNamespace(rollback=lambda: None)
    data = copy.deepcopy(_MINIMAL)
    data["target"].update(host=CLUSTER, clone_of="app")
    edited = ReplicatorConfig.model_validate(data)
    assert init_record.effective_existing(edited, db) == "reporting-db"           # its host, case aside
    data["target"]["host"] = "dfr-clone-1.cluster-c1a2b3c4d5e6.ap-northeast-2.rds.amazonaws.com"
    clone = ReplicatorConfig.model_validate(data)
    assert init_record.effective_existing(clone, db) is None                       # a clone of it: clone mode
    del data["target"]["clone_of"]
    assert init_record.effective_existing(ReplicatorConfig.model_validate(data), db) == "reporting-db"
    assert init_record.effective_existing(_config(), db) == "reporting-db"           # target.existing, no read
    record.clear()
    assert init_record.effective_existing(edited, db) is None

