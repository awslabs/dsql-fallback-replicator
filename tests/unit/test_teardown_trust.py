# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""What the AWS part of the teardown trusts, the second security review (F5, F2, F1):

- the record and the kept facts are read only when they are root's own on the host: the state
  directory is the service user's, who can put another file, a symlink or a FIFO in their place
  but cannot make one root owns (F5, with fakes for the ids, fchown and fstat as
  ``test_host_files`` has them);
- a record the host part never writes (a clone to delete after a rollback, or without a clone,
  a Region that is not its Kinesis stream's) is not one this version wrote, and a record of
  another configuration (its Region, clone or original) is refused; the host part's own record
  passes for every configuration it takes down;
- the CDC stream recorded by id goes only when DSQL names no Kinesis stream for it;
- the host part and the AWS part agree about the clone: without ``target.clone_of`` there is
  no question and ``--delete-clone`` is refused, and a clone without the original's tag stays in
  the plan, with the reason;
- the record's Region is any the configuration takes (eusc-de-east-1, us-isob-east-1), and a
  configuration whose record could not be read back is refused before the first change."""

from __future__ import annotations

import io
import json
import os
import re
import stat
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Optional

import pytest

from dsql_fallback_replicator import activity, host_state
from dsql_fallback_replicator.cli import setup_forms, teardown_cmd
from dsql_fallback_replicator.cli.main import main
from dsql_fallback_replicator.cli.teardown_cmd import TEARDOWN_FACTS, TEARDOWN_RECORD, HostFacts, TeardownRecord
from dsql_fallback_replicator.config.model import ReplicatorConfig
from dsql_fallback_replicator.errors import ReplicatorError
from dsql_fallback_replicator.runnable import SCRIPT_END

from .runnable_checks import printed_problems, rendered_problems
from .setup_harness import CLUSTER, HOST, INSTANCE, KINESIS, ORIGINAL_SECRET, SERVICE_CONFIG, clone_config
from .test_host_files import DFR_GID, DFR_UID, _Ids
from .test_setup_forms import ACCOUNT, RDS_HOST, STREAM, flat, record, streams_listed, tag_and_time
from .test_setup_forms import run as run_script
from .test_teardown import FROZEN, NOW, Host, _a_fresh_record, kept, no_rollback, teardown  # noqa: F401

REHEARSAL = "/etc/dsql-fallback-replicator/rehearsal.yaml"
NOT_WRITTEN = "is not one this version wrote"
# What stays names the DSQL cluster too (re-test Q-02).
DSQL = "the DSQL cluster, "


def clone_calls(calls: list[str]) -> list[str]:
    """The calls that change the clone or its instances."""
    return [c for c in calls if re.match(r"rds (modify|delete)-db-(cluster|instance) ", c)]


def config(kinesis: str = KINESIS, **target: Any) -> ReplicatorConfig:
    """``clone_config`` with another Kinesis stream (another deployment, another Region)."""
    data: dict[str, Any] = {"engine": "aurora-mysql", "host": HOST, "clone_of": "app",
                            "credentials": {"secret_arn": ORIGINAL_SECRET}}
    data.update(target)
    return ReplicatorConfig.model_validate({
        "source": {"cluster_id": CLUSTER, "kinesis_stream_arn": kinesis, "database_role": "admin"},
        "target": data})


def written(state: Path, document: Optional[dict[str, Any]] = None, *, mode: int = 0o640) -> Path:
    """A record in ``state``, as a file this process owns."""
    state.mkdir(parents=True, exist_ok=True)
    path = state / TEARDOWN_RECORD
    path.write_text(json.dumps(document or teardown_cmd.record_json(record())))
    path.chmod(mode)
    return path


# --------------------------------------------------------------------------- F5: root's own only


def test_on_the_host_a_record_root_owns_and_only_root_writes_is_read(tmp_path: Path,
                                                                     monkeypatch: pytest.MonkeyPatch) -> None:
    """dfr setup teardown runs as dfr: the group's read of root:dfr 0640 is all it needs. 0600
    and 0440 are root's own too."""
    ids = _Ids(monkeypatch, euid=DFR_UID)
    for mode in (0o640, 0o600, 0o440):
        path = written(tmp_path / f"{mode:o}", mode=mode)
        ids.owners[path.stat().st_ino] = (0, DFR_GID)
        assert teardown_cmd.read_record(path.parent) == record()
    assert teardown_cmd.read_record(tmp_path / "none") is None


@pytest.mark.parametrize(("owner", "mode", "why"), [
    ((DFR_UID, DFR_GID), 0o640, f"it is owned by uid {DFR_UID}, not root, who writes it"),
    ((DFR_UID, 0), 0o440, f"it is owned by uid {DFR_UID}, not root, who writes it"),
    ((0, DFR_GID), 0o660, "its group or others can write it (mode 0660)"),
    ((0, DFR_GID), 0o642, "its group or others can write it (mode 0642)"),
], ids=["dfr's", "dfr's-read-only", "group-writable", "other-writable"])
def test_on_the_host_a_record_the_service_user_could_have_put_there_is_refused(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch, owner: tuple[int, int], mode: int, why: str) -> None:
    ids = _Ids(monkeypatch, euid=0)
    path = written(tmp_path, mode=mode)
    ids.owners[path.stat().st_ino] = owner
    with pytest.raises(ReplicatorError) as caught:
        teardown_cmd.read_record(tmp_path)
    assert caught.value.what == f"the teardown record {path} {NOT_WRITTEN}" and caught.value.why == why


def test_a_record_dfr_renamed_and_replaced_is_refused_and_one_renamed_away_is_none(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The review's case: root's record (after a rollback) renamed away by the directory's owner,
    who writes one that names production's tagged clone, to delete. dfr cannot make it root's."""
    ids = _Ids(monkeypatch, euid=DFR_UID)
    path = written(tmp_path, teardown_cmd.record_json(record(rolled_back=True)))
    ids.owners[path.stat().st_ino] = (0, DFR_GID)
    assert teardown_cmd.read_record(tmp_path) == record(rolled_back=True)
    path.rename(tmp_path / "old.json")
    assert teardown_cmd.read_record(tmp_path) is None
    hostile = {**teardown_cmd.record_json(record()), "delete_clone": True, "clone": "prod-fallback", "original": "prod"}
    path = written(tmp_path, hostile, mode=0o644)
    ids.owners[path.stat().st_ino] = (DFR_UID, DFR_GID)
    with pytest.raises(ReplicatorError, match=NOT_WRITTEN):
        teardown_cmd.read_record(tmp_path)


@pytest.mark.parametrize("dfr", [True, False], ids=["host", "workstation"])
def test_a_symlink_in_the_record_s_place_is_refused(tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
                                                     dfr: bool) -> None:
    """To root's own record elsewhere, or to nothing: never followed, on the host or not."""
    ids = _Ids(monkeypatch, euid=0, dfr=dfr)
    elsewhere = written(tmp_path / "elsewhere")
    ids.owners[elsewhere.stat().st_ino] = (0, DFR_GID)
    state = tmp_path / "state"
    state.mkdir()
    for target in (elsewhere, tmp_path / "nowhere"):
        (state / TEARDOWN_RECORD).unlink(missing_ok=True)
        (state / TEARDOWN_RECORD).symlink_to(target)
        with pytest.raises(ReplicatorError, match=NOT_WRITTEN) as caught:
            teardown_cmd.read_record(state)
        assert caught.value.why == "it is a symlink, which the host part never writes"


def test_a_fifo_or_a_directory_in_the_record_s_place_is_refused_without_waiting(tmp_path: Path) -> None:
    """A FIFO would hold dfr start (root) at the open: it is opened without waiting."""
    os.mkfifo(tmp_path / TEARDOWN_RECORD)
    with pytest.raises(ReplicatorError, match=NOT_WRITTEN) as caught:
        teardown_cmd.read_record(tmp_path)
    assert caught.value.why == "it is not a regular file"
    (tmp_path / TEARDOWN_RECORD).unlink()
    (tmp_path / TEARDOWN_RECORD).mkdir()
    with pytest.raises(ReplicatorError, match=NOT_WRITTEN):
        teardown_cmd.read_record(tmp_path)


def test_without_a_group_dfr_a_record_reads_as_before(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A workstation, the tests: the caller's own file, whatever its mode."""
    _Ids(monkeypatch, euid=os.geteuid(), dfr=False)
    written(tmp_path, mode=0o666)
    assert teardown_cmd.read_record(tmp_path) == record()


def test_every_reader_of_the_record_reads_root_s_own_and_refuses_dfr_s(tmp_path: Path,
                                                                        monkeypatch: pytest.MonkeyPatch,
                                                                        capsys: pytest.CaptureFixture[str]) -> None:
    """dfr setup teardown (as dfr), and dfr start and dfr next through current_teardown (as root
    or dfr)."""
    from dsql_fallback_replicator.cli import commands

    ids = _Ids(monkeypatch, euid=DFR_UID)
    monkeypatch.setattr(commands, "load_config_from_args", lambda args: clone_config())
    monkeypatch.setenv("DFR_STATE_DIR", str(tmp_path))
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")
    log = activity.Settings(path=str(tmp_path / "activity.log"))
    path = written(tmp_path)
    ids.owners[path.stat().st_ino] = (0, DFR_GID)
    assert host_state.current_teardown(tmp_path, config_path=tmp_path / "config.yaml", settings=log) == record()
    assert main([SERVICE_CONFIG, "setup", "teardown"]) == 0
    assert capsys.readouterr().out.endswith(SCRIPT_END + "\n")
    ids.owners[path.stat().st_ino] = (DFR_UID, DFR_GID)
    with pytest.raises(ReplicatorError, match=NOT_WRITTEN):
        host_state.current_teardown(tmp_path, config_path=tmp_path / "config.yaml", settings=log)
    assert main([SERVICE_CONFIG, "setup", "teardown"]) != 0
    captured = capsys.readouterr()
    assert captured.out == "" and NOT_WRITTEN in captured.err


def test_the_kept_facts_are_root_dfr_0640_and_only_root_s_are_trusted(tmp_path: Path,
                                                                     monkeypatch: pytest.MonkeyPatch) -> None:
    """A refused drop keeps the facts, written by root as the record is. The next dfr teardown
    trusts their rollback fact once _dfr_meta is gone: one the service user put in their place
    (no rollback, so the clone could go) is refused before anything changes."""
    ids = _Ids(monkeypatch, euid=0)
    state = tmp_path / "state"
    code, out, _ = teardown(state, Host(drop_code=1), yes=True, monkeypatch=monkeypatch)
    assert code == 1, out
    facts = state / TEARDOWN_FACTS
    assert ids.of(facts) == (0, DFR_GID) and stat.S_IMODE(facts.stat().st_mode) == 0o640
    kept = teardown_cmd._saved_facts(state, str(tmp_path / "config.yaml"))
    assert kept is not None and kept.frozen_at == FROZEN and kept.cdc_stream_id == STREAM
    facts.rename(state / "old-facts.json")
    facts.write_text(json.dumps(teardown_cmd.facts_json(HostFacts(meta=True))))
    facts.chmod(0o640)
    ids.owners[facts.stat().st_ino] = (DFR_UID, DFR_GID)
    again = Host(facts=HostFacts(meta=False), active=False, ordered=False)
    with pytest.raises(ReplicatorError, match="the facts of an earlier dfr teardown") as caught:
        teardown(state, again, yes=True, monkeypatch=monkeypatch)
    assert caught.value.why == f"it is owned by uid {DFR_UID}, not root, who writes it"
    assert again.calls == [] and not (state / TEARDOWN_RECORD).exists()


# --------------------------------------------------------------------------- F2: records the host part never writes


@pytest.mark.parametrize(("changes", "why"), [
    ({"rolled_back": True, "delete_clone": True}, "delete_clone after a rollback: the clone is the application's "
                                                  "database"),
    ({"clone": None, "delete_clone": True}, "delete_clone without a clone"),
    ({"region": "us-east-1"}, "region us-east-1 is not its Kinesis stream's (ap-northeast-2)"),
], ids=["delete-after-a-rollback", "delete-without-a-clone", "another-region"])
def test_a_record_the_host_part_never_writes_is_not_one_this_version_wrote(tmp_path: Path, changes: dict[str, Any],
                                                                           why: str) -> None:
    document = {**teardown_cmd.record_json(record()), **changes}
    with pytest.raises(ValueError) as caught:
        teardown_cmd.from_json(document)
    assert str(caught.value) == why
    written(tmp_path, document)
    with pytest.raises(ReplicatorError, match=NOT_WRITTEN) as refused:
        teardown_cmd.read_record(tmp_path)
    assert refused.value.why == why


def test_the_record_names_its_dsql_cluster_and_an_earlier_one_need_not() -> None:
    """The review of V1-V7, F2: the host part writes the configuration's DSQL cluster into the
    record, read back as it was; a record of an earlier version (no dsql_cluster) is not compared,
    and one that is no DSQL cluster identifier is refused as any field of another shape."""
    own = record(dsql_cluster=CLUSTER)
    document = teardown_cmd.record_json(own)
    assert document["dsql_cluster"] == CLUSTER and teardown_cmd.from_json(document) == own
    earlier = {key: value for key, value in document.items() if key != "dsql_cluster"}
    assert teardown_cmd.from_json(earlier).dsql_cluster is None
    assert setup_forms.render_teardown(clone_config(), SERVICE_CONFIG, record=teardown_cmd.from_json(earlier))
    with pytest.raises(ValueError, match="dsql_cluster is not a DSQL cluster identifier"):
        teardown_cmd.from_json({**document, "dsql_cluster": "Not A Cluster; rm -rf ~"})


@pytest.mark.parametrize(("cfg", "changes", "why"), [
    (clone_config(), {"clone": "prod-fallback", "original": "prod"},
     "it names the original prod; this configuration the original app"),
    (clone_config(), {"clone": "prod-fallback"}, "it names the clone prod-fallback; this configuration the clone "
                                                 "app-fallback"),
    (clone_config(), {"original": None}, "it names no original; this configuration the original app"),
    (clone_config(), {"clone": None, "delete_clone": False}, "it names no clone; this configuration the clone "
                                                            "app-fallback"),
    (clone_config(), {"region": "us-east-1"}, "it names the Region us-east-1; this configuration the Region "
                                              "ap-northeast-2"),
    (clone_config(clone_of=None), {}, "it names the original app; this configuration no original"),
    (clone_config(host="db.internal.example.com"), {}, "it names the clone app-fallback; this configuration no clone"),
    (config(kinesis=KINESIS + "-rehearsal"), {}, f"it names the Kinesis stream {KINESIS}; this configuration the "
                                                 f"Kinesis stream {KINESIS}-rehearsal"),
    # A configuration of another DSQL cluster, installed again before the AWS part (the review of
    # V1-V7, F2): its CDC stream would be looked for there, the earlier cluster's left.
    (clone_config(), {"dsql_cluster": "earlierclusterid0123456789"},
     "it names the DSQL cluster earlierclusterid0123456789; this configuration the DSQL cluster "
     "exampleclusterid0123456789"),
], ids=["another-deployment-s-clone", "another-clone", "no-original", "no-clone", "another-region",
        "config-without-original", "config-without-clone", "another-kinesis-stream", "another-dsql-cluster"])
def test_a_record_of_another_configuration_is_refused(cfg: ReplicatorConfig, changes: dict[str, Any],
                                                      why: str) -> None:
    """The record names the clone and its original: a record that names another deployment's
    tagged clone with that clone's original would pass the tag check (review 2 of F2)."""
    with pytest.raises(ReplicatorError) as caught:
        setup_forms.render_teardown(cfg, SERVICE_CONFIG, record=record(**{"delete_clone": True, **changes}))
    err = caught.value
    if "Kinesis stream" in why:
        assert err.what == "the teardown record is of another configuration" and err.why == why
        # Changed since the host part: set back; dfr teardown refuses it the same way (no loop, F2).
        assert err.action.startswith("if you changed the configuration since the host part, set it back as it was")
    else:
        # The same deployment's stream: changed since the host part, or not this deployment's record.
        assert err.what == "the teardown record does not match the configuration"
        assert err.why == why.replace("it names", "the record names").replace("; this configuration",
                                                                             "; the configuration now")
        assert "set it back as it was" in err.action and "config set" not in err.action
    assert err.exit_code == 2 and [c.text for c in err.commands] == ["dfr teardown"]


def test_a_record_after_a_rollback_never_deletes_the_clone(tmp_path: Path) -> None:
    """Made without from_json, delete_clone and a rollback: the clone is the application's
    database, kept with nothing changed on it. The plan reads it once, whether it is there and
    when it was made (the benchmark review of 2026-12-09, rank 1 B), its state for the end's row
    with it, and nothing reads it again."""
    script = setup_forms.render_teardown(clone_config(), SERVICE_CONFIG,
                                         record=record(rolled_back=True, delete_clone=True))
    assert "\nDELETE_CLONE=no\n" in script
    ran = run_script(script, tmp_path, ACCOUNT, env={"TEARDOWN": "yes"})
    assert ran.code == 0, ran.out + ran.err
    assert clone_calls(ran.calls) == []
    assert [c.split("--query ")[1] for c in ran.calls if "TagList" in c] == [
        "DBClusters[0].[ClusterCreateTime,Status,DeletionProtection,TagList[?Key=='dfr:fallback-of'].Value | [0]] "
        "--output text"]
    # Nothing about its protection either, nor the command that turns it off (the review of K5):
    # left to you as it is, running (G11-09).
    assert f"  stays            the clone app-fallback\n  stays            the original app, {DSQL[:-2]}\n" in ran.out
    assert ran.out.endswith("done: the fallback is taken down (7 deleted)\n  left  the clone app-fallback (running)\n")
    assert "deletion protection" not in ran.out + ran.err
    assert "deletion protection" not in ran.out


def _run_host_part(state: Path, host: Host, cfg: ReplicatorConfig, label: str, *, delete_clone: bool,
                   monkeypatch: pytest.MonkeyPatch) -> tuple[int, str]:
    monkeypatch.setattr(teardown_cmd, "_load", lambda path, environ: cfg)
    state.mkdir(parents=True)
    out = io.StringIO()
    code = teardown_cmd.run_teardown(config_path=label, yes=True, delete_clone=delete_clone, out=out,
                                     err=io.StringIO(), stdin=io.StringIO(), runner=host, read_unit=host.unit,
                                     euid=lambda: 0, environ={"DFR_STATE_DIR": str(state), "SUDO_USER": "ssm-user"},
                                     clock=lambda: NOW, instance_id=lambda: INSTANCE, role=lambda: "dfr-host",
                                     interactive=False)
    return code, out.getvalue()


EUSC = "arn:aws-eusc:kinesis:eusc-de-east-1:111122223333:stream/dfr-cdc"
ISOB = "arn:aws-iso-b:kinesis:us-isob-east-1:111122223333:stream/dfr-cdc"
OWN_RECORDS = [
    pytest.param(clone_config(), SERVICE_CONFIG, id="aurora-mysql"),
    pytest.param(clone_config(clone_of=None), SERVICE_CONFIG, id="aurora-without-clone-of"),
    pytest.param(clone_config("aurora-postgresql"), SERVICE_CONFIG, id="aurora-postgresql"),
    pytest.param(clone_config(platform="rds", host=RDS_HOST), SERVICE_CONFIG, id="rds-instance"),
    pytest.param(clone_config(platform="rds", host=RDS_HOST, clone_of=None), SERVICE_CONFIG,
                 id="rds-without-clone-of"),
    pytest.param(clone_config(platform="rds", host=HOST), SERVICE_CONFIG, id="rds-multi-az-cluster"),
    pytest.param(clone_config(host="db.internal.example.com"), SERVICE_CONFIG, id="no-clone"),
    pytest.param(config(kinesis=KINESIS + "-rehearsal", host=HOST.replace("app-fallback", "app-rehearsal")),
                 REHEARSAL, id="rehearsal"),
    pytest.param(config(kinesis=EUSC, host=HOST.replace("ap-northeast-2", "eusc-de-east-1")), SERVICE_CONFIG,
                 id="eusc-de-east-1"),
    pytest.param(config(kinesis=ISOB, host=HOST.replace("ap-northeast-2", "us-isob-east-1")), SERVICE_CONFIG,
                 id="us-isob-east-1"),
]


@pytest.mark.parametrize("rolled_back", [False, True], ids=["no-rollback", "rolled-back"])
@pytest.mark.parametrize(("cfg", "label"), OWN_RECORDS)
def test_the_host_part_s_own_record_reads_back_and_renders(tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
                                                           cfg: ReplicatorConfig, label: str,
                                                           rolled_back: bool) -> None:
    """With and without target.clone_of, Aurora and RDS, a rehearsal, the other partitions: the
    record the host part writes (the clone to delete whenever it may) is one the AWS part reads
    and renders, of this configuration."""
    host = Host() if rolled_back else no_rollback()
    rehearsal = label == REHEARSAL
    if rehearsal:
        # The service runs on, on its own stream: a rehearsal's host part never stops it (S32).
        host.ordered = False
        monkeypatch.setattr(teardown_cmd, "_service_stream", lambda path, environ: KINESIS)
    clone = teardown_cmd._clone_name(cfg)
    may = clone is not None and cfg.target.clone_of is not None and not rolled_back
    code, out = _run_host_part(tmp_path / "state", host, cfg, label, delete_clone=may, monkeypatch=monkeypatch)
    assert code == 0, out
    got = teardown_cmd.read_record(tmp_path / "state")
    assert got is not None and got.delete_clone is may and got.rolled_back is rolled_back
    assert got.config == (REHEARSAL if rehearsal else None) and got.kept_shared is False
    assert not rehearsal or not [c for c in host.calls if "systemctl" in c]
    assert got.region == cfg.source.effective_region and got.clone == clone and got.original == cfg.target.clone_of
    script = setup_forms.render_teardown(cfg, label, record=got)
    assert f"\nDELETE_CLONE={'yes' if may else 'no'}\n" in script
    assert f"\nCLONE={clone or chr(39) * 2}\n" in script
    assert f'REGION="${{REGION:-{cfg.source.effective_region}}}"' in script


# --------------------------------------------------------------------------- the CDC stream recorded by its id

PROD_STREAM = "prodstream0000000000000000"
PROD_KINESIS = "arn:aws:kinesis:ap-northeast-2:111122223333:stream/prod-cdc"
UNTARGETED = "nokinesis00000000000000000"


def removed_streams(calls: list[str]) -> list[str]:
    return [c.split("--stream-identifier ")[1].split()[0] for c in calls if c.startswith("dsql delete-stream")]


def test_the_recorded_stream_into_another_kinesis_stream_is_kept(tmp_path: Path) -> None:
    """A rehearsal and production on the same DSQL cluster: a record naming production's stream
    does not have the rehearsal's teardown delete it."""
    script = setup_forms.render_teardown(clone_config(), SERVICE_CONFIG, record=record(cdc_stream_id=PROD_STREAM))
    cases = [streams_listed((STREAM, "ACTIVE"), (PROD_STREAM, "ACTIVE")),
             f"*\"dsql get-stream\"*\"--stream-identifier {PROD_STREAM} \"*) echo {PROD_KINESIS};;", *ACCOUNT]
    plan = run_script(script, tmp_path / "plan", cases)
    assert plan.code == 2, plan.err
    assert f"  DSQL CDC stream  {STREAM}\n" in plan.out
    assert f"kept: CDC stream {PROD_STREAM} (another Kinesis stream's)" in flat(plan.out)
    ran = run_script(script, tmp_path / "run", cases, env={"TEARDOWN": "yes"})
    assert ran.code == 0, ran.out + ran.err
    assert removed_streams(ran.calls) == [STREAM]
    assert printed_problems(ran.out + ran.err) == []


def test_the_recorded_stream_without_a_kinesis_target_goes_and_another_one_stays(tmp_path: Path) -> None:
    """DSQL names no Kinesis stream for the recorded one (a target gone, an older stream): it is
    this deployment's by its id. Another one without a target is nobody's to delete."""
    script = setup_forms.render_teardown(clone_config(), SERVICE_CONFIG, record=record(cdc_stream_id=UNTARGETED))
    cases = [streams_listed((STREAM, "ACTIVE"), (UNTARGETED, "ACTIVE"), ("other", "ACTIVE")),
             f"*\"dsql get-stream\"*\"--stream-identifier {UNTARGETED} \"*) echo None;;",
             "*\"dsql get-stream\"*\"--stream-identifier other \"*) echo None;;", *ACCOUNT]
    ran = run_script(script, tmp_path, cases, env={"TEARDOWN": "yes"})
    assert ran.code == 0, ran.out + ran.err
    assert removed_streams(ran.calls) == [STREAM, UNTARGETED]
    assert "kept: CDC stream" not in flat(ran.out)


# --------------------------------------------------------------------------- the host part and the AWS part agree


NO_ORIGINAL = "target.clone_of is not set, so the AWS part cannot check the clone's dfr:fallback-of tag"


def test_without_clone_of_the_host_part_does_not_ask_and_the_aws_part_keeps_the_clone(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = clone_config(clone_of=None)
    code, out, _ = teardown(tmp_path / "state", no_rollback(), typed="teardown\n", cfg=cfg, monkeypatch=monkeypatch)
    assert code == 0, out
    assert "Type delete" not in out and "goes too" not in out and "delete  " not in out
    # The clone under stays on the screen (G11-02b's rows); why it stays is the record's.
    assert "  stays   the clone app-fallback\n  stays   the DSQL cluster\n" in out, out
    record_text = flat(kept())
    assert f"! clone app-fallback stays: {NO_ORIGINAL}" in record_text
    assert "stays: the clone app-fallback, the DSQL cluster, this host" in record_text
    assert "goes too" not in record_text and "deletes the clone" not in record_text
    got = teardown_cmd.read_record(tmp_path / "state")
    assert got is not None and not got.delete_clone and got.original is None
    script = setup_forms.render_teardown(cfg, SERVICE_CONFIG, record=got)
    ran = run_script(script, tmp_path / "aws", ACCOUNT)
    assert ran.code == 2 and not re.search(r"^  clone ", ran.out, re.M)
    assert f"\n  stays            the clone app-fallback\n  stays            {DSQL[:-2]}\n" in ran.out, ran.out


def test_without_clone_of_delete_clone_is_refused_and_not_offered(tmp_path: Path,
                                                                  monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = clone_config(clone_of=None)
    host = no_rollback()
    with pytest.raises(ReplicatorError) as caught:
        teardown(tmp_path, host, yes=True, delete_clone=True, cfg=cfg, monkeypatch=monkeypatch)
    err = caught.value
    assert err.what == "--delete-clone refused: the clone stays" and err.why == NO_ORIGINAL
    assert err.exit_code == 2 and len(host.calls) == 1
    code, out, _ = teardown(tmp_path, no_rollback(), cfg=cfg, monkeypatch=monkeypatch)    # no terminal: the preview
    assert code == 2 and "--delete-clone" not in out and "  stays   the clone app-fallback\n" in out
    assert f"app-fallback stays: {NO_ORIGINAL}" in flat(kept())
    assert rendered_problems(out, strict_width=True, tolerate=()) == []


def test_the_host_part_says_the_clone_goes_only_if_it_is_tagged(tmp_path: Path,
                                                                monkeypatch: pytest.MonkeyPatch) -> None:
    code, out, _ = teardown(tmp_path, no_rollback(), yes=True, delete_clone=True, monkeypatch=monkeypatch)
    assert code == 0
    # The tag sentence is the record's (G11-03's verbose_text); the AWS part's own preview names
    # the clone where its word is typed (G11-06).
    assert ("host part done: replication is off, _dfr_meta and the DSQL canary are dropped; the final reports are in "
            f"{tmp_path.name}; the AWS part deletes the clone app-fallback too, if it is tagged dfr:fallback-of=app "
            "(a final snapshot is kept)") in flat(kept())
    assert out.startswith("done: the host part is taken down\n") and "fallback-of" not in out
    assert rendered_problems(out, strict_width=True, tolerate=()) == []
    code, out, _ = teardown(tmp_path, Host(active=False), monkeypatch=monkeypatch)        # the second run
    assert code == 0 and ("dropped; the AWS part deletes the clone app-fallback with a final snapshot if it is "
                          "tagged dfr:fallback-of=app") in flat(kept())
    assert out.startswith("nothing to do: the host part is already taken down\n")
    assert rendered_problems(out, strict_width=True, tolerate=()) == []


@pytest.mark.parametrize("tag", ["None", "other"])
def test_the_aws_plan_lists_a_clone_without_the_original_s_tag_under_what_stays(tmp_path: Path, tag: str) -> None:
    """Read only, before the question: the clone is not under would delete, and stays with the
    reason; the run keeps it the same way, without a second look at the tag."""
    script = setup_forms.render_teardown(clone_config(), SERVICE_CONFIG, record=record(delete_clone=True))
    cases = [tag_and_time(tag), *ACCOUNT]
    plan = run_script(script, tmp_path / "plan", cases)
    assert plan.code == 2, plan.err
    would = plan.out.split("dry run: nothing changed (no terminal to ask in)\n")[1].split("  stays ")[0]
    assert not re.search(r"^  clone ", would, re.M) and "final snapshot" not in would
    assert ("  stays            the clone app-fallback (not tagged)\n"
            f"  stays            the original app, {DSQL[:-2]}\n") in plan.out
    assert "  · the clone app-fallback is kept: it is not tagged dfr:fallback-of=app\n" in plan.out
    assert printed_problems(plan.out + plan.err) == []
    ran = run_script(script, tmp_path / "run", cases, env={"TEARDOWN": "yes"})
    assert ran.code == 0, ran.out + ran.err
    assert clone_calls(ran.calls) == [] and len([c for c in ran.calls if "TagList" in c]) == 1
    assert "  · the clone app-fallback is kept: it is not tagged dfr:fallback-of=app\n" in ran.out
    # A clone not tagged as ours gets no command that turns its protection off (the review of K5),
    # and is left to you as it is (G11-09); line 1 says it is left, since the run would have deleted
    # a clone of its own (problem 74), unlike one the record keeps (G11-10).
    assert re.search(r"\nthis run: (\d+) of \1 deleted, 1 kept; never there: ", ran.out), ran.out
    assert ran.out.endswith("\n\ndone: the fallback is taken down, except the clone (7 deleted)\n"
                            "  left  the clone app-fallback (running)\n")
    assert "no-deletion-protection" not in ran.out


def test_a_clone_kept_by_the_plan_with_nothing_else_left_says_why(tmp_path: Path) -> None:
    script = setup_forms.render_teardown(clone_config(), SERVICE_CONFIG, record=record(delete_clone=True))
    empty = ["*\"dsql list-streams\"*) ;;", "*describe-stream-summary*) echo 'An error occurred "
             "(ResourceNotFoundException) when calling the Describe operation: not found' >&2; exit 254;;",
             "*describe-stacks*) echo 'An error occurred (ValidationError) when calling the DescribeStacks "
             "operation: Stack with id x does not exist' >&2; exit 254;;",
             "*\"iam get-role\"*) echo 'An error occurred (NoSuchEntity) when calling the Describe operation: not "
             "found' >&2; exit 254;;", "*group-name,Values*) echo None;;",
             "*parameter-groups*) echo 'An error occurred (DBParameterGroupNotFound) when calling the Describe "
             "operation: not found' >&2; exit 254;;", tag_and_time("None")]
    ran = run_script(script, tmp_path, empty)
    assert ran.code == 0, ran.err
    assert "  · the clone app-fallback is kept: it is not tagged dfr:fallback-of=app\n" in ran.out
    assert clone_calls(ran.calls) == []
    # The kept clone is what is left: line 1 says nothing is left to delete (G11-09).
    assert ran.out.endswith("\n\nnothing to do: nothing of this fallback is left to delete\n"
                            "  left  the clone app-fallback (running)\n")


# --------------------------------------------------------------------------- the record's Region


@pytest.mark.parametrize(("region", "partition"), [
    ("eusc-de-east-1", "aws-eusc"), ("us-isob-east-1", "aws-iso-b"), ("us-iso-east-1", "aws-iso"),
    ("us-gov-west-1", "aws-us-gov"), ("cn-northwest-1", "aws-cn"), ("ap-southeast-5", "aws"),
])
def test_a_record_in_a_region_the_configuration_takes_reads_back(tmp_path: Path, region: str,
                                                                 partition: str) -> None:
    kinesis = f"arn:{partition}:kinesis:{region}:111122223333:stream/dfr-cdc"
    assert config(kinesis=kinesis).source.effective_region == region
    given = record(region=region, kinesis_stream_arn=kinesis)
    assert teardown_cmd.from_json(json.loads(json.dumps(teardown_cmd.record_json(given)))) == given
    written(tmp_path, teardown_cmd.record_json(given))
    assert teardown_cmd.read_record(tmp_path) == given


@pytest.mark.parametrize("region", ["local", "ap-northeast-2a", "x-1", "ap-northeast-123"])
def test_a_region_the_record_cannot_hold_is_refused_before_any_change(tmp_path: Path,
                                                                      monkeypatch: pytest.MonkeyPatch,
                                                                      region: str) -> None:
    """The configuration takes any Region its Kinesis ARN names; the record holds AWS Regions
    only. Refused once the facts are read (as dfr, read only): no systemctl, no drop, no file."""
    cfg = config(kinesis=f"arn:aws:kinesis:{region}:111122223333:stream/dfr-cdc")
    assert cfg.source.effective_region == region
    state = tmp_path / "state"
    for typed, yes in ((None, True), ("delete\nteardown\n", False)):
        host = no_rollback()
        with pytest.raises(ReplicatorError) as caught:
            teardown(state, host, typed=typed, yes=yes, cfg=cfg, monkeypatch=monkeypatch)
        err = caught.value
        assert err.what == "teardown refused: the AWS part could not read the record this configuration gives"
        assert err.why == f"region is not an AWS Region: {region!r}" and err.exit_code == 2
        assert len(host.calls) == 1 and teardown_cmd.MODULE in host.calls[0]          # the facts child only
        assert not [argv for argv in host.calls if argv[0] == "systemctl" or "drop" in argv]
        assert list(state.iterdir()) == []


def test_the_record_s_region_stays_shell_inert() -> None:
    """Letters, digits and - only, whatever the widened pattern takes: it goes into the
    script's ${REGION:-...} default."""
    for region in ("eusc-de-east-1", "us-isob-east-1", "abcd-efg-hij-klm-12"):
        assert teardown_cmd._REGION.fullmatch(region)
    for region in ("us-east-1;id", "us-east-1}", "us east-1", "US-EAST-1", "us-east-1\n", "u-east-1",
                   "abcde-east-1", "us-a-b-c-d-1"):
        assert not teardown_cmd._REGION.fullmatch(region), region


def test_a_record_written_by_hand_is_still_checked_in_full(tmp_path: Path) -> None:
    """from_json's checks hold for a record the host part wrote: one TeardownRecord each way."""
    own = record(delete_clone=True)
    assert teardown_cmd._check(own) is own
    with pytest.raises(ValueError, match="delete_clone after a rollback"):
        teardown_cmd._check(TeardownRecord(**{**own.__dict__, "rolled_back": True}))


# ----------------------------------------------------------------------------- an earlier fallback's files


def _setup_clone_at(config: Path, moment: datetime) -> None:
    """The configuration's 50-clone.yaml, as dfr setup clone's host step writes it (root's)."""
    drop_in = config.with_name(config.stem + ".d") / "50-clone.yaml"
    drop_in.parent.mkdir(exist_ok=True)
    drop_in.write_text("target: {}\n")
    os.utime(drop_in, (moment.timestamp(), moment.timestamp()))


@pytest.mark.parametrize("later", [True, False], ids=["setup-clone-since", "setup-clone-before"])
def test_dfr_setup_teardown_never_prints_an_earlier_fallback_s_record(tmp_path: Path, later: bool,
                                                                      monkeypatch: pytest.MonkeyPatch,
                                                                      capsys: pytest.CaptureFixture[str]) -> None:
    """The service user can rename root's record away and back (it owns the state directory): an
    earlier teardown's record put back after a setup clone again must not drive the AWS part (review
    2 of F5). Root rewrites 50-clone.yaml, in a directory dfr cannot write, at every setup clone."""
    from dsql_fallback_replicator.cli import commands

    monkeypatch.setattr(commands, "load_config_from_args", lambda args: clone_config())
    monkeypatch.setenv("DFR_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")
    (tmp_path / "state").mkdir()
    written(tmp_path / "state")                                   # host part done 2026-12-04 09:12 UTC
    config = tmp_path / "config.yaml"
    done = record().host_done_at
    _setup_clone_at(config, done + timedelta(days=1) if later else done - timedelta(days=1))
    code = main([str(config), "setup", "teardown"])
    captured = capsys.readouterr()
    if later:
        assert code != 0 and captured.out == "" and "the host part of the teardown is not done" in captured.err
    else:
        assert code == 0 and captured.out.endswith(SCRIPT_END + "\n")


@pytest.mark.parametrize("later", [True, False], ids=["setup-clone-since", "setup-clone-before"])
def test_kept_facts_older_than_the_last_setup_clone_are_not_used(tmp_path: Path, later: bool) -> None:
    """The same for the facts an interrupted host part kept: they say whether a rollback was made."""
    facts = tmp_path / TEARDOWN_FACTS
    facts.write_text(json.dumps(teardown_cmd.facts_json(HostFacts(meta=True, frozen_at=FROZEN))))
    facts.chmod(0o640)
    written_at = datetime.fromtimestamp(facts.stat().st_mtime, timezone.utc)
    config = tmp_path / "config.yaml"
    _setup_clone_at(config, written_at + timedelta(days=1) if later else written_at - timedelta(days=1))
    kept = teardown_cmd._saved_facts(tmp_path, str(config))
    assert (kept is None) if later else (kept is not None and kept.frozen_at == FROZEN)


def test_a_tools_refresh_after_the_host_part_does_not_hide_the_record(tmp_path: Path,
                                                                      monkeypatch: pytest.MonkeyPatch,
                                                                      capsys: pytest.CaptureFixture[str]) -> None:
    """`dfr` alone, the bootstrap block and ./dfr-fetch setup log a setup line on the host (the
    admin shell's tools refreshed): the AWS part is still printed from the record, which only a
    newer 50-clone.yaml (root's) supersedes (final review of F5)."""
    from dsql_fallback_replicator.cli import commands

    monkeypatch.setattr(commands, "load_config_from_args", lambda args: clone_config())
    monkeypatch.setenv("DFR_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")
    (tmp_path / "state").mkdir()
    written(tmp_path / "state")
    config = tmp_path / "config.yaml"
    later = record().host_done_at + timedelta(hours=1)
    monkeypatch.setattr(activity, "setup_lines",
                        lambda settings=None: [SimpleNamespace(exit_code=0, form="prepare", at=later)])
    assert host_state.current_teardown(tmp_path / "state", config_path=config) is None      # dfr alone: advisory
    assert host_state.current_teardown(tmp_path / "state", config_path=config, by_activity=False) == record()
    assert main([str(config), "setup", "teardown"]) == 0
    assert capsys.readouterr().out.endswith(SCRIPT_END + "\n")


@pytest.mark.parametrize("later", [True, False], ids=["setup-clone-since", "setup-clone-before"])
def test_dfr_alone_points_at_kept_facts_only_when_they_are_this_fallback_s(tmp_path: Path, later: bool) -> None:
    facts = tmp_path / TEARDOWN_FACTS
    facts.write_text(json.dumps(teardown_cmd.facts_json(HostFacts(meta=True, frozen_at=FROZEN))))
    written_at = datetime.fromtimestamp(facts.stat().st_mtime, timezone.utc)
    config = tmp_path / "config.yaml"
    _setup_clone_at(config, written_at + timedelta(days=1) if later else written_at - timedelta(days=1))
    assert host_state.kept_facts_stand(tmp_path, config_path=config) is not later
    assert host_state.kept_facts_stand(tmp_path / "none", config_path=config) is False
