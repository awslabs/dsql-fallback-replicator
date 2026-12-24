# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The benchmark review of 2026-12-09, rank 1 (A and C): ``dfr teardown`` given another
configuration than the service's (a rehearsal's ``rehearsal.yaml``, S31) took the service down.

- A: the unit runs only the service's file (S32), so another file's host part never reads the
  unit nor drives it, decided from the path before anything is touched; the service's runs on.
  Its record names its file (``config``), and, when the service's configuration names the same
  Kinesis stream, says so (``kept_shared``): every AWS name of the preparation comes from that
  stream (``setup_names``), so the AWS part deletes only the rehearsal's clone (when the record
  says so, tagged) and its security group, as the runbook's rehearsal step 7 does by hand. The
  service's ``dfr teardown`` and ``dfr`` never take that record, nor its kept facts, for their
  own. Without root it names this file's own command, never ``dfr teardown``.
- C: the AWS part deletes the Kinesis stream without ``--enforce-consumer-deletion``: dfr
  registers no consumer, so a stream with one is someone else's, and the script stops there.
- B: the AWS part keeps what is newer than its record. A copy printed before a later preparation
  under the same names (STYLE rule 11), run from shell history or with ``--local``, would have
  deleted that deployment. ``DONE_AT`` (the host part's end, UTC, a fixed value in dfr-run's view)
  against the creation times of the Kinesis stream, the CDC streams into it and the clone: one
  made after it, or whose time cannot be read (``None``, another offset, text), stops every delete
  before the question, ``TEARDOWN=yes`` too (exit 1, no run line); a clone made later between the
  plan and its delete is kept alone. Every time here is derived from the record's
  ``host_done_at`` (pinned): no test reads the real clock.
"""

from __future__ import annotations

import json
import re
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from dsql_fallback_replicator import host_state
from dsql_fallback_replicator.cli import output, service_cmd, setup_forms, setup_names, teardown_cmd
from dsql_fallback_replicator.cli.teardown_cmd import TEARDOWN_FACTS, TEARDOWN_RECORD, HostFacts
from dsql_fallback_replicator.errors import ReplicatorError
from dsql_fallback_replicator.runnable import BINARY, ENV_FILE, SCRIPT_END, STATE_DIR

from .runnable_checks import problems, rendered_problems
from .setup_harness import HOST, KINESIS, SERVICE_CONFIG, Ran, bash_or_skip, clone_config, not_found
from .test_no_clone import configuration
from .test_setup_forms import ACCOUNT, RDS_HOST, STREAM as RECORDED_STREAM, cli_problems, deletes, flat, pastes, \
    record, streams_listed, tag_and_time
from .test_setup_forms import run as run_script
from .test_shellcheck import _shellcheck
from .test_teardown import FROZEN, STREAM, Host, _a_fresh_record, kept, rehearsal_next, teardown  # noqa: F401

REHEARSAL = "/etc/dsql-fallback-replicator/rehearsal.yaml"
OTHER_KINESIS = "arn:aws:kinesis:ap-northeast-2:111122223333:stream/rehearsal-cdc"
# The rehearsal's own clone, under another cluster name than the production clone's (step 2).
REHEARSAL_CLONE = "app-rehearsal"
NAMES = setup_names.names(clone_config())
# The program as root with the rehearsal's file: what the host part's refusals name.
OWN_TEARDOWN = f"sudo DFR_STATE_DIR={STATE_DIR} DFR_ENV_FILE={ENV_FILE} {BINARY} {REHEARSAL} teardown"


def rehearsal_config() -> object:
    return clone_config(host=HOST.replace("app-fallback", REHEARSAL_CLONE))


def no_rollback_host() -> Host:
    """The service runs on (ordered off: its unit is up through the whole host part, and must be)."""
    return Host(facts=HostFacts(meta=True, cdc_stream_id=STREAM), ordered=False)


def unit_never_read() -> None:
    raise AssertionError("the service's unit was read")


def systemctl_calls(host: Host) -> list[list[str]]:
    return [argv for argv in host.calls if argv and argv[0] == "systemctl"]


def rehearsal_teardown(tmp_path: Path, host: Host, monkeypatch: pytest.MonkeyPatch, *, shared_with: object = KINESIS,
                       **options: object) -> tuple[int, str, str]:
    """The rehearsal's host part, as root, with the service's configuration naming ``shared_with``
    as its Kinesis stream (None: no service's configuration on this host)."""
    monkeypatch.setattr(teardown_cmd, "_service_stream", lambda path, environ: shared_with)
    monkeypatch.setattr(host_state, "no_clone", lambda cfg, config_path=None, **what: None)
    host.unit = unit_never_read  # type: ignore[method-assign]
    return teardown(tmp_path / "state", host, cfg=rehearsal_config(), config=REHEARSAL, monkeypatch=monkeypatch,
                    **options)  # type: ignore[arg-type]


# --------------------------------------------------------------------------- A: the host part


def test_a_rehearsal_s_host_part_as_root_never_stops_the_service(tmp_path: Path,
                                                                 monkeypatch: pytest.MonkeyPatch) -> None:
    """The review's failure scenario: root runs the program with rehearsal.yaml while the service
    replicates. Its unit is never read nor driven: no systemctl call, the service still up."""
    host = no_rollback_host()
    code, out, err = rehearsal_teardown(tmp_path, host, monkeypatch, yes=True, delete_clone=True)
    assert code == 0, out + err
    assert systemctl_calls(host) == [] and host.active
    assert "kept off at boot" not in out and "replication is off" not in out
    record_text = kept()
    assert "kept off at boot" not in record_text and "replication is off" not in record_text
    assert f"  · the service's unit is not touched: it runs only\n    {SERVICE_CONFIG}\n" in record_text
    assert out.startswith("done: the host part is taken down\n") and rehearsal_next(out), out
    # Its own children still ran, as dfr, with its own file: the reports, then the drop.
    drops = [argv for argv in host.calls if teardown_cmd.MODULE in argv and "drop" in argv]
    assert len(drops) == 1 and REHEARSAL in drops[0]
    assert rendered_problems(out, strict_width=True, tolerate=()) == []


def test_its_record_names_its_file_and_keeps_what_the_service_shares(tmp_path: Path,
                                                                     monkeypatch: pytest.MonkeyPatch) -> None:
    code, _, _ = rehearsal_teardown(tmp_path, no_rollback_host(), monkeypatch, yes=True, delete_clone=True)
    assert code == 0
    got = teardown_cmd.read_record(tmp_path / "state")
    assert got is not None and got.config == REHEARSAL and got.kept_shared is True
    assert got.clone == REHEARSAL_CLONE and got.delete_clone is True
    document = json.loads((tmp_path / "state" / TEARDOWN_RECORD).read_text())
    assert document["config"] == REHEARSAL and document["kept_shared"] is True


@pytest.mark.parametrize("shared_with", [OTHER_KINESIS, None], ids=["another-stream", "no-service-here"])
def test_on_a_stream_of_its_own_nothing_is_kept_for_the_service(tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
                                                                shared_with: object) -> None:
    host = no_rollback_host()
    code, _, _ = rehearsal_teardown(tmp_path, host, monkeypatch, shared_with=shared_with, yes=True)
    assert code == 0 and systemctl_calls(host) == []
    got = teardown_cmd.read_record(tmp_path / "state")
    assert got is not None and got.config == REHEARSAL and got.kept_shared is False


def test_the_preview_says_the_service_is_not_touched_and_what_is_kept(tmp_path: Path,
                                                                      monkeypatch: pytest.MonkeyPatch) -> None:
    host = no_rollback_host()
    code, out, _ = rehearsal_teardown(tmp_path, host, monkeypatch)
    assert code == 2 and host.calls[1:] == [] and systemctl_calls(host) == []     # the facts only
    # Its title, line 1, no stop row (nothing here stops this file's replicator), then the look that
    # says so: 76 columns, the screen's width.
    assert out.splitlines()[:7] == [f"dfr 0.1.0 teardown: {REHEARSAL}",
                                    "dry run: nothing changed (no terminal to ask in)",
                                    "  drop    _dfr_meta on the clone",
                                    "  drop    the DSQL canary",
                                    "  stays   the clone app-rehearsal",
                                    "  stays   the original app, the DSQL cluster",
                                    ""], out
    assert "  ! stop this file's replication first, if it is on (Ctrl-C in its terminal)\n" in out
    assert output.cells("  ! " + teardown_cmd.OTHER_RUN) == 76
    assert "stop replication" not in out and "  stop  " not in out
    # The service's fact, where in AWS (qw11 of the 2026-12-09 CLI benchmark) and what is kept for
    # it: the record's (G11-02's code_changes).
    record_text = kept()
    assert (f"not touched: its unit runs only {SERVICE_CONFIG}; stop this file's replication first, if it is on "
            "(Ctrl-C in its terminal)") in flat(record_text)
    # G11-01: the security group only if the clone's script made one (it reuses one that fits).
    assert ("in AWS, after: the clone's security group, if the clone script made one (ap-northeast-2, "
            "account 111122223333)") in flat(record_text)
    assert all(len(line) <= 76 for line in record_text.splitlines())
    assert ("kept: the CDC and Kinesis streams, the CDC role, the host's policies and the parameter group: "
            f"{SERVICE_CONFIG} uses them too") in flat(record_text)
    # Its confirmed command is this file's own, as root, never dfr teardown.
    # flat passes over the block's copy markers (they frame a block, R-A): its last command ends it.
    commands = flat(out).replace(" \\ ", " ")
    assert "dfr teardown" not in out
    assert commands.endswith(f"{OWN_TEARDOWN} --yes") and "--delete-clone" not in out
    assert output.is_copy_marker(out.rstrip("\n").splitlines()[-1])
    assert teardown_cmd.read_record(tmp_path / "state") is None
    assert rendered_problems(out, strict_width=True, tolerate=()) == []


def test_without_root_it_names_this_file_s_own_command(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Not dfr teardown, which takes the service's file and would take the service down."""
    host = no_rollback_host()
    with pytest.raises(ReplicatorError) as caught:
        rehearsal_teardown(tmp_path, host, monkeypatch, euid=1000)
    err = caught.value
    assert err.what == "teardown runs as root: run it with sudo" and err.exit_code == 2
    assert [c.text for c in err.commands] == [OWN_TEARDOWN] and problems(err.commands) == []
    assert host.calls == []
    # The service's own refusal is as it was.
    with pytest.raises(ReplicatorError) as service:
        teardown(tmp_path / "service", Host(), euid=1000, monkeypatch=monkeypatch)
    assert [c.text for c in service.value.commands] == ["dfr teardown"]


def test_a_resync_in_a_unit_refuses_another_file_s_host_part(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The service's host part stops a resync unit; another file's stops no unit: it is refused."""
    host = Host(facts=HostFacts(meta=True, cdc_stream_id=STREAM, resync_running=True,
                                resync_unit="dfr-resync-x.service", resync_tables=("app.t1",)), ordered=False)
    code, out, _ = rehearsal_teardown(tmp_path, host, monkeypatch, yes=True)
    assert code == 1 and systemctl_calls(host) == []
    assert out.startswith("refused: a resync is running\n") and "in dfr-resync-x.service" in flat(out)
    assert f"{OWN_TEARDOWN}" in flat(out).replace(" \\ ", " ")
    assert "dfr teardown" not in out and teardown_cmd.read_record(tmp_path / "state") is None


def test_the_service_s_configuration_decides_what_is_shared(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Read for its Kinesis stream; none on this host: nothing shared; one that does not read:
    refused before anything is touched, naming this file's own command."""
    service = tmp_path / "etc" / "config.yaml"
    monkeypatch.setattr(service_cmd, "HOST_CONFIG", str(service))
    assert teardown_cmd._service_stream(REHEARSAL, {}) is None
    configuration(tmp_path / "etc", "config.yaml", cloned=True)
    assert teardown_cmd._service_stream(REHEARSAL, {}) == KINESIS
    service.write_text("source: [\n")
    with pytest.raises(ReplicatorError) as caught:
        teardown_cmd._service_stream(REHEARSAL, {})
    err = caught.value
    assert err.what == f"teardown refused: cannot tell whether {service} uses this Kinesis stream too"
    assert err.exit_code == 2 and [c.text for c in err.commands] == [OWN_TEARDOWN]


def test_a_service_configuration_that_does_not_read_changes_nothing(tmp_path: Path,
                                                                   monkeypatch: pytest.MonkeyPatch) -> None:
    service = tmp_path / "etc" / "config.yaml"
    service.parent.mkdir()
    service.write_text("source: [\n")
    monkeypatch.setattr(service_cmd, "HOST_CONFIG", str(service))
    monkeypatch.setattr(host_state, "no_clone", lambda cfg, config_path=None, **what: None)
    host = no_rollback_host()
    host.unit = unit_never_read  # type: ignore[method-assign]
    with pytest.raises(ReplicatorError, match="cannot tell whether"):
        teardown(tmp_path / "state", host, cfg=rehearsal_config(), config=REHEARSAL, yes=True,
                 monkeypatch=monkeypatch)
    assert host.calls == [] and teardown_cmd.read_record(tmp_path / "state") is None


def test_the_service_never_takes_a_rehearsal_s_record_or_facts_for_its_own(tmp_path: Path) -> None:
    """One state directory for both (S31): the service's dfr teardown, and dfr alone, read the
    record and the kept facts of their own file only."""
    state = tmp_path / "state"
    state.mkdir()
    rehearsal = record(clone=REHEARSAL_CLONE, config=REHEARSAL, kept_shared=True)
    (state / TEARDOWN_RECORD).write_text(json.dumps(teardown_cmd.record_json(rehearsal)))
    assert host_state.current_teardown(state, config_path=SERVICE_CONFIG, by_activity=False) is None
    assert host_state.current_teardown(state, config_path=REHEARSAL, by_activity=False) == rehearsal
    facts = HostFacts(meta=True, frozen_at=FROZEN)
    (state / TEARDOWN_FACTS).write_text(json.dumps(teardown_cmd.kept_facts_json(facts, REHEARSAL)))
    assert json.loads((state / TEARDOWN_FACTS).read_text())["config"] == REHEARSAL
    assert not host_state.kept_facts_stand(state, config_path=SERVICE_CONFIG)
    assert teardown_cmd._saved_facts(state, SERVICE_CONFIG) is None
    assert host_state.kept_facts_stand(state, config_path=REHEARSAL)
    kept = teardown_cmd._saved_facts(state, REHEARSAL)
    assert kept is not None and kept.frozen_at == FROZEN
    # The service's own, as an earlier version wrote them (no config): as before.
    (state / TEARDOWN_FACTS).write_text(json.dumps(teardown_cmd.kept_facts_json(facts, SERVICE_CONFIG)))
    assert "config" not in json.loads((state / TEARDOWN_FACTS).read_text())
    assert host_state.kept_facts_stand(state, config_path=SERVICE_CONFIG)


def test_the_service_s_record_is_as_it_was() -> None:
    """Additive: the service's record has neither field; kept_shared needs a file of its own."""
    document = teardown_cmd.record_json(record())
    assert "config" not in document and "kept_shared" not in document
    assert teardown_cmd.from_json(document) == record()
    with pytest.raises(ValueError, match="kept_shared without a configuration of its own"):
        teardown_cmd.from_json({**document, "kept_shared": True})
    with pytest.raises(ValueError, match="config is not an absolute path"):
        teardown_cmd.from_json({**document, "config": "rehearsal.yaml"})
    with pytest.raises(ValueError, match="kept_shared is not true or false"):
        teardown_cmd.from_json({**document, "config": REHEARSAL, "kept_shared": "yes"})


# --------------------------------------------------------------------------- A: the AWS part


def shared_script(**changes: object) -> str:
    values: dict[str, object] = dict(clone=REHEARSAL_CLONE, config=REHEARSAL, kept_shared=True)
    values.update(changes)
    return setup_forms.render_teardown(rehearsal_config(), REHEARSAL, record=record(**values))  # type: ignore[arg-type]


# The rehearsal clone's own answers before the account's: its tag, its protection, its members.
REHEARSAL_ACCOUNT = (
    f"*\"group-name,Values=dfr-fallback-db-{REHEARSAL_CLONE}\"*) echo sg-0reh1234;;",
    *ACCOUNT,
)


def shared_calls(ran: Ran) -> list[str]:
    """The calls on what the service shares: any of them is one too many."""
    return [c for c in ran.calls if re.match(r"(dsql|kinesis|iam|cloudformation) ", c) or "parameter-group" in c]


def test_the_aws_part_of_a_shared_record_reads_and_plans_only_its_clone(tmp_path: Path) -> None:
    script = shared_script(delete_clone=True)
    assert "--enforce-consumer-deletion" not in script and script.endswith(SCRIPT_END + "\n")
    assert f"# It deletes only the clone and its security group: {SERVICE_CONFIG} uses the rest." in script
    ran = run_script(script, tmp_path, REHEARSAL_ACCOUNT)
    assert ran.code == 2, ran.out + ran.err
    assert deletes(ran) == [] and shared_calls(ran) == []
    assert f"  clone            {REHEARSAL_CLONE} (deletion protection off first)\n" in ran.out
    assert f"  final snapshot   {REHEARSAL_CLONE}-dfr-final-" in ran.out
    # The clone goes before it, so its group goes without a condition (G11-05).
    assert f"  security group   dfr-fallback-db-{REHEARSAL_CLONE}\n" in ran.out
    assert "  Kinesis stream " not in ran.out and "  CDC role " not in ran.out and "  CDC stream " not in ran.out
    assert ("kept: the CDC and Kinesis streams, the CDC role, the host's policies and the parameter group: "
            f"{SERVICE_CONFIG} uses them too") in flat(ran.out)
    pastes(ran)
    assert cli_problems(ran.calls) == []


def test_the_aws_part_of_a_shared_record_deletes_only_the_clone_and_its_group(tmp_path: Path) -> None:
    """Runbook rehearsal step 7: the clone (deletion protection off first, a final snapshot) and
    its security group; the streams, the roles, the host's policies and the parameter group stay."""
    ran = run_script(shared_script(delete_clone=True), tmp_path, REHEARSAL_ACCOUNT, env={"TEARDOWN": "yes"})
    assert ran.code == 0, ran.out + ran.err
    assert shared_calls(ran) == []
    changed = deletes(ran)
    assert changed[0].startswith(f"rds modify-db-cluster --db-cluster-identifier {REHEARSAL_CLONE} "
                                 "--no-deletion-protection")
    assert [c.split()[1] for c in changed] == ["modify-db-cluster", "delete-db-instance", "delete-db-cluster",
                                               "delete-security-group"]
    assert "--group-id sg-0reh1234" in changed[-1]
    # The clone and its security group (the final snapshot is kept: no delete of its own).
    assert "\nthis run: 2 of 2 deleted\n\ndone: the fallback is taken down (2 deleted)\n" in ran.out
    assert ran.out.endswith(f"  left  final snapshot {REHEARSAL_CLONE}-dfr-final-{changed[2].split('-dfr-final-')[1][:8]}"
                            " (billed)\n")
    pastes(ran)
    assert cli_problems(ran.calls) == []


def test_a_shared_record_that_keeps_the_clone_deletes_only_its_group(tmp_path: Path) -> None:
    ran = run_script(shared_script(), tmp_path, REHEARSAL_ACCOUNT, env={"TEARDOWN": "yes"})
    assert ran.code == 0, ran.out + ran.err
    assert shared_calls(ran) == [] and [c.split()[1] for c in deletes(ran)] == ["delete-security-group"]
    assert (f"  stays            the clone {REHEARSAL_CLONE}\n"                # a row of its own (conventions §2)
            "  stays            the original app, the DSQL cluster\n") in ran.out
    assert ran.out.endswith(f"  left  the clone {REHEARSAL_CLONE} (running, deletion protection on)\n")
    pastes(ran)


# Before the clone (D38): the record names the clone the configuration plans, which is not there.
NO_CLONE_YET = (
    f"*\"group-name,Values=dfr-fallback-db-{REHEARSAL_CLONE}\"*) echo None;;",
    f"*\"--db-cluster-identifier {REHEARSAL_CLONE} \"*) {not_found('DBClusterNotFoundFault')};;",
    *ACCOUNT,
)


def test_a_shared_record_before_the_clone_has_nothing_of_its_own(tmp_path: Path) -> None:
    """A teardown before the clone (D38): no clone, no group; what it has is the service's."""
    script = shared_script(final_reports={})
    ran = run_script(script, tmp_path, NO_CLONE_YET, env={"TEARDOWN": "yes"})
    assert ran.code == 0, ran.out + ran.err
    assert shared_calls(ran) == [] and deletes(ran) == []
    # The clone first: the plan reads it before its group (its creation time too, rank 1 B).
    assert (f"\nnot there: the clone {REHEARSAL_CLONE}, the security group\n"
            f"  dfr-fallback-db-{REHEARSAL_CLONE}\n") in ran.out
    assert "\nkept: the CDC and Kinesis streams" in ran.out
    assert ran.out.endswith("\n\nnothing to do: nothing of this fallback is left in AWS\n")
    pastes(ran)


def test_a_shared_record_s_script_is_shellcheck_clean(tmp_path: Path) -> None:
    shellcheck = _shellcheck()
    if shellcheck is None:
        pytest.skip("shellcheck is not installed")
    paths = []
    for name, script in (("delete", shared_script(delete_clone=True)), ("keep", shared_script()),
                         ("no-clone", shared_script(final_reports={}))):
        path = tmp_path / f"teardown-{name}.sh"
        path.write_text(script, encoding="utf-8")
        paths.append(str(path))
    done = subprocess.run([shellcheck, *paths], capture_output=True, text=True, timeout=120)
    assert done.returncode == 0, done.stdout + done.stderr


def test_a_rehearsal_s_refusals_name_its_own_command() -> None:
    with pytest.raises(ReplicatorError) as missing:
        setup_forms.render_teardown(rehearsal_config(), REHEARSAL, record=None)  # type: ignore[arg-type]
    assert [c.text for c in missing.value.commands] == [OWN_TEARDOWN]
    with pytest.raises(ReplicatorError, match="another configuration") as other:
        shared_script(kinesis_stream_arn=OTHER_KINESIS)
    assert [c.text for c in other.value.commands] == [OWN_TEARDOWN]


# --------------------------------------------------------------------------- C: the Kinesis stream's delete


def test_the_kinesis_stream_goes_without_enforce_consumer_deletion(tmp_path: Path) -> None:
    script = setup_forms.render_teardown(clone_config(), SERVICE_CONFIG, record=record())
    assert "--enforce-consumer-deletion" not in script
    ran = run_script(script, tmp_path, ACCOUNT, env={"TEARDOWN": "yes"})
    assert ran.code == 0, ran.out + ran.err
    kinesis = [c for c in ran.calls if c.startswith("kinesis delete-stream")]
    assert kinesis == ["kinesis delete-stream --stream-name dfr-cdc --region ap-northeast-2"]
    assert cli_problems(ran.calls) == []


def test_a_stream_with_a_consumer_stops_the_aws_part_there(tmp_path: Path) -> None:
    """Someone else reads it: AWS refuses the delete, and nothing after it is deleted."""
    consumer = ("*\"kinesis delete-stream\"*) echo 'An error occurred (ResourceInUseException) when calling the "
                "DeleteStream operation: Stream dfr-cdc has registered consumers' >&2; exit 254;;")
    ran = run_script(setup_forms.render_teardown(clone_config(), SERVICE_CONFIG, record=record()), tmp_path,
                     [consumer, *ACCOUNT], env={"TEARDOWN": "yes"})
    assert ran.code != 0
    assert "the Kinesis stream dfr-cdc was not deleted:" in flat(ran.out + ran.err)
    after = ran.calls[next(i for i, c in enumerate(ran.calls) if c.startswith("kinesis delete-stream")) + 1:]
    assert not [c for c in after if re.match(r"\S+ delete-", c)]
    assert f"iam delete-role --role-name {NAMES.cdc_role}" not in ran.calls


# --------------------------------------------------------------------------- B: what is newer than the record


# The record's host part (test_setup_forms.record: 2026-12-04 09:12 UTC, pinned), three days after
# and five days before; each written as the AWS CLI prints it.
DONE = record().host_done_at
BEFORE = DONE - timedelta(days=3)
AFTER = DONE + timedelta(days=5)


def v2(moment: datetime) -> str:
    """An AWS CLI v2's ISO time under TZ=UTC: what it prints for Kinesis's, DSQL's and RDS's."""
    return moment.astimezone(timezone.utc).isoformat(timespec="microseconds")


def epoch(moment: datetime) -> str:
    """``cli_timestamp_format = wire`` (or an AWS CLI v1) for Kinesis's and DSQL's epoch times."""
    return str(moment.timestamp())


def created(moment: datetime) -> str:
    """How the refusal names a creation time."""
    return f"(created {moment.astimezone(timezone.utc):%Y-%m-%d %H:%M} UTC)"


def kinesis_at(at: str) -> str:
    return f"*CreationTimestamp*) echo '{at}';;"


# Line 1 of the refusal (G11: it stops every delete before the question, in the section 6 form).
VERDICT = "refused: another preparation uses these names"
# A time it cannot read: said as found, not as proven (batch C's review, C-UX-5).
UNREAD = "(no creation time it can read)"
MAY_VERDICT = VERDICT.replace("another preparation uses", "another preparation may use")


def refused_newer(ran: Ran, *names: str, may: bool = False) -> None:
    """Exit 1 with nothing deleted, nothing asked: line 1, then the row that lists ``names`` under
    kept, the last lines, and no run line (running it again refuses again: no next:). ``may``:
    one of them has a time it cannot read, so neither line says another preparation made them."""
    assert ran.code == 1, ran.out + ran.err
    assert deletes(ran) == [], ran.calls
    assert "Type teardown" not in ran.out + ran.err and "would delete" not in ran.out
    why = ("not known to be older than this host part, so maybe another preparation's" if may else
           "made after this host part, so another preparation's")
    # One blank line after the first lines, then line 1 and its row (section 6); nothing after it.
    _, line, rows = ran.out.partition(f"\n\n{MAY_VERDICT if may else VERDICT}\n")
    assert line, ran.out
    assert rows.startswith("  ! kept: ") and flat(rows) == f"! kept: {', '.join(names)}: {why}", rows
    assert ran.err == "" and "\n\n\n" not in ran.out
    assert "./dfr-run" not in ran.out + ran.err and "next:" not in ran.out + ran.err
    pastes(ran)
    assert cli_problems(ran.calls) == []


@pytest.mark.parametrize("env", [{"TEARDOWN": "yes"}, {}], ids=["teardown-yes", "no-terminal"])
def test_a_kinesis_stream_made_after_the_host_part_stops_every_delete(tmp_path: Path, env: dict[str, str]) -> None:
    ran = run_script(setup_forms.render_teardown(clone_config(), SERVICE_CONFIG, record=record(delete_clone=True)),
                     tmp_path, [kinesis_at(v2(AFTER)), *ACCOUNT], env=env)
    refused_newer(ran, f"the Kinesis stream dfr-cdc {created(AFTER)}")
    assert ran.out.endswith(f"\n\n{VERDICT}\n  ! kept: the Kinesis stream dfr-cdc {created(AFTER)}: made\n"
                            "    after this host part, so another preparation's\n")


def test_in_a_terminal_it_asks_nothing(tmp_path: Path) -> None:
    from .test_setup_forms import run as run_typed

    ran = run_typed(setup_forms.render_teardown(clone_config(), SERVICE_CONFIG, record=record()), tmp_path,
                    [kinesis_at(v2(AFTER)), *ACCOUNT], typed="teardown\n")
    refused_newer(ran, f"the Kinesis stream dfr-cdc {created(AFTER)}")


def test_every_newer_one_is_named_with_its_time(tmp_path: Path) -> None:
    """The Kinesis stream, a CDC stream into it and the clone, in the plan's order; the last line
    of a refusal within 76 columns (H15)."""
    cases = [kinesis_at(v2(AFTER)), streams_listed((RECORDED_STREAM, "ACTIVE"), at=v2(AFTER)),
             tag_and_time(at=v2(AFTER + timedelta(hours=1))), *ACCOUNT]
    ran = run_script(setup_forms.render_teardown(clone_config(), SERVICE_CONFIG, record=record(delete_clone=True)),
                     tmp_path, cases, env={"TEARDOWN": "yes"})
    refused_newer(ran, f"the CDC stream {RECORDED_STREAM} {created(AFTER)}",
                  f"the Kinesis stream dfr-cdc {created(AFTER)}",
                  f"the clone app-fallback {created(AFTER + timedelta(hours=1))}")
    assert rendered_problems(ran.out + ran.err, strict_width=True, tolerate=(), script=True) == []


@pytest.mark.parametrize("platform", ["aurora", "rds"])
def test_the_refusal_fits_76_columns_with_aws_s_longest_names(tmp_path: Path, platform: str) -> None:
    """WIRE_VALUES (a Kinesis stream name of 128, a role of 64, a path of 80): every line of the
    refusal within 76 columns but a name longer than a line, alone on its own (H15)."""
    from .test_setup_scripts import WIRE_VALUES, _wire

    cfg = _wire("aurora-mysql", platform, "secret")
    teardown = record(role=WIRE_VALUES["role"], kinesis_stream_arn=cfg.source.kinesis_stream_arn,
                      clone="ecommerce-production-fallback", original="ecommerce-production", delete_clone=True)
    script = setup_forms.render_teardown(cfg, WIRE_VALUES["path"], record=teardown)
    cases = [kinesis_at(v2(AFTER)), streams_listed((RECORDED_STREAM, "ACTIVE"), at=v2(AFTER)),
             f"*\"dsql get-stream\"*) echo {cfg.source.kinesis_stream_arn};;", tag_and_time(at=v2(AFTER)), *ACCOUNT]
    ran = run_script(script, tmp_path, cases, env={"TEARDOWN": "yes"})
    noun = "the clone" if platform == "aurora" else "the restored instance"
    refused_newer(ran, f"the CDC stream {RECORDED_STREAM} {created(AFTER)}",
                  f"the Kinesis stream {WIRE_VALUES['stream']} {created(AFTER)}",
                  f"{noun} ecommerce-production-fallback {created(AFTER)}")
    assert rendered_problems(ran.out + ran.err, strict_width=True, tolerate=(), script=True) == []


def test_a_cdc_stream_into_another_kinesis_stream_is_not_counted(tmp_path: Path) -> None:
    """A newer stream into the Kinesis stream refuses; a newer one into another (another
    deployment's on the same DSQL cluster) is not this deployment's, and the run goes on as before."""
    ours = (f"*\"dsql list-streams\"*) printf '{RECORDED_STREAM}\\tACTIVE\\t{v2(BEFORE)}\\n"
            f"later\\tACTIVE\\t{v2(AFTER)}\\n';;")
    script = setup_forms.render_teardown(clone_config(), SERVICE_CONFIG, record=record())
    ran = run_script(script, tmp_path / "ours", [ours, *ACCOUNT], env={"TEARDOWN": "yes"})
    refused_newer(ran, f"the CDC stream later {created(AFTER)}")
    theirs = "*\"dsql get-stream\"*\"--stream-identifier later \"*) echo arn:aws:kinesis:ap-northeast-2:1:stream/x;;"
    ran = run_script(script, tmp_path / "theirs", [ours, theirs, *ACCOUNT], env={"TEARDOWN": "yes"})
    assert ran.code == 0, ran.out + ran.err
    assert [c.split("--stream-identifier ")[1] for c in ran.calls if c.startswith("dsql delete-stream")] == [
        RECORDED_STREAM]
    pastes(ran)


@pytest.mark.parametrize("changes", [{"delete_clone": True}, {"rolled_back": True}, {}],
                         ids=["delete-clone", "rolled-back", "kept"])
def test_a_clone_made_after_the_host_part_refuses_whatever_the_record_does_with_it(tmp_path: Path,
                                                                                   changes: dict[str, bool]) -> None:
    """A later preparation's clone under this name: its undated resources may be the later one's
    too, so nothing is deleted, the rolled-back record's run included (D1)."""
    ran = run_script(setup_forms.render_teardown(clone_config(), SERVICE_CONFIG, record=record(**changes)), tmp_path,
                     [tag_and_time(at=v2(AFTER)), *ACCOUNT], env={"TEARDOWN": "yes"})
    refused_newer(ran, f"the clone app-fallback {created(AFTER)}")


def test_a_shared_record_s_newer_clone_refuses_and_an_older_one_goes(tmp_path: Path) -> None:
    newer = run_script(shared_script(delete_clone=True), tmp_path / "newer",
                       [tag_and_time(at=v2(AFTER)), *REHEARSAL_ACCOUNT], env={"TEARDOWN": "yes"})
    refused_newer(newer, f"the clone {REHEARSAL_CLONE} {created(AFTER)}")
    assert shared_calls(newer) == []
    older = run_script(shared_script(delete_clone=True), tmp_path / "older",
                       [tag_and_time(at=v2(BEFORE)), *REHEARSAL_ACCOUNT], env={"TEARDOWN": "yes"})
    assert older.code == 0, older.out + older.err
    assert [c.split()[1] for c in deletes(older)] == ["modify-db-cluster", "delete-db-instance", "delete-db-cluster",
                                                     "delete-security-group"]


def test_epoch_times_are_compared_in_seconds(tmp_path: Path) -> None:
    """cli_timestamp_format = wire, or an AWS CLI v1: Kinesis's and DSQL's times as epoch seconds.
    Older: the run as before; newer: refused, named without a time."""
    script = setup_forms.render_teardown(clone_config(), SERVICE_CONFIG, record=record())
    old = [kinesis_at(epoch(BEFORE)), streams_listed((RECORDED_STREAM, "ACTIVE"), at=epoch(BEFORE)), *ACCOUNT]
    ran = run_script(script, tmp_path / "older", old, env={"TEARDOWN": "yes"})
    assert ran.code == 0, ran.out + ran.err
    assert "kinesis delete-stream --stream-name dfr-cdc --region ap-northeast-2" in ran.calls
    new = [kinesis_at(epoch(AFTER)), streams_listed((RECORDED_STREAM, "ACTIVE"), at=epoch(DONE + timedelta(seconds=1))),
           *ACCOUNT]
    ran = run_script(script, tmp_path / "newer", new, env={"TEARDOWN": "yes"})
    refused_newer(ran, f"the CDC stream {RECORDED_STREAM}", "the Kinesis stream dfr-cdc")


@pytest.mark.parametrize("at", ["None", "", "2026-12-01T13:59:00.123000+09:00", "1.7963E9", "yesterday",
                                epoch(DONE), v2(DONE)],
                         ids=["none", "empty", "another-offset", "exponent", "text", "epoch-equal", "iso-equal"])
def test_a_time_that_cannot_be_read_as_before_keeps_what_it_names(tmp_path: Path, at: str) -> None:
    """RDS answers None for an instance still being created; an offset other than UTC, a number
    in another form or text is no time: kept, as a time equal to the host part's end is (not
    before it)."""
    cfg = clone_config(platform="rds", host=RDS_HOST)
    ran = run_script(setup_forms.render_teardown(cfg, SERVICE_CONFIG, record=record(delete_clone=True)), tmp_path,
                     [tag_and_time(at=at), *ACCOUNT], env={"TEARDOWN": "yes"})
    read = at in (v2(DONE), epoch(DONE))                    # read, and not before: made after, as found
    shown = f" {created(DONE)}" if at == v2(DONE) else "" if read else f" {UNREAD}"
    refused_newer(ran, f"the restored instance app-fallback{shown}", may=not read)
    assert "InstanceCreateTime" in " ".join(ran.calls)
    assert rendered_problems(ran.out + ran.err, strict_width=True, tolerate=(), script=True) == []


def test_a_time_it_reads_and_one_it_cannot_say_what_was_found(tmp_path: Path) -> None:
    """Batch C's review, C-UX-5: one proven newer and one it cannot read: both kept, each named as
    found, and the verdict says another preparation may use the names, never that it does."""
    ran = run_script(setup_forms.render_teardown(clone_config(), SERVICE_CONFIG, record=record(delete_clone=True)),
                     tmp_path, [kinesis_at(v2(AFTER)), tag_and_time(at="None"), *ACCOUNT], env={"TEARDOWN": "yes"})
    refused_newer(ran, f"the Kinesis stream dfr-cdc {created(AFTER)}", f"the clone app-fallback {UNREAD}", may=True)
    assert "another preparation uses" not in flat(ran.err) and "made after" not in flat(ran.err)


def test_the_local_zone_of_the_shell_does_not_matter(tmp_path: Path) -> None:
    """TZ=Asia/Seoul in the admin shell: the script exports TZ=UTC before its first AWS call, so
    the AWS CLI v2 prints Kinesis's and DSQL's times in UTC (the stub answers +09:00 otherwise,
    setup_harness.created_in_tz), and the run is the one under UTC. Without that export it would
    keep both, and delete nothing."""
    script = setup_forms.render_teardown(clone_config(), SERVICE_CONFIG, record=record())
    seoul = run_script(script, tmp_path / "seoul", ACCOUNT, env={"TEARDOWN": "yes", "TZ": "Asia/Seoul"})
    utc = run_script(script, tmp_path / "utc", ACCOUNT, env={"TEARDOWN": "yes", "TZ": "UTC"})
    assert seoul.code == utc.code == 0, seoul.out + seoul.err
    assert seoul.calls == utc.calls and deletes(seoul)
    without = script.replace("export TZ=UTC; ", "")
    assert without != script
    ran = run_script(without, tmp_path / "without", ACCOUNT, env={"TEARDOWN": "yes", "TZ": "Asia/Seoul"})
    refused_newer(ran, f"the CDC stream {RECORDED_STREAM} {UNREAD}", f"the Kinesis stream dfr-cdc {UNREAD}", may=True)


@pytest.mark.parametrize("second", [v2(AFTER), "None"], ids=["newer", "unreadable"])
def test_a_clone_made_since_the_plan_is_kept_alone(tmp_path: Path, second: str) -> None:
    """Older at the plan, newer at the read right before its first change (a counter file in the
    stub): the other deletes ran, all older at the plan; the clone is kept with its step line, gets
    nothing changed, no final snapshot and no command that turns its protection off. A time it
    cannot read then is kept the same way, said as found (batch C's review, C-UX-5)."""
    from .test_clone_teardown_guards import clone_calls, then

    later = then(f"printf '{second}\\tavailable\\tTrue\\tapp\\n'")
    ran = run_script(setup_forms.render_teardown(clone_config(), SERVICE_CONFIG, record=record(delete_clone=True)),
                     tmp_path, [later, *ACCOUNT], env={"TEARDOWN": "yes"})
    assert ran.code == 0, ran.out + ran.err
    assert "  clone            app-fallback (deletion protection off first)\n" in ran.out
    assert clone_calls(ran) == [] and not [c for c in ran.calls if "snapshot" in c or "modify-db" in c]
    why = ("it was made after this host part: another preparation's" if second != "None" else
           "its creation time cannot be read: maybe another preparation's")
    assert f"· the clone app-fallback is kept: {why} " in flat(ran.out)
    if second != "None":
        assert ("  · the clone app-fallback is kept: it was made after this host part:\n"
                "    another preparation's\n") in ran.out
    assert "kinesis delete-stream --stream-name dfr-cdc --region ap-northeast-2" in ran.calls
    # Left to you as it is (G11-09), nothing about its protection.
    assert re.search(r"\nthis run: \d+ of \d+ deleted, 1 kept; never there: ", ran.out), ran.out
    assert ran.out.endswith("\n\ndone: the fallback is taken down, except the clone (7 deleted)\n"
                            "  left  the clone app-fallback (running)\n")
    assert "no-deletion-protection" not in ran.out + ran.err
    pastes(ran)


def test_dfr_run_s_view_shows_done_at_and_nothing_past_it() -> None:
    """DONE_AT is a value of the record, fixed (the run line cannot change it), in dfr-run's view
    (its awk: from REGION= to the first if or exec); DONE_EPOCH and the export are past it."""
    script = setup_forms.render_teardown(clone_config(), SERVICE_CONFIG, record=record())
    view = re.search(r"^REGION=.*?^(?:if|exec) ", script, re.S | re.M)
    assert view is not None
    assert "\nDONE_AT=2026-12-04T09:12:00\n" in view.group(0)
    assert "DONE_EPOCH" not in view.group(0) and "TZ=" not in view.group(0) and "older" not in view.group(0)
    assert f"export TZ=UTC; DONE_EPOCH={int(DONE.timestamp())}; NEWER=\"\"; UNDATED=\"\"" in script
    # Before the first AWS call (the plan's first read).
    assert script.index("export TZ=UTC") < script.index("if get LISTED dsql list-streams")
    assert "--enforce-consumer-deletion" not in script
    # A run line's DONE_AT is taken over by the script's own (a fixed value, as KINESIS_ARN).
    assert "DONE_AT=\"${DONE_AT:-" not in script


@pytest.mark.parametrize(("time", "before"), [
    (v2(DONE - timedelta(seconds=1)), True), (v2(DONE), False), (v2(DONE).replace("+00:00", "Z"), False),
    ((DONE - timedelta(seconds=1)).strftime("%Y-%m-%dT%H:%M:%S.123Z"), True), (v2(BEFORE), True), (v2(AFTER), False),
    ("2026-12-01T13:59:00+09:00", False), ("2026-12-01T04:59Z", False), (epoch(DONE - timedelta(seconds=1)), True),
    (str(int(DONE.timestamp()) - 1), True), (str(int(DONE.timestamp())), False), (epoch(AFTER), False),
    ("None", False), ("", False), ("1.7963E9", False), ("0123", False), ("9" * 30, False), (".5", False),
    ("1", False), (f"{int(DONE.timestamp()) - 1}.5.5", False),
    ("2026-12-01", False), ("yesterday", False)])
def test_older_is_before_done_at_only_for_a_utc_or_epoch_time(time: str, before: bool) -> None:
    """``older`` alone, under bash with set -euo pipefail, as the script runs it."""
    bash = bash_or_skip()
    lines = setup_forms._later_lines()
    done = f"DONE_AT={DONE:%Y-%m-%dT%H:%M:%S}; DONE_EPOCH={int(DONE.timestamp())}"
    body = "\n".join(["set -euo pipefail", done, *lines, 'if older "$1"; then echo before; else echo kept; fi'])
    ran = subprocess.run([bash, "-c", body, "older", time], capture_output=True, text=True, timeout=30)
    assert (ran.returncode, ran.stderr) == (0, ""), ran.stderr
    assert ran.stdout == ("before\n" if before else "kept\n"), time


def test_the_newer_scripts_are_shellcheck_clean(tmp_path: Path) -> None:
    shellcheck = _shellcheck()
    if shellcheck is None:
        pytest.skip("shellcheck is not installed")
    path = tmp_path / "later.sh"
    path.write_text("\n".join(["#!/usr/bin/env bash", "set -euo pipefail", "DONE_AT=x; DONE_EPOCH=1; NEWER=; UNDATED=",
                                *setup_forms._later_lines(), 'later a "$1"; echo "$NEWER$UNDATED"']) + "\n")
    done = subprocess.run([shellcheck, str(path)], capture_output=True, text=True, timeout=120)
    assert done.returncode == 0, done.stdout + done.stderr
