# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Finding F1 of the security review's threat model: nothing a generated admin script holds runs as a command
in the admin shell (which has AWS admin credentials), whatever its source. dfr-run runs the
teardown script without a question of its own, so a value such as ``x$(cmd)`` at its top would
run before the script's own ``teardown`` question.

Each value that is not a constant of this code is escaped where the script holds it
(``setup_cmd._variable``, ``_in_quotes``, ``_fixed``), or refused before it gets there: the
teardown record's fields (``teardown_cmd.from_json``), the recorded CDC stream id
(``stream_identity.read_identity``), the configuration's values (its model), its path. Hostile
values are ``$(touch pwned)``, backquotes, quotes, a ``}`` and a newline: either refused, or the
script runs under bash with the stub aws of ``setup_harness`` and nothing named ``pwned`` appears,
while the variable holds the value byte for byte."""

from __future__ import annotations

import io
import json
import os
import subprocess
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Optional, Sequence

import pytest
from pydantic import ValidationError

from dsql_fallback_replicator.cli import setup_cmd, setup_forms, setup_names, teardown_cmd
from dsql_fallback_replicator.cli.teardown_cmd import TEARDOWN_RECORD, HostFacts
from dsql_fallback_replicator.config.model import ReplicatorConfig
from dsql_fallback_replicator.errors import ConfigError, ReplicatorError
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.meta import stream_identity
from dsql_fallback_replicator.runnable import fetch_command, run_command

from .setup_harness import CLUSTER, DEFAULTS, HOST, INSTANCE, KINESIS, PREPARE, SERVICE_CONFIG, bash_or_skip, \
    clone_config, run_script
from .test_fetch_scripts import install, shell_line, shown_values
from .test_setup_forms import ACCOUNT, CREATED, STREAM, flat, listed, record
from .test_setup_forms import run as run_in

PWNED = "$(touch pwned)"
HOSTILE = (PWNED, "`touch pwned`", '"quote"', "'single'", "a}b", "line\nbreak")
NAMES = setup_names.names(clone_config())
PRINTABLE = "".join(chr(code) for code in range(0x20, 0x7F))
CONTROL = [chr(code) for code in (*range(0x00, 0x20), 0x7F, *range(0x80, 0xA0))]


def not_a_default(value: str) -> bool:
    """What ``"${NAME:-value}"`` cannot hold: ``}``, ``'``, a control character."""
    return any(c in "}'" or c in CONTROL for c in value)


def pwned(directory: Path) -> list[Path]:
    return list(directory.rglob("pwned"))


def bash_holds(lines: Sequence[str], names: Sequence[str], directory: Path) -> list[str]:
    """``lines`` run under bash in ``directory`` (no variable of ``names`` in the environment), then
    what each of ``names`` holds."""
    bash = bash_or_skip()
    directory.mkdir(parents=True, exist_ok=True)
    shown = "".join(f'printf "%s\\0" "${{{name}}}"\n' for name in names)
    done = subprocess.run([bash, "-c", "\n".join(lines) + "\n" + shown], cwd=directory, capture_output=True,
                          timeout=60, env={"PATH": os.environ["PATH"], "HOME": str(directory)})
    assert done.returncode == 0, done.stderr
    return done.stdout.decode().split("\0")[:-1]


def values_of(script: str, names: Sequence[str], directory: Path, name: str,
              env: Optional[dict[str, str]] = None) -> dict[str, str]:
    """The script's values as bash holds them once its top ran (through the harness, with the stub
    aws): it stops before its helpers, and each value is written to a file of its own."""
    assert script.count("\nexec 3>&2\n") == 1
    shown = "".join(f'printf "%s" "${{{value}}}" > seen-{value}\n' for value in names)
    ran = run_script(script.replace("\nexec 3>&2\n", f"\n{shown}exit 0\nexec 3>&2\n", 1), directory, name=name,
                     env=env)
    assert ran.code == 0, ran.err
    assert pwned(directory) == []
    return {value: (directory / f"seen-{value}").read_bytes().decode() for value in names}


# ----------------------------------------------------------------------------- _variable, _in_quotes


def test_a_value_at_the_top_round_trips_through_bash_for_every_printable_character(tmp_path: Path) -> None:
    """Every printable ASCII character but } and ' (alone, all together, and the hostile values),
    as ``NAME="${NAME:-value}"`` holds it: bash reads back the value, and runs nothing in it."""
    held = PRINTABLE.replace("}", "").replace("'", "")
    values = [*held, held, PWNED, "`touch pwned`", '"quote"', "\\", "x\\", "\\$(touch pwned)", "$HOME", "~/x",
              "$HOME/x", "$((1 + 1))", "a b  c", "{a,b", "*"]
    names = [f"V{i}" for i in range(len(values))]
    lines = [line for name, value in zip(names, values) for line in setup_cmd._variable(name, value, "a note")]
    assert bash_holds(lines, names, tmp_path) == values
    assert pwned(tmp_path) == []


# Non-ASCII: in a Shift_JIS, Big5, GBK or GB18030 locale the byte 0x5C of an escaping backslash
# can be read as the second byte of the character before it, so only printable ASCII is escaped.
NON_ASCII = ["\u8868$(touch pwned)", "\u30bd\"", "caf\u00e9", "\uff12", "\u0662"]


@pytest.mark.parametrize("value", ["}", "'", "a}b", "'single'", *CONTROL, "line\nbreak", *NON_ASCII])
def test_a_brace_a_quote_or_a_control_character_cannot_be_a_value_at_the_top(value: str) -> None:
    with pytest.raises(ValueError):
        setup_cmd._variable("NAME", value)


@pytest.mark.parametrize("value", [*NON_ASCII, *CONTROL])
def test_only_printable_ascii_goes_inside_double_quotes(value: str) -> None:
    with pytest.raises(ValueError):
        setup_cmd._in_quotes(value)


def test_text_inside_double_quotes_round_trips_and_the_script_s_own_variables_still_expand(tmp_path: Path) -> None:
    values = [*PRINTABLE, PRINTABLE, *HOSTILE[:5]]
    lines = [f'V{i}="$HOME|{setup_cmd._in_quotes(value)}"' for i, value in enumerate(values)]
    assert bash_holds(lines, [f"V{i}" for i in range(len(values))], tmp_path) == [
        f"{tmp_path}|{value}" for value in values]
    assert pwned(tmp_path) == []
    for control in CONTROL:
        with pytest.raises(ValueError):
            setup_cmd._in_quotes(f"a{control}b")
        with pytest.raises(ValueError):
            setup_cmd._comment(f"a{control}b")


@pytest.mark.parametrize("shell_name", ["bash", "zsh"])
def test_dfr_run_shows_escaped_values_as_they_are_and_runs_nothing(tmp_path: Path, shell_name: str) -> None:
    """dfr-run's values view takes the escapes off and shows each value as a line that pastes in
    front of ./dfr-run (V2 of 2026-12-08): one the shell would read, in single quotes, in the log
    of a script that previews and asks itself (G05); without a terminal the script's own dry run
    runs nothing either."""
    from .test_fetch_scripts import shell_or_skip

    shell = shell_or_skip(shell_name)
    home = install(tmp_path)
    script = setup_cmd.render_clone(clone_config(), SERVICE_CONFIG, role=PWNED, instance_id="`touch pwned`",
                                    host_groups=['"quote"', "sg-0aaa1111bbbb2222c"])
    (home / "dfr-setup" / "dfr-clone.sh").write_text(script)
    done = shell_line(shell, tmp_path, home, run_command("clone", local=True).text, DEFAULTS)
    assert done.returncode == 2, done.stdout + done.stderr
    assert done.stdout.startswith("dry run: nothing changed (no terminal to ask in)\n"), done.stdout
    log = (home / "dfr-setup" / "clone.log").read_text()
    assert shown_values(log)[1:4] == [f"REPLICATOR_ROLE='{PWNED}'", "HOST_INSTANCE='`touch pwned`'",
                                      'HOST_GROUPS=\'"quote" sg-0aaa1111bbbb2222c\'']
    # dfr-fetch shows the script's lines as the file holds them, to read before it runs.
    (tmp_path / "host-out").write_text(script)
    done = shell_line(shell, tmp_path, home, fetch_command("clone").text)
    assert done.returncode == 0, done.stderr
    assert 'REPLICATOR_ROLE="${REPLICATOR_ROLE:-\\$(touch pwned)}"' in done.stdout.splitlines()
    assert pwned(tmp_path) == []


# ----------------------------------------------------------------------------- the host's values (IMDS)


@pytest.mark.parametrize("value", HOSTILE)
def test_the_host_s_values_in_the_clone_script_run_nothing(tmp_path: Path, value: str) -> None:
    """REPLICATOR_ROLE, HOST_INSTANCE and HOST_GROUPS: read on the host (IMDS), the arguments of
    render_clone."""
    try:
        script = setup_cmd.render_clone(clone_config(), SERVICE_CONFIG, role=value, instance_id=value,
                                        host_groups=[value])
    except ValueError:
        assert not_a_default(value)
        return
    names = ["REPLICATOR_ROLE", "HOST_INSTANCE", "HOST_GROUPS"]
    assert values_of(script, names, tmp_path / "values", "dfr-clone.sh") == dict.fromkeys(names, value)
    ran = run_script(script, tmp_path / "run")
    assert ran.code == 0, ran.out + ran.err
    assert pwned(tmp_path) == []
    assert any(c.startswith(f"iam put-role-policy --role-name {value} --policy-name {NAMES.target_policy} ")
               for c in ran.calls)
    assert any(f"--instance-ids {value} " in c for c in ran.calls if c.startswith("ssm send-command"))


@pytest.mark.parametrize("value", HOSTILE)
def test_the_host_s_values_in_the_setup_script_and_dfr_fetch_run_nothing(tmp_path: Path, value: str) -> None:
    """REPLICATOR_ROLE in the preparation script, and the host's id in the dfr-fetch it writes."""
    try:
        script = setup_cmd.render_cli(clone_config(), SERVICE_CONFIG, role=value, instance_id=value)
    except ValueError:
        assert not_a_default(value)
        return
    assert values_of(script, ["REPLICATOR_ROLE"], tmp_path / "values", "dfr-prepare.sh") == {"REPLICATOR_ROLE": value}
    ran = run_script(script.replace("sleep 20", "sleep 0"), tmp_path / "run", PREPARE, name="dfr-prepare.sh")
    assert ran.code == 0, ran.out + ran.err
    assert any(c.startswith(f"iam put-role-policy --role-name {value} --policy-name {NAMES.host_policy} ")
               for c in ran.calls)
    fetch = (tmp_path / "run" / "home" / "dfr-setup" / "dfr-fetch").read_text().splitlines()
    top = [line for line in fetch if line.startswith(("I=", "R="))]
    assert bash_holds(top, ["I", "R"], tmp_path / "fetch") == [value, "ap-northeast-2"]
    assert pwned(tmp_path) == []


@pytest.mark.parametrize("value", HOSTILE)
def test_the_stream_script_runs_nothing_of_the_host_s_role_or_the_run_line_s_values(tmp_path: Path,
                                                                                   value: str) -> None:
    """render_stream names the host's role in a comment only; CDC_ROLE and DELETE_FAILED have
    constant defaults, and a value given on the run line is only expanded, never run."""
    try:
        script = setup_forms.render_stream(clone_config(), SERVICE_CONFIG, role=value)
    except ValueError:
        assert "\n" in value
        return
    ran = run_in(script, tmp_path, [listed(), *CREATED], env={"CDC_ROLE": value}, name="dfr-stream.sh")
    assert ran.code == 0, ran.out + ran.err
    [create] = [c for c in ran.calls if c.startswith("dsql create-stream")]
    assert f"role/{value}" in create
    assert pwned(tmp_path) == []


# ----------------------------------------------------------------------------- the configuration


def config_with(**changes: Any) -> ReplicatorConfig:
    data: dict[str, Any] = {"source": {"cluster_id": CLUSTER, "kinesis_stream_arn": KINESIS, "database_role": "admin"},
                            "target": {"engine": "aurora-mysql", "host": HOST, "clone_of": "app",
                                       "credentials": {"secret_arn": "arn:aws:secretsmanager:ap-northeast-2:"
                                                                     "111122223333:secret:dfr-AbC123"}}}
    for key, value in changes.items():
        section, name = key.split("__")
        data[section][name] = value
    return ReplicatorConfig.model_validate(data)


@pytest.mark.parametrize("value", HOSTILE)
@pytest.mark.parametrize("key", ["source__cluster_id", "source__kinesis_stream_arn", "source__region",
                                 "target__clone_of", "target__host"])
def test_the_configuration_refuses_hostile_values_the_scripts_hold(key: str, value: str) -> None:
    """REGION, DSQL_CLUSTER, SOURCE_CLUSTER, FALLBACK_CLUSTER and the Kinesis stream come from the
    configuration, whose patterns hold no character a shell reads."""
    given = {"source__kinesis_stream_arn": f"arn:aws:kinesis:{value}:111122223333:stream/dfr-cdc",
             "target__host": f"{value}.cluster-abc.ap-northeast-2.rds.amazonaws.com"}.get(key, value)
    with pytest.raises(ValidationError):
        config_with(**{key: given})
    if key == "source__kinesis_stream_arn":
        with pytest.raises(ValidationError):
            config_with(source__kinesis_stream_arn=f"arn:aws:kinesis:ap-northeast-2:111122223333:stream/{value}")


@pytest.mark.parametrize("value", [*HOSTILE, "rds!x|y|w pwned", "x|e", "a b", "a&b", "a\\b"])
def test_a_hostile_secret_arn_is_refused_or_held_as_it_is(tmp_path: Path, value: str) -> None:
    """The configuration's secrets: refused by the configuration (F4), or quoted where the clone
    script holds them (CREDENTIALS_SECRET=...) and in its target policy as they are."""
    secret = f"arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:{value}"
    try:
        cfg = clone_config(credentials={"secret_arn": secret})
    except ValidationError:
        return
    # The clone script puts the ARN into sed's s|...|...| (its target policy): | or a space must
    # never get this far (F4), else sed reads flags or commands from it.
    assert not set(value) & set("|& \\\n"), value
    script = setup_cmd.render_clone(cfg, SERVICE_CONFIG, role="dfr-host", instance_id=INSTANCE,
                                    host_groups=["sg-0aaa1111bbbb2222c"])
    ran = run_script(script, tmp_path)
    assert ran.code == 0, ran.out + ran.err
    assert pwned(tmp_path) == []
    policy = json.loads(ran.file("dfr-target-policy.json"))
    assert policy["Statement"][0]["Resource"] == [secret]


@pytest.mark.parametrize("value", HOSTILE)
def test_a_configuration_path_a_shell_reads_is_refused(tmp_path: Path, value: str) -> None:
    """The path goes into commands (put dfr-fetch-<stem>, ./dfr-run clone-<stem>), the host's command
    through Session Manager, comments and messages: refused unless plain, on the host (off it, see
    test_script_answers)."""
    path = f"/etc/dsql-fallback-replicator/re{value}.yaml"
    for render in (lambda: setup_forms.render_stream(clone_config(), path, role="dfr-host", instance_id=INSTANCE),
                   lambda: setup_forms.render_teardown(clone_config(), path, record=record()),
                   lambda: setup_cmd.render_clone(clone_config(), path, role="dfr-host", instance_id=INSTANCE),
                   lambda: setup_cmd.render_cli(clone_config(), path, role="dfr-host", instance_id=INSTANCE),
                   lambda: setup_cmd.fetch_script(INSTANCE, "ap-northeast-2", path)):
        with pytest.raises(ReplicatorError) as caught:
            render()
        assert caught.value.exit_code == ExitCode.CONFIG_ERROR and "cannot go into" in caught.value.what
    # Away from the host the path is only named in the first comment.
    try:
        script = setup_cmd.render_clone(clone_config(), path)
    except ValueError:
        assert "\n" in value
        return
    assert values_of(script, ["REGION"], tmp_path, "dfr-clone.sh", env={"REPLICATOR_ROLE": "dfr-host"}) == {
        "REGION": "ap-northeast-2"}


# ----------------------------------------------------------------------------- teardown.json


FIELDS = ("region", "cdc_stream_id", "role", "instance_id", "clone", "original", "kinesis_stream_arn")


@pytest.mark.parametrize("value", [*HOSTILE, *NON_ASCII])
@pytest.mark.parametrize("key", FIELDS)
def test_a_record_with_a_hostile_field_is_not_one_this_version_wrote(tmp_path: Path, key: str, value: str) -> None:
    document = teardown_cmd.record_json(record())
    document[key] = value
    with pytest.raises(ValueError, match=key):
        teardown_cmd.from_json(document)
    (tmp_path / TEARDOWN_RECORD).write_text(json.dumps(document))
    with pytest.raises(ReplicatorError, match="is not one this version wrote"):
        teardown_cmd.read_record(tmp_path)


@pytest.mark.parametrize("by", ["line\nbreak", "esc\x1b[2J", "tab\there", "", "x" * 65, "nul\x00", *NON_ASCII])
def test_who_ran_it_is_printable_and_short(by: str) -> None:
    document = {**teardown_cmd.record_json(record()), "by": by}
    with pytest.raises(ValueError, match="by"):
        teardown_cmd.from_json(document)


def test_a_record_of_every_shape_this_version_writes_reads_back() -> None:
    for written in (record(), record(clone=None, original=None, cdc_stream_id=None, instance_id=None, role=None),
                    record(by=PWNED), record(by="x" * 64),
                    record(region="us-gov-west-1", kinesis_stream_arn="arn:aws-us-gov:kinesis:us-gov-west-1:"
                           "111122223333:stream/dfr-cdc"),
                    record(instance_id="i-0123abcd", role="a+=,.@_-Z9", original="App-1")):
        assert teardown_cmd.from_json(json.loads(json.dumps(teardown_cmd.record_json(written)))) == written


# The teardown script's values, and what the record gives each.
VALUES = ("REGION", "CDC_STREAM", "REPLICATOR_ROLE", "CLONE", "ORIGINAL")


@pytest.mark.parametrize("value", HOSTILE)
@pytest.mark.parametrize("key", ("region", "cdc_stream_id", "role", "instance_id", "clone", "original", "by"))
def test_a_record_that_got_past_from_json_still_runs_nothing(tmp_path: Path, key: str, value: str) -> None:
    """Defense in depth: a TeardownRecord made without from_json. Its fields are refused where the
    script cannot hold them, else held byte for byte; the whole teardown (TEARDOWN=yes, the clone
    deleted) runs nothing of them. The Region, the clone and the original are the configuration's
    or the record is refused first (review 2 of F2)."""
    given = record(delete_clone=True, **{key: value})
    try:
        script = setup_forms.render_teardown(clone_config(), SERVICE_CONFIG, record=given)
    except ReplicatorError as err:
        assert key in ("region", "clone", "original") and err.what == "the teardown record does not match the configuration"
        return
    except ValueError:
        assert (key in ("cdc_stream_id", "role") and not_a_default(value)) or "\n" in value
        return
    held = values_of(script, VALUES, tmp_path / "values", "dfr-teardown.sh")
    assert held == {"REGION": given.region, "CDC_STREAM": given.cdc_stream_id, "REPLICATOR_ROLE": given.role,
                    "CLONE": given.clone, "ORIGINAL": given.original}
    # As dfr-run 6 runs it (DFR_TOOLS=6), whose end names the host it was fetched from (G11-09).
    ran = run_in(script, tmp_path / "run", ACCOUNT, env={"TEARDOWN": "yes", "DFR_TOOLS": "6"})
    assert ran.code == 0, ran.out + ran.err
    assert pwned(tmp_path) == []
    out = flat(ran.out)
    shown = {"by": f"by {value} this shell's AWS account:", "instance_id": f"left the host {value} (running)"}
    if key in shown:
        assert shown[key] in out, out


# ----------------------------------------------------------------------------- the recorded CDC stream


def identity_db(stream: Optional[str]) -> Any:
    row = (CLUSTER, stream, KINESIS, datetime(2026, 12, 1, tzinfo=timezone.utc), "aurora-mysql")
    return SimpleNamespace(fetchone=lambda sql, *args: row, dialect=SimpleNamespace(meta=lambda name: name))


@pytest.mark.parametrize("stream", [*HOSTILE, "str-abc123", "", None, STREAM.upper(), STREAM + "0"])
def test_a_recorded_cdc_stream_id_that_is_not_a_dsql_one_is_refused(stream: Optional[str]) -> None:
    with pytest.raises(ConfigError) as caught:
        stream_identity.read_identity(identity_db(stream))
    err = caught.value
    assert err.exit_code == ExitCode.CONFIG_ERROR and "not a DSQL stream" in err.what
    assert err.commands == stream_identity.OTHER_SETUP_COMMANDS
    identity = stream_identity.read_identity(identity_db(STREAM))
    assert identity is not None and identity.cdc_stream_id == STREAM


@pytest.mark.parametrize("stream", HOSTILE)
def test_a_hostile_stream_id_never_reaches_the_teardown_record(tmp_path: Path, stream: str,
                                                               monkeypatch: pytest.MonkeyPatch) -> None:
    """read_facts: the identity refused, the stream is not known. The facts the child prints and
    the ones an interrupted host part kept: refused."""
    from dsql_fallback_replicator.meta import lease, resync_run, schema
    from dsql_fallback_replicator.target import triggers

    db = SimpleNamespace(rollback=lambda: None, close=lambda: None, fetchone=identity_db(stream).fetchone,
                         dialect=SimpleNamespace(meta=lambda name: name, is_mysql=True))
    monkeypatch.setattr(schema, "schema_version", lambda d: 5)
    monkeypatch.setattr(lease, "read_state", lambda d: SimpleNamespace(frozen_at=None))
    monkeypatch.setattr(resync_run, "state", lambda d, now, unit_active: None)
    # The facts child counts the saved triggers in clone mode too (re-test P-27): none saved here.
    monkeypatch.setattr(triggers, "saved", lambda d, pending_only=False: [])
    services = SimpleNamespace(open_target=lambda cfg, admin: db)
    facts = teardown_cmd.read_facts(clone_config(), services, now=datetime.now(timezone.utc), unit_active=None)
    assert facts == HostFacts(meta=True)
    document = {**teardown_cmd.facts_json(HostFacts(meta=True)), "cdc_stream_id": stream}
    with pytest.raises(ValueError, match="cdc_stream_id"):
        teardown_cmd.facts_from_json(document)
    child = SimpleNamespace(returncode=0, stdout=json.dumps(document), stderr="")
    with pytest.raises(ReplicatorError, match="its facts are not the ones this version reads"):
        teardown_cmd._gather(SERVICE_CONFIG, runner=lambda *a, **k: child, environ={}, saved=None)
    (tmp_path / teardown_cmd.TEARDOWN_FACTS).write_text(json.dumps(document))
    with pytest.raises(ReplicatorError, match="cannot be read"):
        teardown_cmd._saved_facts(tmp_path, str(tmp_path / "config.yaml"))


def test_the_host_part_writes_a_record_it_reads_back(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Who ran it with a control character, a role IMDS gave that IAM would not (not ASCII), an id
    longer than EC2's: the record holds what the AWS part's script can, and reads back."""
    from .test_teardown import Host

    monkeypatch.setattr(teardown_cmd, "_load", lambda path, environ: clone_config())
    state = tmp_path / "state"
    state.mkdir()
    monkeypatch.chdir(tmp_path)
    host = Host(facts=HostFacts(meta=True, cdc_stream_id=STREAM))
    code = teardown_cmd.run_teardown(
        config_path=SERVICE_CONFIG, yes=True, delete_clone=False, out=io.StringIO(), err=io.StringIO(),
        stdin=io.StringIO(""), runner=host, read_unit=host.unit, euid=lambda: 0,
        environ={"DFR_STATE_DIR": "state", "SUDO_USER": "kim\x1b[2J" + "x" * 80}, clock=lambda: datetime.now(
            timezone.utc), instance_id=lambda: "i-" + "a" * 32, role=lambda: "rôle", interactive=False)
    assert code == 0
    written = teardown_cmd.read_record(state)
    assert written is not None
    assert written.by == ("kim?[2J" + "x" * 80)[:64] and written.role is None and written.instance_id is None
    assert written.cdc_stream_id == STREAM and written.clone == "app-fallback"


@pytest.mark.parametrize("region", ["ap-northeast-٢", "ap-northeast-２"])
def test_a_region_s_digits_are_ascii(region: str) -> None:
    with pytest.raises(ValueError, match="region"):
        teardown_cmd.from_json({**teardown_cmd.record_json(record()), "region": region})


# ----------------------------------------------------------------------------- batch F (F-11 of its review)


@pytest.mark.parametrize("value", HOSTILE)
@pytest.mark.parametrize("which", ["role", "instance_id", "host_groups"])
def test_the_host_s_values_in_the_access_script_run_nothing(tmp_path: Path, which: str, value: str) -> None:
    """The access script's REPLICATOR_ROLE, HOST_INSTANCE and HOST_GROUPS, read on the host (IMDS),
    each hostile in turn: refused where the script cannot hold it, else held byte for byte, and a
    run of it (a group named) runs nothing of it."""
    from dsql_fallback_replicator.cli import setup_access

    from . import test_existing_access as access

    given: dict[str, Any] = {"role": "dfr-host-role", "instance_id": INSTANCE, "host_groups": [access.HOST_GROUP]}
    given[which] = [value] if which == "host_groups" else value
    try:
        script = setup_access.render_access(access._config(), SERVICE_CONFIG, record=None, now=access.NOW, **given)
    except ValueError:
        assert not_a_default(value)
        return
    name = {"role": "REPLICATOR_ROLE", "instance_id": "HOST_INSTANCE", "host_groups": "HOST_GROUPS"}[which]
    assert values_of(script, [name], tmp_path / "values", "dfr-access.sh") == {name: value}
    access._run(tmp_path / "run", script, access.account(), {"INGRESS_GROUP": access.DB_GROUP})
    assert pwned(tmp_path) == []


@pytest.mark.parametrize("value", HOSTILE)
@pytest.mark.parametrize("name", ["INGRESS_GROUP", "SHARED_GROUP", "MASTER_SECRET"])
def test_the_access_script_s_run_line_values_run_nothing_and_change_nothing(tmp_path: Path, name: str,
                                                                            value: str) -> None:
    """What a person gives the access script on the run line is checked before any call: a hostile
    one stops it, nothing run of it and nothing changed in AWS."""
    from . import test_existing_access as access

    ran = access._run(tmp_path, access._script(), access.account(), {name: value})
    assert ran.code != 0 and pwned(tmp_path) == []
    assert access._writes(ran) == [] and not any("describe-db" in call for call in ran.calls), ran.calls


@pytest.mark.parametrize("value", [*HOSTILE, *NON_ASCII])
@pytest.mark.parametrize("key", ["database", "ingress_rule", "ingress_group", "source_group"])
def test_the_access_record_refuses_a_hostile_value(key: str, value: str) -> None:
    """The access record (config.d/50-access.yaml) feeds the access script's RECORDED_* values and
    the teardown record: its model refuses what is no identifier."""
    from dsql_fallback_replicator.config.model import AccessRecord

    values: dict[str, Any] = {"database": "reporting-db", "reached": True, "ingress_rule": "sgr-0123456789abcdef0",
                              "ingress_group": "sg-0aaa1111bbbb2222c", "source_group": "sg-0ccc3333dddd4444e",
                              "port": 3306, key: value}
    with pytest.raises(ValidationError):
        AccessRecord(**values)


@pytest.mark.parametrize("value", [*HOSTILE, *NON_ASCII])
@pytest.mark.parametrize("key", ["existing", "access_rule", "access_group", "access_source"])
def test_an_existing_mode_record_with_a_hostile_field_is_not_one_this_version_wrote(key: str, value: str) -> None:
    from .test_teardown_existing import existing_record

    document = {**teardown_cmd.record_json(existing_record()), key: value}
    with pytest.raises(ValueError, match=key):
        teardown_cmd.from_json(document)


@pytest.mark.parametrize("value", HOSTILE)
@pytest.mark.parametrize("key", ["existing", "access_rule", "access_group", "access_source", "role", "cdc_stream_id"])
def test_an_existing_mode_record_that_got_past_from_json_still_runs_nothing(tmp_path: Path, key: str,
                                                                            value: str) -> None:
    """Defense in depth, as for the clone's record: an existing-mode TeardownRecord made without
    from_json. Refused where the script cannot hold it or it is not the configuration's database,
    else the whole AWS part (TEARDOWN=yes) runs nothing of it."""
    from . import test_teardown_existing as existing

    given = existing.existing_record(**{key: value})
    try:
        script = setup_forms.render_teardown(existing.existing_config(), SERVICE_CONFIG, record=given)
    except ReplicatorError as err:
        assert key == "existing" and err.what == "the teardown record does not match the configuration"
        return
    except ValueError:
        assert key in ("role", "cdc_stream_id") and (not_a_default(value) or "\n" in value)
        return
    run_in(script, tmp_path / "run", [existing.rule_is(existing.facts()), *existing.EXISTING_ACCOUNT],
           env={"TEARDOWN": "yes"})
    assert pwned(tmp_path) == []
