# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``dfr configure``: the configuration from a few questions (D109), the steps it ends with, and
the admin shell's commands to get the setup script from the host; with a configuration installed,
one dfr config set command instead of a file (D23)."""

from __future__ import annotations

import copy
import io
import os
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

import pytest
import yaml

from dsql_fallback_replicator.cli import configure_cmd
from dsql_fallback_replicator.cli.output import copy_marker
from dsql_fallback_replicator.config.layers import load_layers
from dsql_fallback_replicator.config.model import ReplicatorConfig
from dsql_fallback_replicator.errors import ConfigError
from dsql_fallback_replicator.host import instance_place, instance_role
from dsql_fallback_replicator.host_state import AWS_BLOCK_NOTE
from dsql_fallback_replicator.runnable import Command, admin_shell_setup

from .runnable_checks import problems

KINESIS = "arn:aws:kinesis:ap-northeast-2:111122223333:stream/dfr-cdc"
CLUSTER = "exampleclusterid0123456789"


# --------------------------------------------------------------------------- configure


ANSWERS = {
    "Target engine": "aurora-mysql",
    "AWS Region": "",                         # the defaults from the instance metadata
    "AWS account id": "",
    "Aurora DSQL cluster id": CLUSTER,
    "Kinesis stream": "",
    "Where does the replicator write": "",    # 1, the default: a clone (batch F)
    "Writer endpoint of the original": "app.cluster-c1a2b3c4d5e6.ap-northeast-2.rds.amazonaws.com",
    "Name for the clone": "",
    "Where should the replicator read": "",
    "ARN of the original cluster's admin user secret":
        "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:rds!cluster-1a2b-AbC123",
    "DSQL schemas": "ecommerce",
    "SNS topic": "",
}
TOPIC = "arn:aws:sns:ap-northeast-2:111122223333:dfr-alerts"


def scripted(answers: dict[str, str], asked: Optional[list[str]] = None) -> Any:
    def ask(prompt: str, default: Optional[str], check: Any) -> str:
        key = next(k for k in answers if prompt.startswith(k))
        answer = answers[key] or (default or "")
        assert check(answer) is None, (prompt, answer, check(answer))
        if asked is not None:
            asked.append(prompt)
        return answer
    return ask


def test_configure_writes_a_valid_file_from_a_few_answers() -> None:
    """The guide's step had a printf block with six <...> values; the Region, the account, the
    clone's endpoint and the CDC stream id are known or found."""
    data = configure_cmd.interview(scripted(ANSWERS), ("ap-northeast-2", "111122223333"))
    cfg = ReplicatorConfig.model_validate(data)
    assert cfg.source.kinesis_stream_arn == KINESIS and cfg.source.cdc_stream_id is None
    assert cfg.source.database_role == "admin"
    assert cfg.target.host == "app-fallback.cluster-c1a2b3c4d5e6.ap-northeast-2.rds.amazonaws.com"
    assert cfg.target.clone_of == "app" and cfg.target.admin_credentials is None
    assert cfg.mapping.include_schemas == ["ecommerce"] and cfg.policy.fractional_seconds == "round"
    assert "observability" not in data and cfg.observability.sns_topic_arn is None
    text = configure_cmd.render(data, now=datetime(2026, 11, 30, 9, 0, tzinfo=timezone.utc))
    assert text.startswith("# dsql-fallback-replicator ") and "2026-11-30 09:00 UTC" in text
    assert yaml.safe_load(text) == data


def test_configure_on_postgresql_with_the_env_file_asks_for_the_database_and_the_user() -> None:
    answers = {**ANSWERS, "Target engine": "aurora-postgresql", "Where should the replicator read": "2",
               "Admin user name": "", "Name of the variable": "", "PostgreSQL database": "app", "DSQL schemas": ""}
    del answers["ARN of the original cluster's admin user secret"]
    data = configure_cmd.interview(scripted(answers), ("ap-northeast-2", "111122223333"))
    assert data["target"]["database"] == "app"
    assert data["target"]["credentials"] == {"username": "postgres", "password_env": "DFR_TARGET_PASSWORD"}
    assert "mapping" not in data and "policy" not in data


def test_configure_asks_again_until_an_answer_fits() -> None:
    stdin = io.StringIO("aurora-sql\naurora-mysql\n")
    stderr = io.StringIO()
    ask = configure_cmd.terminal_ask(stdin, stderr)
    assert ask("Target engine", None, lambda a: None if a in ("aurora-mysql",) else "one of aurora-mysql") \
        == "aurora-mysql"
    assert "  expected one of aurora-mysql" in stderr.getvalue()
    with pytest.raises(ConfigError, match="the input ended before the last answer"):
        ask("Again", None, lambda a: None)


def test_the_input_s_end_is_line_1_under_the_question_with_a_tagged_next() -> None:
    """Retest P14: at Ctrl-D the terminal echoes no newline, so the error went on the question's
    line, with ``next: run it again in a terminal`` untagged and no command, and the why off the
    screen. Now: a line of its own that says nothing was written, then [host] and the command."""
    from dsql_fallback_replicator.cli.output import format_error

    stderr = io.StringIO()
    again = Command("dfr --config /tmp/rehearsal.yaml configure")
    with pytest.raises(ConfigError) as raised:
        configure_cmd.terminal_ask(io.StringIO(""), stderr, again)("Again", None, lambda a: None)
    assert stderr.getvalue() == "Again: \n"
    assert format_error(raised.value) == ("error: the input ended before the last answer; nothing was written\n"
                                          "\n"
                                          "next: [host] run it again:\n"
                                          "    dfr --config /tmp/rehearsal.yaml configure")
    # Without its command (a caller's own), dfr configure.
    with pytest.raises(ConfigError) as raised:
        configure_cmd.terminal_ask(io.StringIO(""), io.StringIO())("Again", None, lambda a: None)
    assert format_error(raised.value).endswith("next: [host] run it again:\n    dfr configure")


@pytest.mark.parametrize(("answer", "hint"), [
    ("arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:x-AbC123", "the ARN comes next"),
    ("/etc/dsql-fallback-replicator/env", "not a path"),
    ("secret", "1 or 2"),
])
def test_the_password_source_question_takes_only_1_or_2_and_says_what_comes_next(answer: str, hint: str) -> None:
    problem = configure_cmd._password_source(answer)
    assert problem is not None and hint in problem
    assert configure_cmd._password_source("1") is None and configure_cmd._password_source("2") is None


def test_a_secret_arn_cut_when_pasted_is_asked_again() -> None:
    whole = "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:mysql-dsql-migrator/cdc/source-pg-AbCdEf"
    assert configure_cmd._secret_arn(whole) is None
    assert "broken over two lines" in (configure_cmd._secret_arn(whole[:-9]) or "")
    assert "arn:aws:secretsmanager" in (configure_cmd._secret_arn("g-AbCdEf") or "")


# G03-configure-refused-answer: the live test's secret, whose ARN ran to 95 columns in its brackets.
LIVE_SECRET = "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:dsql-migrator/source-seoul-AbCdEf"
LIVE_ENDPOINT = "source-seoul-auroramysql.cluster-example0hash.ap-northeast-2.rds.amazonaws.com"
SECRET_PROMPT = "ARN of the original cluster's admin user secret"


def test_a_long_default_is_shortened_in_its_brackets_and_enter_keeps_the_whole_value() -> None:
    """The 2026-12-18 redesign: a default too long for its line is shown cut at the front (…),
    never twice; Enter still takes the whole one, and a copy of the cut form is refused."""
    question = configure_cmd._question(SECRET_PROMPT, LIVE_SECRET)
    assert question == f"{SECRET_PROMPT}\n[…:secret:dsql-migrator/source-seoul-AbCdEf]: "
    assert all(len(line) <= 76 for line in question.split("\n"))
    assert configure_cmd.terminal_ask(Terminal("\n"), io.StringIO())(
        SECRET_PROMPT, LIVE_SECRET, configure_cmd._secret_arn) == LIVE_SECRET
    assert configure_cmd._secret_arn("…:secret:dsql-migrator/source-seoul-AbCdEf") == \
        "the whole ARN: Enter keeps the one in [brackets]"
    # A short default is shown whole.
    assert configure_cmd._question("AWS Region", "ap-northeast-2") == "AWS Region [ap-northeast-2]: "


def test_an_endpoint_at_the_secret_question_is_refused_and_asked_again() -> None:
    """G03-configure-refused-answer: the endpoint pasted at the ARN question (the live test), one
    expected line saying what it is, and the question again (the terminal echoed the answer)."""
    from dsql_fallback_replicator import activity

    err = Terminal()
    assert configure_cmd.terminal_ask(Terminal(f"{LIVE_ENDPOINT}\n\n"), err)(
        SECRET_PROMPT, LIVE_SECRET, configure_cmd._secret_arn) == LIVE_SECRET
    question = configure_cmd._question(SECRET_PROMPT, LIVE_SECRET)
    assert err.getvalue() == (question
                              + "  expected a secret's ARN, arn:aws:secretsmanager:…, not an endpoint\n"
                              + question)
    # The record keeps the accepted answer as typed, Enter as "(Enter)"; the refused one is not kept.
    kept: list[str] = []
    tee = activity.Tee(Terminal(), kept)
    configure_cmd.terminal_ask(Terminal(f"{LIVE_ENDPOINT}\napp\n"), tee)("Answer", None, lambda a: None)
    configure_cmd.terminal_ask(Terminal(f"{LIVE_ENDPOINT}\n\n"), tee)(
        SECRET_PROMPT, LIVE_SECRET, configure_cmd._secret_arn)
    record = "".join(kept)
    # An answer that would pass the record's width (70 cells, under the log's prefix) after its
    # question's last line is alone on the next line, at indent 2.
    assert record.startswith(f"Answer: \n  {LIVE_ENDPOINT}\n{question}\n  expected a secret's ARN")
    assert record.endswith(f"{question}(Enter)\n")
    assert record.count(LIVE_ENDPOINT) == 1


def test_the_env_variable_question_wants_a_name() -> None:
    assert configure_cmd._env_variable("DFR_TARGET_PASSWORD") is None
    assert "the file is always /etc/dsql-fallback-replicator/env" in (
        configure_cmd._env_variable("/etc/dsql-fallback-replicator/env") or "")


def test_the_admin_shell_gets_the_preparation_script_from_the_host_through_session_manager() -> None:
    """Printing the script on the host and carrying the file to the admin shell was three moves;
    the admin shell now runs setup on the host itself and saves its output: dfr setup --packed,
    unpacked and saved as dfr-prepare.sh (the 2026-12-07 name; packed since benchmark rank 15)."""
    from dsql_fallback_replicator.runnable import ADMIN_SHELL_RUN, admin_shell_setup

    lines = admin_shell_setup("i-0123456789abcdef0", "ap-northeast-2")
    assert "I=i-0123456789abcdef0 R=ap-northeast-2 W=" in lines
    assert "  --parameters 'commands=[\"/usr/local/bin/dfr setup --packed\"]' \\" in lines
    assert "> dfr-prepare.sh" in "\n".join(lines)
    # The last if runs only a script that came whole (unpacked whole, or nothing saved): it writes
    # dfr-fetch and dfr-run, then runs the copy through dfr-run, which shows and asks (S24); else
    # it says so, status 1 (the block stops at its first failure, the 2026-12-07 hands-on test).
    assert lines[-3:] == ["if grep -qs 'dfr-end$' dfr-prepare.sh; then",
                          "  DFR_TOOLS_ONLY=yes bash dfr-prepare.sh && ./dfr-run prepare --local",
                          'else echo "${W:-stopped: no whole script came from the host}"; false; fi']
    assert max(len(line) for line in lines) <= 72            # pasted from a terminal or a guide
    assert "I=<instance-id> R=<region> W=" in admin_shell_setup(None, None)
    # It runs only a whole script, and keeps the script's exit status through tee.
    assert ADMIN_SHELL_RUN == ("grep -q 'dfr-end$' dfr-prepare.sh && (set -o pipefail; AWS_DEFAULT_OUTPUT=json "
                               "bash dfr-prepare.sh 2>&1 | tee prepare.log)")
    # The cut over day's block (dfr setup clone on the host's terminal) writes the tools from the
    # preparation, then ./dfr-run clone gets the clone's script, shows it and asks (batch C,
    # benchmark rank 7 (b)): an empty machine has dfr-run before it runs it.
    from dsql_fallback_replicator.runnable import admin_shell_run
    clone = admin_shell_setup("i-0123456789abcdef0", "ap-northeast-2", "clone")
    assert "  --parameters 'commands=[\"/usr/local/bin/dfr setup tools --packed\"]' \\" in clone
    assert "printf '%s\\n' \"$S\" > dfr-prepare.sh" in "\n".join(clone)
    assert clone[-2] == "  DFR_TOOLS_ONLY=yes bash dfr-prepare.sh && ./dfr-run clone"
    assert max(len(line) for line in clone) <= 72
    assert admin_shell_run("clone") == ("grep -q 'dfr-end$' dfr-clone.sh && (set -o pipefail; AWS_DEFAULT_OUTPUT=json "
                                        "bash dfr-clone.sh 2>&1 | tee clone.log)")


@pytest.mark.parametrize(("into", "hinted"), [("file", True), ("devnull", False)])
def test_setup_into_a_file_on_the_host_shows_the_admin_shell_commands(
        monkeypatch: Any, tmp_path: Path, capsys: Any, into: str, hinted: bool) -> None:
    from dsql_fallback_replicator.cli import commands

    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")
    target = tmp_path / "dfr-prepare.sh" if into == "file" else Path(os.devnull)
    with open(target, "w") as out:
        assert commands._into_a_file(out) is hinted
    assert commands._into_a_file(io.StringIO()) is False
    from types import SimpleNamespace
    cfg = SimpleNamespace(source=SimpleNamespace(
        kinesis_stream_arn="arn:aws:kinesis:ap-northeast-2:111122223333:stream/dfr-cdc"))
    commands._admin_shell_hint(cfg, "prepare", "/etc/dsql-fallback-replicator/config.yaml")
    hint = capsys.readouterr().err
    assert "admin shell" in hint
    assert "    I=<instance-id> R=ap-northeast-2" in hint
    assert "\n      DFR_TOOLS_ONLY=yes bash dfr-prepare.sh && ./dfr-run prepare --local\n" in hint
    # Printed from a rehearsal's configuration: the commands print that one's script, as the
    # service user (the dfr wrapper always takes the service's file), under a name of its own.
    commands._admin_shell_hint(cfg, "clone", "/etc/dsql-fallback-replicator/rehearsal.yaml")
    hint = capsys.readouterr().err
    # At the commands' indent while its longest line stays within 76 columns, else at column 0 (H15).
    assert re.search(r"\n(    )?B=/opt/dsql-fallback-replicator/bin/dsql-fallback-replicator\n", hint)
    assert re.search(r"\n(    )?F=/etc/dsql-fallback-replicator/rehearsal.yaml\n", hint)
    assert '  --parameters "commands=[\\"sudo -u dfr $B $F setup tools --packed\\"]" \\\n' in hint
    # Its last if writes the tools, then dfr-run gets a fresh copy, shows it and asks (S24; batch
    # C), wrapped within 76 columns; the note says the block writes the tools first.
    joined = " ".join(hint.replace(" \\\n", " ").split())
    assert "> dfr-prepare-rehearsal.sh" in hint and "./dfr-run clone-rehearsal" in joined
    assert "--local" not in joined
    assert "the block writes the tools, then gets it (no file to copy):" in joined
    assert max(len(line) for line in hint.splitlines()[2:]) <= 76



def test_the_sns_question_is_for_run_s_notices_and_takes_an_arn_or_none() -> None:
    """D48: no alarms; the optional topic is where run's notices go (OP15), said as what the
    operator hears about (the 2026-12-07 output review, finding CONF-4)."""
    asked: list[str] = []
    data = configure_cmd.interview(scripted({**ANSWERS, "SNS topic": TOPIC}, asked), ("ap-northeast-2", "111122223333"))
    assert data["observability"] == {"sns_topic_arn": TOPIC}
    # The 2026-12-18 redesign: one line, the ARN asked for by name; what the alerts are is the
    # getting started guide's to say.
    assert asked[-1] == "SNS topic ARN for alerts (empty: no alerts)"
    assert "alarm" not in asked[-1].lower()
    assert configure_cmd._sns_topic("") is None and configure_cmd._sns_topic("none") is None
    assert configure_cmd._sns_topic(TOPIC) is None and configure_cmd._sns_topic(TOPIC + ".fifo") is None
    assert "arn:aws:sns:<region>" in (configure_cmd._sns_topic("dfr-alerts") or "")
    data = configure_cmd.interview(scripted({**ANSWERS, "SNS topic": "none"}), ("ap-northeast-2", "111122223333"))
    assert "observability" not in data


def test_the_file_has_no_command_between_backticks() -> None:
    text = configure_cmd.render(configure_cmd.interview(scripted(ANSWERS), ("ap-northeast-2", "111122223333")))
    assert "`" not in text
    assert "# Every other setting has its default: dfr configure --example prints them all, explained." in text


SOURCE = "/home/ssm-user/config.yaml"


def test_the_older_form_ends_with_one_next_the_check_and_the_install() -> None:
    """The older form (the file went to stdout): line 1 says it is written, not installed yet (the
    commands name the file, so line 1 does not); one next:, the block that checks it and installs
    it on this host (conventions §3: one next step). Once it is installed, bare dfr gives the AWS
    step, and dfr check and dfr start name a password still to set: no other step, no optional
    tool (G03-configure-end-no-mysql-client)."""
    text = configure_cmd.next_steps(source=SOURCE)
    lines = text.splitlines()
    assert lines == [
        "done: the configuration is written, not installed yet",
        "",
        "next: [host] check it, then install it:",
        copy_marker(3, indent=2),
        "    dfr config --file /home/ssm-user/config.yaml",
        "    sudo install -b -m 0640 -o root -g dfr /home/ssm-user/config.yaml \\",
        "      /etc/dsql-fallback-replicator/config.yaml",
        copy_marker(None, indent=2),
    ]
    assert all(len(line) <= 76 for line in lines)
    assert SOURCE not in lines[0]
    assert "dnf" not in text and "mysql" not in text and "password" not in text and "admin shell" not in text
    assert "  1. " not in text and "note:" not in text
    assert problems([Command(lines[4].strip())]) == []


class Terminal(io.StringIO):
    def isatty(self) -> bool:
        return True


def test_the_older_form_writes_the_file_into_stdout_and_names_it_by_its_absolute_path(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """S16: dfr configure > config.yaml still prints the file (OP11: named by /proc/self/fd/1);
    its end on stderr is next_steps' (no note line); nothing is installed."""
    target = tmp_path / "config.yaml"
    real = os.readlink
    monkeypatch.setattr(os, "readlink", lambda p: str(target) if str(p).startswith("/proc/self/fd/") else real(p))
    # engine, region, account, cluster, stream, the choice (1), original, clone, database, password source,
    # user, variable, schemas, SNS topic
    answers = ("aurora-postgresql\n\n\n" + CLUSTER + "\n\n\napp.cluster-c1a2b3c4d5e6.ap-northeast-2.rds.amazonaws.com\n"
               "\n\n2\n\n\n\n" + TOPIC + "\n")
    stderr = io.StringIO()
    service = configure_cmd.ConfigTarget(tmp_path / "etc" / "config.yaml")
    with open(target, "w") as out:
        assert configure_cmd.run_configure(out, stdin=Terminal(answers), err=stderr,
                                           place=("ap-northeast-2", "111122223333"),
                                           instance_id="i-0123456789abcdef0", target=service, environ={}) == 0
    data = yaml.safe_load(target.read_text())
    assert data["observability"] == {"sns_topic_arn": TOPIC}
    assert data["target"]["credentials"] == {"username": "postgres", "password_env": "DFR_TARGET_PASSWORD"}
    after = stderr.getvalue().split(configure_cmd.INTRO_NEW + "\n", 1)[1]
    # One blank line after the last answer (re-test Q-21): the terminal echoes the answer's Enter.
    assert after.endswith(": \n" + configure_cmd.next_steps(source=str(target)))
    assert "note:" not in after
    assert not service.path.exists()


def test_the_older_form_s_steps_take_stderr_s_own_color_decision(tmp_path: Path,
                                                                 monkeypatch: pytest.MonkeyPatch) -> None:
    """F3 of the review of 2026-12-08: the end goes to stderr, whose color decision (err_color) is
    not stdout's (the file): on a terminal, the lead and the label painted, bold commands, dim
    markers; the file has no escape, and without the colors the end is the plain one."""
    from dsql_fallback_replicator.cli.output import plain

    target = tmp_path / "config.yaml"
    real = os.readlink
    monkeypatch.setattr(os, "readlink", lambda p: str(target) if str(p).startswith("/proc/self/fd/") else real(p))
    answers = ("aurora-postgresql\n\n\n" + CLUSTER + "\n\n\napp.cluster-c1a2b3c4d5e6.ap-northeast-2.rds.amazonaws.com\n"
               "\n\n2\n\n\n\n" + TOPIC + "\n")
    stderr = Terminal()
    service = configure_cmd.ConfigTarget(tmp_path / "etc" / "config.yaml")
    with open(target, "w") as out:
        assert configure_cmd.run_configure(out, stdin=Terminal(answers), err=stderr,
                                           place=("ap-northeast-2", "111122223333"),
                                           instance_id="i-0123456789abcdef0", target=service, environ={},
                                           err_color=True) == 0
    assert "\x1b" not in target.read_text()
    # After the last question and its blank line (the terminal echoes the answer's Enter).
    steps = stderr.getvalue().rsplit(": \n", 1)[1]
    assert steps.startswith("\x1b[") and steps.split("\n", 1)[0].endswith(
        "the configuration is written, not installed yet")
    assert "\n    \x1b[1mdfr config --file " in steps            # each command line bold, after its indent
    assert re.search(r"\n  \x1b\[2m-- copy from here: \d+ lines -+\x1b\[0m\n", steps)
    assert plain(steps) == configure_cmd.next_steps(source=str(target))


def test_where_stdout_cannot_be_told_the_file_is_the_operator_s_home_config() -> None:
    import pwd

    me = pwd.getpwuid(os.getuid())
    assert configure_cmd.written_to(io.StringIO(), {"SUDO_USER": me.pw_name}) == f"{me.pw_dir}/config.yaml"
    assert configure_cmd.written_to(io.StringIO(), {}) == str(Path.home() / "config.yaml")
    assert configure_cmd.written_to(io.StringIO(), {"SUDO_USER": "no-such-user-here"}) == \
        str(Path.home() / "config.yaml")


def _every_prompt() -> list[str]:
    """Every question configure's interview asks (re-test Q-18): a clone and a database that exists
    now (asked, or given with --target-host; an identifier of 63 characters, the most there is),
    both engines, every password source, both baselines; and the SNS question with a topic installed."""
    prompts: list[str] = []
    endpoint = f"a{'b' * 62}.cluster-c1a2b3c4d5e6.ap-northeast-2.rds.amazonaws.com"
    secret = "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:dfr-target-AbC123"
    common = {**ANSWERS, "ARN of the original cluster's admin user secret": secret, "Admin user name": "",
              "Name of the variable": "", "PostgreSQL database": "app", "Writer endpoint of that database": endpoint,
              "ARN of the secret of a dedicated account": secret, "User name of the account": "dfr_replicator",
              "Time of the cut over": "2026-11-20T09:00:00Z"}
    for engine in ("aurora-mysql", "aurora-postgresql"):
        for source in ("1", "2"):
            configure_cmd.interview(scripted({**common, "Target engine": engine, "Where should the replicator read":
                                              source}, prompts), ("ap-northeast-2", "111122223333"))
        for target_host in (None, endpoint):
            for source in ("1", "2", "3") if engine == "aurora-postgresql" else ("1", "2"):
                for baseline in ("1", "2"):
                    answers = {**common, "Target engine": engine, "Where does the replicator write": "2",
                               "Where should the replicator read": source, "Does ": baseline}
                    configure_cmd.interview(scripted(answers, prompts), ("ap-northeast-2", "111122223333"),
                                            target_host=target_host,
                                            now=datetime(2026, 12, 1, 5, 0, tzinfo=timezone.utc))
    return list(dict.fromkeys([*prompts, configure_cmd.SNS_QUESTION_KEEP]))


def test_every_question_fits_76_columns() -> None:
    """S27: the questions too, their ``: `` within the 76 columns whatever the default's length
    (re-test Q-18: ``[ecommerce]: `` ran to 78); a line of one word alone (a long ARN or endpoint
    default) is the only one past them. The password source's choices keep their indent."""
    from dsql_fallback_replicator.cli.output import cells

    prompts = _every_prompt()
    assert {configure_cmd.ENGINE_HINTED, configure_cmd.CHOICE_QUESTION, configure_cmd.SNS_QUESTION} <= set(prompts)
    assert any(prompt.startswith("Time of the cut over") for prompt in prompts) and len(prompts) > 20
    for prompt in prompts:
        for default in (None, *("x" * n for n in range(1, 41))):
            text = configure_cmd._question(prompt, default)
            past = [line for line in text.split("\n") if len(line.split()) > 1 and cells(line) > 76]
            assert text.endswith(": ") and past == [], (prompt, default, past)
    sns, source = io.StringIO(), io.StringIO()
    assert configure_cmd.terminal_ask(io.StringIO("x\n"), sns)(configure_cmd.SNS_QUESTION, "", lambda a: None) == "x"
    # A choice too long for its line wraps under its own text (column 5), not at column 0.
    assert configure_cmd.terminal_ask(io.StringIO("2\n"), source)(
        "Where should the replicator read the target's password?\n  1) the admin user's Secrets Manager "
        "secret: its ARN comes next, and then the clone's name and the database\n  2) the env file "
        "/etc/dsql-fallback-replicator/env\nType 1 or 2", "1", lambda answer: None) == "2"
    lines = sns.getvalue().split("\n") + source.getvalue().split("\n")
    assert all(len(line) <= 76 for line in lines), lines
    assert lines[0] == "SNS topic ARN for alerts (empty: no alerts): "
    assert "     the clone's name and the database" in lines
    assert lines[-1] == "Type 1 or 2 [1]: "


# --------------------------------------------------------------------------- with a configuration installed


CLONE_HOST = "app-fallback.cluster-c1a2b3.ap-northeast-2.rds.amazonaws.com"


def _installed(tmp_path: Path, *, clone: bool = True, extra: Optional[dict[str, Any]] = None) -> Path:
    from .conftest import _MINIMAL

    data = copy.deepcopy(_MINIMAL)
    data["target"]["clone_of"] = "app"
    data["observability"] = {"activity_log": None}
    for section, values in (extra or {}).items():
        data.setdefault(section, {}).update(values)
    path = tmp_path / "config.yaml"
    path.write_text(yaml.safe_dump(data, sort_keys=False))
    path.chmod(0o640)
    if clone:
        (tmp_path / "config.d").mkdir(mode=0o750)
        drop_in = tmp_path / "config.d" / "50-clone.yaml"
        drop_in.write_text("# dsql-fallback-replicator: written by dfr setup clone on 2026-12-01T05:02:11Z through "
                           f"Session Manager.\ntarget:\n  host: {CLONE_HOST}\n")
        drop_in.chmod(0o640)
    return path


def _ask_installed(path: Path, answers: dict[str, str]) -> tuple[dict[str, Any], list[str], list[str]]:
    installed = configure_cmd.Installed(load_layers(path, environ={}))
    told: list[str] = []

    def ask(prompt: str, default: Optional[str], check: Any) -> str:
        key = next((k for k in answers if prompt.startswith(k)), None)
        answer = answers[key] if key is not None and answers[key] else (default or "")
        assert check(answer) is None, (prompt, answer)
        return answer

    data = configure_cmd.interview(ask, ("ap-northeast-2", "111122223333"), installed=installed, say=told.append)
    return data, told, [c.text for c in configure_cmd.change_commands(installed, data)]


def test_with_a_configuration_installed_the_clone_s_keys_are_kept_and_enter_changes_nothing(tmp_path: Path) -> None:
    data, told, commands = _ask_installed(_installed(tmp_path), {})
    assert told == ["Fallback target: the clone app-fallback (kept, not asked)"]
    assert data["target"]["host"] == CLONE_HOST and commands == []


def test_the_answers_that_differ_become_one_set_with_a_list_s_items_added_or_taken_out(tmp_path: Path) -> None:
    path = _installed(tmp_path, extra={"mapping": {"include_schemas": ["app", "old"]}})
    _, _, commands = _ask_installed(path, {"SNS topic": TOPIC, "DSQL schemas": "app,new",
                                           "Aurora DSQL cluster id": "otherclusterid0123456789"})
    assert commands == ["dfr config set source.cluster_id=otherclusterid0123456789 "
                        f"observability.sns_topic_arn={TOPIC} mapping.include_schemas+=new "
                        "mapping.include_schemas-=old"]
    assert problems([Command(text) for text in commands]) == []


def test_a_key_dfr_config_set_wrote_is_asked_with_its_value_and_can_change(tmp_path: Path) -> None:
    """Only the clone's keys are kept: 90-local.yaml is the file the answers write again."""
    path = _installed(tmp_path)
    local = tmp_path / "config.d" / "90-local.yaml"
    local.write_text("# dsql-fallback-replicator: written by dfr config set on 2026-12-01T06:00:00Z as ssm-user.\n"
                     f"observability:\n  sns_topic_arn: {TOPIC}\n")
    local.chmod(0o640)
    data, told, commands = _ask_installed(path, {})
    assert told == ["Fallback target: the clone app-fallback (kept, not asked)"]
    assert data["observability"] == {"sns_topic_arn": TOPIC} and commands == []
    other = TOPIC.replace("dfr-alerts", "dfr-pager")
    _, told, commands = _ask_installed(path, {"SNS topic": other})
    assert commands == [f"dfr config set observability.sns_topic_arn={other}"]


def test_a_new_password_source_sets_the_old_keys_to_null(tmp_path: Path) -> None:
    path = _installed(tmp_path, clone=False, extra={"target": {"host": CLONE_HOST}})
    _, _, commands = _ask_installed(path, {"Where should the replicator read": "2"})
    assert commands == ["dfr config set target.credentials.secret_arn=null target.credentials.username=postgres "
                        "target.credentials.password_env=DFR_TARGET_PASSWORD"]


def test_with_a_topic_installed_enter_keeps_it_and_none_takes_it_away(tmp_path: Path) -> None:
    path = _installed(tmp_path, extra={"observability": {"activity_log": None, "sns_topic_arn": TOPIC}})
    asked: list[str] = []
    for topic, expected in (("", []), ("none", ["dfr config set observability.sns_topic_arn=null"])):
        installed = configure_cmd.Installed(load_layers(path, environ={}))

        def ask(prompt: str, default: Optional[str], check: Any, topic: str = topic) -> str:
            asked.append(prompt)
            answer = topic if prompt.startswith("SNS topic") and topic else (default or "")
            assert check(answer) is None, (prompt, answer)
            return answer

        data = configure_cmd.interview(ask, None, installed=installed)
        assert [c.text for c in configure_cmd.change_commands(installed, data)] == expected
        assert asked[-1] == configure_cmd.SNS_QUESTION_KEEP and "none: no alerts" in asked[-1]


def test_configure_needs_a_terminal(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="^the questions need a terminal$") as refused:
        configure_cmd.run_configure(Terminal(), stdin=io.StringIO(""), err=io.StringIO())
    # A refusal before anything was asked (refused:, no details: line); the other way is the record's.
    assert refused.value.kind == "refused" and refused.value.action == "run it in a terminal"
    # Two ways, each a block of its own: configure asks, so it is its block's last line (with the
    # --example line after it in one block, that line was configure's first answer).
    assert [c.text for c in refused.value.commands] == ["dfr configure"]
    assert [c.text for c in refused.value.alternative] == ["cd ~ && dfr configure --example > config.yaml"]
    assert refused.value.alternative_note == "or print every setting, explained, into a file to edit"
    assert problems((*refused.value.commands, *refused.value.alternative)) == []


def test_off_ec2_the_metadata_lookups_answer_none() -> None:
    disabled = {"AWS_EC2_METADATA_DISABLED": "true"}
    assert instance_role(disabled) is None and instance_place(disabled) is None
