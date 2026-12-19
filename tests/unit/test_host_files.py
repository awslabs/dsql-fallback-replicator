# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""What the admin shell's scripts are made from on the replicator host (the security review's threat model):
a secret ARN only in the characters Secrets Manager allows (F4); the teardown record root:dfr
0640, read by the service user and written by root (F5); and the guides' paragraph that the
host's root controls the scripts the admin shell runs, with how to read one first (F6)."""

from __future__ import annotations

import grp
import os
import pwd
import re
import stat
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Optional

import pytest
from pydantic import ValidationError

from dsql_fallback_replicator.cli import teardown_cmd
from dsql_fallback_replicator.config import load_config
from dsql_fallback_replicator.config.model import CredentialsConfig
from dsql_fallback_replicator.runnable import admin_shell_setup, fetch_command, run_command

from . import test_teardown as host_part        # its Host and its teardown() runner
from .test_config import config_error, write
from .test_docs import GUIDE, KOREAN, RUNBOOK, part, read

# --------------------------------------------------------------------------- F4: the secret ARN

PREFIX = "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:"
REFUSED = "must look like arn:aws:secretsmanager:<region>:<account-id>:secret:<name>"


@pytest.mark.parametrize("name", ("rds!cluster-0123-AbCdEf", "a/b_c+d=e.f@g-h", "prod/aurora/dfr-admin-XyZ789",
                                  "dfr-run-AbCdEf"))
def test_a_secret_name_in_the_characters_secrets_manager_allows_loads(
        minimal: dict[str, Any], tmp_path: Path, name: str) -> None:
    """An RDS-managed secret (rds!…) and a path name keep loading."""
    minimal["target"]["credentials"] = {"secret_arn": PREFIX + name}
    assert load_config(write(tmp_path, minimal), environ={}).target.credentials.secret_arn == PREFIX + name
    china = f"arn:aws-cn:secretsmanager:cn-north-1:111122223333:secret:{name}"
    assert CredentialsConfig(secret_arn=china).secret_arn == china


@pytest.mark.parametrize("name", ("dfr$(touch pwned)-AbCdEf", "dfr`id`-AbCdEf", "dfr run-AbCdEf", "dfr'-AbCdEf",
                                  'dfr"-AbCdEf', "dfr;id-AbCdEf", "dfr\nid-AbCdEf", "dfr-run-AbCdEf\n",
                                  "dfr}-AbCdEf", "dfr{-AbCdEf", "dfr\\-AbCdEf", "dfré-AbCdEf", ""))
def test_a_secret_name_with_another_character_is_refused(
        minimal: dict[str, Any], tmp_path: Path, name: str) -> None:
    """The name goes into the clone script's policy files and the host's commands: a shell or JSON
    character, a newline (even the last character: ``$`` alone would let it through) or any
    other is refused when the file is read, with the usual error."""
    minimal["target"]["credentials"] = {"secret_arn": PREFIX + name}
    assert REFUSED in (config_error(minimal, tmp_path).why or "")
    with pytest.raises(ValidationError, match=re.escape(REFUSED)):
        CredentialsConfig(secret_arn=PREFIX + name)


def test_the_account_of_a_secret_arn_is_ascii_digits() -> None:
    account = "\u0661" * 4 + "\u0662" * 4 + "\u0663" * 4    # Arabic-Indic digits: 111122223333
    with pytest.raises(ValidationError, match=re.escape(REFUSED)):
        CredentialsConfig(secret_arn=f"arn:aws:secretsmanager:ap-northeast-2:{account}:secret:dfr-AbCdEf")


def test_admin_credentials_are_checked_the_same(minimal: dict[str, Any], tmp_path: Path) -> None:
    minimal["target"]["admin_credentials"] = {"secret_arn": PREFIX + "dfr$(id)-AbCdEf"}
    assert REFUSED in (config_error(minimal, tmp_path).why or "")


# --------------------------------------------------------------------------- F5: the record's owner

DFR_UID, DFR_GID = 991, 992


class _Ids:
    """os.geteuid, os.fchown and the ids of the user and group dfr, faked (as test_activity's
    _Owner): each fchown is kept by the inode of the file it gives, which the rename into place
    keeps, so that each file's owner is known by its name afterwards. os.fstat gives that owner
    back, as the reader of the record checks it (F5)."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, *, euid: int, dfr: bool = True) -> None:
        self.owners: dict[int, tuple[int, int]] = {}
        real_fstat = os.fstat

        def getpwnam(name: str) -> Any:
            if not dfr or name != "dfr":
                raise KeyError(name)
            return SimpleNamespace(pw_uid=DFR_UID, pw_gid=DFR_GID)

        def getgrnam(name: str) -> Any:
            if not dfr or name != "dfr":
                raise KeyError(name)
            return SimpleNamespace(gr_gid=DFR_GID)

        def fchown(fd: int, uid: int, gid: int) -> None:
            self.owners[real_fstat(fd).st_ino] = (uid, gid)

        def fstat(fd: int) -> os.stat_result:
            info = real_fstat(fd)
            if info.st_ino not in self.owners:
                return info
            uid, gid = self.owners[info.st_ino]
            fields = list(info[:10])
            fields[4:6] = [uid, gid]
            return os.stat_result(fields)

        monkeypatch.setattr(os, "geteuid", lambda: euid)
        monkeypatch.setattr(os, "fchown", fchown)
        monkeypatch.setattr(os, "fstat", fstat)
        monkeypatch.setattr(pwd, "getpwnam", getpwnam)
        monkeypatch.setattr(grp, "getgrnam", getgrnam)

    def of(self, path: Path) -> tuple[int, int]:
        return self.owners[path.stat().st_ino]


def _host_part_done(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """The host part after a rollback, typed through to its end; its state directory."""
    state = tmp_path / "state"
    code, out, err = host_part.teardown(state, host_part.Host(), typed="teardown\n", monkeypatch=monkeypatch)
    assert code == 0, out + err
    assert (state / teardown_cmd.TEARDOWN_RECORD).is_file()
    return state


def test_as_root_with_a_group_dfr_the_record_is_root_dfr_0640(tmp_path: Path,
                                                              monkeypatch: pytest.MonkeyPatch) -> None:
    """The host part runs as root through the wrapper; the service user only reads the record
    (dfr setup teardown, dfr): it gets the group's read and nothing else. The final reports stay
    the service user's, as before (the kept facts are root's too: test_teardown_trust.py)."""
    ids = _Ids(monkeypatch, euid=0)
    state = _host_part_done(tmp_path, monkeypatch)
    record = state / teardown_cmd.TEARDOWN_RECORD
    assert ids.of(record) == (0, DFR_GID)
    assert stat.S_IMODE(record.stat().st_mode) == 0o640
    for name, _ in teardown_cmd.FINAL_REPORTS:
        assert ids.of(state / name) == (DFR_UID, DFR_GID), name
    assert teardown_cmd.read_record(state) is not None
    assert not (state / teardown_cmd.TEARDOWN_FACTS).exists()


def test_as_root_without_a_group_dfr_the_record_keeps_the_caller_s_owner(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    ids = _Ids(monkeypatch, euid=0, dfr=False)
    state = _host_part_done(tmp_path, monkeypatch)
    assert ids.of(state / teardown_cmd.TEARDOWN_RECORD) == (0, os.getegid())
    assert stat.S_IMODE((state / teardown_cmd.TEARDOWN_RECORD).stat().st_mode) == 0o640


def test_not_root_the_record_keeps_the_caller_s_owner(monkeypatch: pytest.MonkeyPatch) -> None:
    """A chown to root fails for anyone but root, whether or not there is a user dfr."""
    _Ids(monkeypatch, euid=1000)
    assert teardown_cmd._record_owner() == (1000, os.getegid())
    _Ids(monkeypatch, euid=1000, dfr=False)
    assert teardown_cmd._record_owner() == (1000, os.getegid())
    _Ids(monkeypatch, euid=0)
    assert teardown_cmd._record_owner() == (0, DFR_GID)


def test_on_a_workstation_the_record_is_the_caller_s_and_0640(tmp_path: Path,
                                                              monkeypatch: pytest.MonkeyPatch) -> None:
    """Nothing faked but the absence of a user dfr: the real fchown gives the record to this
    process's own user and group."""

    def absent(name: str) -> Any:
        raise KeyError(name)

    monkeypatch.setattr(pwd, "getpwnam", absent)
    monkeypatch.setattr(grp, "getgrnam", absent)
    state = _host_part_done(tmp_path, monkeypatch)
    info = (state / teardown_cmd.TEARDOWN_RECORD).stat()
    assert (info.st_uid, info.st_gid, stat.S_IMODE(info.st_mode)) == (os.geteuid(), os.getegid(), 0o640)


# --------------------------------------------------------------------------- F6: the docs


def _paragraph(text: str, words: str) -> str:
    """The one paragraph with ``words``, its lines joined."""
    found = [" ".join(line.strip() for line in part.splitlines()) for part in re.split(r"\n\s*\n", text)
             if words in " ".join(part.split())]
    assert len(found) == 1, (words, len(found))
    return found[0]


# How to read the bootstrap block's script first: paste the block up to its first fi, which ends
# the fetch, then the rest (the last if, which runs it). Since the 2026-12-07 hands-on test the
# block stops at its first failure, and its run is inside that if: "without its last command"
# would stop inside it, and the shell would take the next command typed as part of it.
UP_TO_THE_FIRST_FI = {
    "guide": ("paste the block only up to its first `fi`, read `~/dfr-setup/dfr-prepare.sh`, then paste the rest "
              "of the block (from `if grep`)."),
    "korean": ("블록을 첫 번째 `fi`까지만 붙여 넣고 `~/dfr-setup/dfr-prepare.sh`를 읽은 뒤 블록의 나머지(`if grep`"
               "부터)를 붙여 넣는다."),
}
UP_TO_THE_FIRST_FI["runbook"] = UP_TO_THE_FIRST_FI["guide"]


@pytest.mark.parametrize(("path", "heading", "words"), (
    (GUIDE, "### Step 3. Create the AWS resources [admin shell]", "whoever controls root on the host controls"),
    (KOREAN, "### 3단계. AWS 리소스 만들기 (Create the AWS resources) [admin shell]",
     "호스트의 root를 가진 사람이 그 스크립트가 하는 일을 정한다"),
    (RUNBOOK, "### (a) Infrastructure", "whoever controls root on the host controls"),
), ids=("guide", "korean", "runbook"))
def test_the_docs_say_the_host_s_root_controls_the_admin_shell_s_scripts(path: Path, heading: str, words: str,
                                                                         request: pytest.FixtureRequest) -> None:
    """Where the admin shell first runs the host's scripts: who controls them, and how to read
    one before it runs, with the commands as the tool prints them; the bootstrap block's script
    too, the block up to its first fi, then the rest (not its last line, nor its last command)."""
    paragraph = _paragraph(part(read(path), heading), words)
    for command in (fetch_command("clone"), run_command("clone", local=True)):
        assert f"`{command.text}`" in paragraph, command.text
    assert "`~/dfr-setup/dfr-clone.sh`" in paragraph
    assert UP_TO_THE_FIRST_FI[request.node.callspec.id] in paragraph
    assert "last line" not in paragraph and "마지막 줄" not in paragraph
    assert "last command" not in paragraph and "마지막 명령" not in paragraph


@pytest.mark.parametrize("config", (None, "/etc/dsql-fallback-replicator/rehearsal.yaml",
                                    "/etc/dsql-fallback-replicator/rehearsal-ecommerce-production-seoul-2026-12.yaml"))
def test_the_bootstrap_block_s_first_fi_is_the_one_the_docs_name(config: Optional[str]) -> None:
    """The docs' first fi: one line of its own, at column 0, the block's only one, after the fetch
    and before anything that runs the script; the rest starts with if grep (which the docs name)
    and ends the block in its else line. tests/unit/test_fetch_scripts.py pastes the two parts."""
    block = admin_shell_setup("i-0123456789abcdef0", "ap-northeast-2", "prepare", config)
    end = block.index("fi")
    assert block.count("fi") == 1 and "aws ssm get-command-invocation" in "\n".join(block[:end])
    assert not any("bash " in line or "./dfr-run" in line for line in block[:end])
    assert block[end + 1].startswith("if grep -qs 'dfr-end$' ")
    assert any(line.lstrip().startswith("DFR_TOOLS_ONLY=yes bash ") for line in block[end + 1:])
    assert block[-1] == 'else echo "${W:-stopped: no whole script came from the host}"; false; fi'


@pytest.mark.parametrize("answer", [
    "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:rds!cluster-1a2b…-AbC123",
    "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:my secret-AbC123",
    "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:x$(id)-AbC123",
])
def test_dfr_configure_asks_again_for_a_secret_name_the_configuration_refuses(answer: str) -> None:
    """The prompt uses the configuration's character set (F4): the answer is asked again, not
    refused by the model after every question."""
    from dsql_fallback_replicator.cli import configure_cmd
    hint = configure_cmd._secret_arn(answer)
    assert hint is not None and "letters, digits" in hint


def test_dfr_configure_takes_a_secret_arn_the_configuration_takes() -> None:
    from dsql_fallback_replicator.cli import configure_cmd
    for answer in ("arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:rds!cluster-0a1b-c2d3-AbC123",
                   "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:a/b_c+d=e.f@g-h-XyZ789"):
        assert configure_cmd._secret_arn(answer) is None
