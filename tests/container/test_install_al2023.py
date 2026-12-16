# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""deploy/install.sh in an Amazon Linux 2023 container, from a clone that root does not own.

The hands-on host installed with ``sudo sh ~/dfr/deploy/install.sh`` in ssm-user's clone, where
git refused the build hook's ``rev-parse`` (dubious ownership) and a stale root-owned
``_build.py`` named the wrong commit. The unit tests stub every host command; this one runs the
real dnf, pip, hatchling and git (tools/container/install-test.sh has the checks), then the next
step install.sh prints in each of its three states (``STATES_SCRIPT``).

Skipped unless ``DFR_TEST_CONTAINER`` is ``finch`` or ``docker``. It needs network access to the
Amazon Linux 2023 repositories and PyPI, publishes no port and opens no listener, and takes a few
minutes: the regression net for install.sh before a release, not part of the unit suite.

On the workstation the working tree becomes a commit made with a temporary index (the real index
and HEAD are untouched), bundled through a temporary repository that borrows this one's objects,
so a worktree (whose ``.git`` file a container cannot follow) works as well as a checkout."""

from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
# DFR_TEST_CONTAINER_IMAGE: the same image from another registry (Docker Hub's amazonlinux:2023),
# where public.ecr.aws cannot be reached or refuses the stored credentials.
IMAGE = os.environ.get("DFR_TEST_CONTAINER_IMAGE") or "public.ecr.aws/amazonlinux/amazonlinux:2023"
TIMEOUT = 1500                   # install-test.sh runs install.sh four times, STATES_SCRIPT three more
TOOL = os.environ.get("DFR_TEST_CONTAINER", "")

# After install-test.sh, in the same container: install.sh's next: in each of its three states
# (S43, §8.5): no configuration (dfr configure), a configuration and a unit not enabled (dfr, the
# preparation's re-run), a unit enabled by an earlier dfr start (dfr start, an upgrade). The
# systemctl stand-in says "disabled"; a wrapper in front of it answers "enabled" while
# /tmp/systemctl-enabled exists. Every line within 76 columns; nothing enabled or started. Like
# install-test.sh it runs under bash 3.2.
STATES_SCRIPT = r"""#!/bin/bash
set -euo pipefail
CLONE=/home/ssm-user/dfr
ETC=/etc/dsql-fallback-replicator
WORK=/tmp/install-states
mkdir -p "$WORK"
fail() {
  echo "FAIL: $*" >&2
  for f in "$WORK"/out "$WORK"/err; do
    if [ -s "$f" ]; then echo "--- $f" >&2; cat "$f" >&2; fi
  done
  exit 1
}
pass() { echo "ok: $*"; }
cat > /usr/local/sbin/systemctl <<'STANDIN'
#!/bin/sh
if [ "${1:-}" = is-enabled ] && [ -f /tmp/systemctl-enabled ]; then
  echo "systemctl $*" >> /tmp/systemctl.log
  echo enabled
  exit 0
fi
exec sh /in/systemctl "$@"
STANDIN
chmod 755 /usr/local/sbin/systemctl
hash -r
# install.sh in the state set up before; its last line must be the command, alone at indent 4.
expect_next() {
  CODE=0
  (cd /usr/bin && sh "$CLONE/deploy/install.sh") > "$WORK/out" 2> "$WORK/err" || CODE=$?
  echo "--- install.sh: $1 (exit $CODE)"
  cat "$WORK/out"
  [ "$CODE" = 0 ] || fail "$1: install.sh exited $CODE"
  [ ! -s "$WORK/err" ] || fail "$1: install.sh wrote to stderr"
  last=$(tail -n 1 "$WORK/out")
  [ "$last" = "    $2" ] || fail "$1: the last line is '$last', not '    $2'"
  [ "$(grep -c '^    ' "$WORK/out")" = 1 ] || fail "$1: more than one command"
  while IFS= read -r line; do
    [ "${#line}" -le 76 ] || fail "$1: a line over 76 columns: $line"
  done < "$WORK/out"
  pass "$1: next: $2"
}
rm -f "$ETC/config.yaml" /tmp/systemctl-enabled
expect_next "no configuration" "dfr configure"
printf 'x: 1\n' > "$ETC/config.yaml"
expect_next "a configuration, the unit not enabled" "dfr"
touch /tmp/systemctl-enabled
expect_next "the unit enabled (an upgrade)" "dfr start"
rm -f "$ETC/config.yaml" /tmp/systemctl-enabled
if grep -E ' (enable|start|restart)( |$)' /tmp/systemctl.log > /dev/null; then
  fail "install.sh started or enabled the unit"
fi
pass "nothing enabled or started"
echo "install-states: all passed"
"""


def _git(*args: str, cwd: Path = ROOT, env: dict[str, str] | None = None) -> str:
    done = subprocess.run(["git", "-c", f"safe.directory={cwd}", *args], cwd=cwd, capture_output=True, text=True,
                          timeout=120, env={**os.environ, **(env or {})})
    assert done.returncode == 0, f"git {' '.join(args)}: {done.stderr}"
    return done.stdout.strip()


def working_tree_bundle(out: Path, scratch: Path) -> str:
    """A commit of the working tree (tracked and untracked files, .gitignore applied) in
    out/dfr.bundle as branch main; its 12-digit id. Writes objects to this repository's store,
    nothing to its index, HEAD or refs."""
    index = scratch / "index"
    who = {"GIT_AUTHOR_NAME": "container test", "GIT_AUTHOR_EMAIL": "test@example.invalid",
           "GIT_COMMITTER_NAME": "container test", "GIT_COMMITTER_EMAIL": "test@example.invalid"}
    env = {"GIT_INDEX_FILE": str(index), **who}
    _git("add", "-A", "--", ".", ":(exclude).claude", env=env)
    tree = _git("write-tree", env=env)
    commit = _git("commit-tree", tree, "-p", "HEAD", "-m", "the working tree, for the container test", env=env)
    objects = Path(_git("rev-parse", "--path-format=absolute", "--git-common-dir")) / "objects"
    borrowed = scratch / "repo.git"
    subprocess.run(["git", "init", "-q", "--bare", str(borrowed)], check=True, timeout=60)
    (borrowed / "objects" / "info" / "alternates").write_text(f"{objects}\n")
    _git("--git-dir", str(borrowed), "update-ref", "refs/heads/main", commit, cwd=scratch)
    _git("--git-dir", str(borrowed), "bundle", "create", str(out / "dfr.bundle"), "main", cwd=scratch)
    return commit[:12]


def test_the_container_scripts_parse(tmp_path: Path) -> None:
    """Always run: the scripts the container test copies in are valid bash and sh."""
    states = tmp_path / "install-states.sh"
    states.write_text(STATES_SCRIPT)
    for shell, path in (("bash", ROOT / "tools" / "container" / "install-test.sh"),
                        ("sh", ROOT / "tools" / "container" / "systemctl"), ("bash", states)):
        found = shutil.which(shell)
        if found is None:
            continue
        done = subprocess.run([found, "-n", str(path)], capture_output=True, text=True, timeout=30)
        assert done.returncode == 0, done.stderr
        assert path == states or os.access(path, os.X_OK)


def test_the_states_script_expects_each_next_step() -> None:
    """Always run: the three states and their commands, as test_install_script.py has them."""
    expected = [line.split('" "')[-1].rstrip('"') for line in STATES_SCRIPT.splitlines()
                if line.startswith("expect_next ")]
    assert expected == ["dfr configure", "dfr", "dfr start"]
    assert max(len(line) for line in STATES_SCRIPT.splitlines()) <= 120


@pytest.mark.container
@pytest.mark.skipif(TOOL not in ("finch", "docker"), reason="set DFR_TEST_CONTAINER=finch or docker")
def test_install_on_amazon_linux_2023(tmp_path: Path) -> None:
    tool = shutil.which(TOOL)
    if tool is None:
        pytest.skip(f"{TOOL} is not installed")
    if shutil.which("git") is None:
        pytest.skip("git is not installed")
    share, scratch = tmp_path / "in", tmp_path / "scratch"
    share.mkdir()
    scratch.mkdir()
    commit = working_tree_bundle(share, scratch)
    for name in ("install-test.sh", "systemctl"):
        shutil.copy(ROOT / "tools" / "container" / name, share / name)
        (share / name).chmod(0o755)
    (share / "install-states.sh").write_text(STATES_SCRIPT)
    (share / "install-states.sh").chmod(0o755)
    both = 'bash /in/install-test.sh "$1" && bash /in/install-states.sh'
    done = subprocess.run([tool, "run", "--rm", "-v", f"{share}:/in:ro", IMAGE, "bash", "-c", both, "install", commit],
                          capture_output=True, text=True, timeout=TIMEOUT)
    report = f"exit {done.returncode}\n--- stdout\n{done.stdout}\n--- stderr\n{done.stderr}"
    assert done.returncode == 0, report
    assert "install-test: all passed" in done.stdout, report
    assert "install-states: all passed" in done.stdout, report
