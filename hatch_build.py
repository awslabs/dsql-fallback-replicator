# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The build hook: records which commit a wheel or an sdist was built from, in ``_build.py``.

``dfr --version`` and install.sh's first line name that commit (its first 7 digits), and
install.sh compares the whole of it, so that two builds of the same version can be told apart.
``BUILT``, the day of the build, is ``dfr --version --verbose``'s ``built`` row and a crash file's
``version:`` line. install.sh builds as root in the operator's clone, where a plain ``git
rev-parse`` refuses (the tree belongs to another user), so git always runs with ``-c
safe.directory=<root>``. The file is written into a temporary directory and force-included:
nothing is written into the tree, and a ``_build.py`` already in the tree (a stale one, owned by
root, from another commit) is never trusted, except in an sdist (``PKG-INFO`` at the root), whose
own ``_build.py`` is the record of the commit the sdist was made from. Editable installs get
none: there ``version.build()`` asks git when it is called.

The logic is in plain functions, so that the tests import this file without hatchling.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Optional

try:
    from hatchling.builders.hooks.plugin.interface import BuildHookInterface
except ImportError:  # the tests, without a build backend
    BuildHookInterface = object  # type: ignore[assignment,misc]

PACKAGE = "dsql_fallback_replicator"
WHEEL_PATH = f"{PACKAGE}/_build.py"
SDIST_PATH = f"src/{PACKAGE}/_build.py"
GIT_TIMEOUT = 20

Runner = Callable[..., "subprocess.CompletedProcess[str]"]


# Variables that would point git at another repository or index than the tree's own.
GIT_REDIRECTS = ("GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_COMMON_DIR", "GIT_OBJECT_DIRECTORY")


def git_env(root: Path, environ: Optional[dict[str, str]] = None) -> dict[str, str]:
    """git's environment for ``root`` (resolved): it never looks above ``root`` for a repository (a
    tree without ``.git`` inside another repository would get that one's commit), takes no
    optional lock (root building in another user's clone writes nothing into its ``.git``), and
    ignores variables that point it elsewhere (a build run from a git hook)."""
    env = {k: v for k, v in (os.environ if environ is None else environ).items() if k not in GIT_REDIRECTS}
    env["GIT_CEILING_DIRECTORIES"] = str(root.parent)
    env["GIT_OPTIONAL_LOCKS"] = "0"
    return env


def _git(root: Path, git: Runner, *args: str) -> Optional[str]:
    """git's output, or None when git is missing, refuses or does not answer."""
    root = root.resolve()
    try:
        done = git(["git", "-c", f"safe.directory={root}", *args], cwd=str(root), capture_output=True,
                   text=True, timeout=GIT_TIMEOUT, check=False, env=git_env(root))
    except (OSError, subprocess.SubprocessError):
        return None
    if done.returncode != 0:
        return None
    return done.stdout


def build_info(root: Path, *, git: Runner = subprocess.run) -> dict[str, Any]:
    """{"COMMIT": the 12-digit commit or None, "DIRTY": True when tracked files differ from it}."""
    head = _git(root, git, "rev-parse", "--short=12", "HEAD")
    commit = head.strip() if head else ""
    if not commit:
        return {"COMMIT": None, "DIRTY": False}
    status = _git(root, git, "status", "--porcelain", "--untracked-files=no")
    # A status git cannot give does not prove the tree clean.
    return {"COMMIT": commit, "DIRTY": status is None or bool(status.strip())}


def build_module(info: dict[str, Any], *, built: str) -> str:
    """The text of ``_build.py``."""
    return ("# Written by the build (hatch_build.py): the commit this package was built from.\n"
            f"COMMIT = {info.get('COMMIT')!r}\n"
            f"DIRTY = {bool(info.get('DIRTY'))!r}\n"
            f"BUILT = {built!r}\n")


def built_today(environ: Optional[dict[str, str]] = None) -> str:
    """The build's date (UTC), or SOURCE_DATE_EPOCH's for a reproducible build."""
    env = os.environ if environ is None else environ
    epoch = env.get("SOURCE_DATE_EPOCH", "").strip()
    moment = datetime.fromtimestamp(int(epoch), timezone.utc) if epoch.isdigit() else datetime.now(timezone.utc)
    return moment.date().isoformat()


def from_sdist(root: Path) -> Optional[Path]:
    """The sdist's own ``_build.py``, when this is a build from an unpacked sdist."""
    kept = root / SDIST_PATH
    if (root / "PKG-INFO").is_file() and kept.is_file():
        return kept
    return None


class CustomBuildHook(BuildHookInterface):  # type: ignore[misc,valid-type]
    PLUGIN_NAME = "custom"

    def initialize(self, version: str, build_data: dict[str, Any]) -> None:
        if version == "editable":
            return
        root = Path(self.root)
        target = SDIST_PATH if self.target_name == "sdist" else WHEEL_PATH
        force_include = build_data.setdefault("force_include", {})
        sdist = (root / "PKG-INFO").is_file()
        kept = from_sdist(root)
        if kept is not None:
            # The commit the sdist was made from: git here, if any, is some other repository's.
            force_include[str(kept)] = target
            return
        info = {"COMMIT": None, "DIRTY": False} if sdist else build_info(root)
        self._temporary = tempfile.mkdtemp(prefix="dfr-build-")
        written = Path(self._temporary) / "_build.py"
        written.write_text(build_module(info, built=built_today()), encoding="utf-8")
        force_include[str(written)] = target

    def finalize(self, version: str, build_data: dict[str, Any], artifact_path: str) -> None:
        temporary = getattr(self, "_temporary", None)
        if temporary:
            shutil.rmtree(temporary, ignore_errors=True)
            self._temporary = None
