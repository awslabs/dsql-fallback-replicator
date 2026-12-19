# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Which build this is: the version, and the commit it was built from.

``__version__`` stays the same between releases, so it cannot tell two builds apart. The build
hook (``hatch_build.py`` at the repository's root) writes ``_build.py`` into the wheel with the
commit. In a source checkout (an editable install, the tests) there is no ``_build.py`` to trust,
and git is asked when ``build()`` is first called, with ``-c safe.directory`` as the hook runs it.
Anything else is a build nobody recorded: ``(commit not recorded)``.

    dsql-fallback-replicator 0.1.0 (commit 7f3e2a1)
    dsql-fallback-replicator 0.1.0 (commit 7f3e2a1+dirty)
    dsql-fallback-replicator 0.1.0 (commit not recorded)

The line names the commit by its first 7 digits, as git log and GitHub show it (decision 1 of the
2026-12-18 screen redesign); the day it was built is the ``built`` row of the detail, since it is
the build's day, not the commit's. Every text a person reads names it so, the crash file's
``version:`` line too (``report_text``). The 12 digits stay in ``build_id()``: the init records,
every JSON document's ``replicator_build``, and install.sh's comparisons, which read
``build_id()`` itself: a build before this form has 12 digits in its text and this one 7, and the
same commit still compares equal.

The module imports nothing heavy: install.sh reads ``text()`` and ``build_id()`` through the
venv's python before and after an upgrade.

``dfr --version --verbose`` prints ``detail()``: that line, then what a bug report needs, read
from local files and local programs only, each program with ``CLIENT_TIMEOUT`` (other24 of the
2026-12-09 CLI benchmark). No target, no AWS, no network: it answers when nothing else does.

    dsql-fallback-replicator 0.1.0 (commit 7f3e2a1)
      built     2026-12-02
      python    3.11.9
      platform  Linux 6.1.115-126.197.amzn2023.aarch64 aarch64
      psql      16.4
      mysql     mariadb 10.11.9
      tools     this host's 5; 5 for the admin shell (05:01 UTC)
      docs      /opt/dsql-fallback-replicator/docs
      wrapper   /usr/local/bin/dfr: as installed
      unit      dsql-fallback-replicator.service: as installed

The ``built`` row is there only when the build recorded its day (a wheel's ``_build.py``; a
source checkout has none). The wrapper and the unit are compared with ``INSTALL_RECORD``, which
install.sh writes (two ``sha256  path`` lines, as sha256sum prints them): ``as installed``,
``changed since the install``, ``missing``, or ``not recorded (installed before this version)``;
the unit adds its drop-ins (``; drop-ins: override.conf``). The tools are the admin shell's: the version this host
prints (``cli.surface.TOOLS_VERSION``) and the one the activity log's newest preparation or tools
line wrote, or none since a teardown's script fetched after it.
"""

from __future__ import annotations

import functools
import hashlib
import importlib
import os
import platform
import re
import shutil
import subprocess
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from types import ModuleType
from typing import Any, Callable, Optional

from . import __version__

NAME = "dsql-fallback-replicator"
GIT_TIMEOUT = 5

Runner = Callable[..., "subprocess.CompletedProcess[str]"]


@dataclass(frozen=True)
class BuildInfo:
    version: str                    # __version__
    commit: Optional[str]           # 12 hexadecimal digits; None when no build recorded it
    dirty: bool                     # built from a tree whose tracked files differed from the commit
    built: Optional[str]            # the build's date (YYYY-MM-DD); None for a source checkout


def _recorded() -> Optional[ModuleType]:
    """The build's ``_build.py``, when the package has one."""
    try:
        return importlib.import_module(f"{__package__}._build")
    except ImportError:
        return None


def checkout_root(package: Optional[Path] = None) -> Optional[Path]:
    """The repository's root when the package is imported from a source checkout (src layout)."""
    here = (package or Path(__file__).resolve().parent)
    if here.parent.name != "src":
        return None
    root = here.parent.parent
    return root if (root / "pyproject.toml").is_file() else None


# Variables that would point git at another repository or index than the checkout's own.
GIT_REDIRECTS = ("GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_COMMON_DIR", "GIT_OBJECT_DIRECTORY")


def _git(root: Path, git: Runner, *args: str) -> Optional[str]:
    """As the build hook runs git: never above ``root`` (a tree without ``.git`` inside another
    repository is not that repository's commit), no optional lock, nothing pointing elsewhere."""
    root = root.resolve()
    env = {k: v for k, v in os.environ.items() if k not in GIT_REDIRECTS}
    env.update(GIT_CEILING_DIRECTORIES=str(root.parent), GIT_OPTIONAL_LOCKS="0")
    try:
        done = git(["git", "-c", f"safe.directory={root}", *args], cwd=str(root), capture_output=True,
                   text=True, timeout=GIT_TIMEOUT, check=False, env=env)
    except (OSError, subprocess.SubprocessError):
        return None
    return done.stdout if done.returncode == 0 else None


def from_git(root: Path, *, git: Runner = subprocess.run) -> Optional[tuple[str, bool]]:
    """(commit, dirty) of the checkout at ``root``, as the build hook records them; None without git."""
    head = _git(root, git, "rev-parse", "--short=12", "HEAD")
    commit = head.strip() if head else ""
    if not commit:
        return None
    status = _git(root, git, "status", "--porcelain", "--untracked-files=no")
    return commit, status is None or bool(status.strip())


def _from_module(module: ModuleType) -> BuildInfo:
    commit: Any = getattr(module, "COMMIT", None)
    built: Any = getattr(module, "BUILT", None)
    return BuildInfo(version=__version__, commit=str(commit) if commit else None,
                     dirty=bool(getattr(module, "DIRTY", False)) and bool(commit),
                     built=str(built) if built else None)


def _unknown() -> BuildInfo:
    return BuildInfo(version=__version__, commit=None, dirty=False, built=None)


def read_build(*, root: Optional[Path], recorded: Optional[ModuleType], git: Runner = subprocess.run) -> BuildInfo:
    """The build, from what is at hand. A checkout's ``_build.py`` is trusted only in an unpacked
    sdist (``PKG-INFO`` next to ``pyproject.toml``): elsewhere it may be a stale one left in the
    tree by another build, and git knows better."""
    if root is not None:
        if (root / "PKG-INFO").is_file():          # an sdist's git, if any, is another repository's
            return _from_module(recorded) if recorded is not None else _unknown()
        found = from_git(root, git=git)
        if found is not None:
            return BuildInfo(version=__version__, commit=found[0], dirty=found[1], built=None)
        return _unknown()
    if recorded is not None:
        return _from_module(recorded)
    return _unknown()


@functools.cache
def build() -> BuildInfo:
    """This process's build: ``_build.py``; else, in a source checkout, git (once, cached); else unknown."""
    return read_build(root=checkout_root(), recorded=_recorded())


def build_id(info: Optional[BuildInfo] = None) -> Optional[str]:
    """``"7f3e2a1c9b04"``, ``"7f3e2a1c9b04+dirty"``, or None when the build is unknown."""
    chosen = info or build()
    if not chosen.commit:
        return None
    return chosen.commit + ("+dirty" if chosen.dirty else "")


# How many digits of the commit ``text()`` shows: git log's and GitHub's short form.
SHORT = 7


def commit_text(info: Optional[BuildInfo] = None) -> str:
    """``commit 7f3e2a1``, ``commit 7f3e2a1+dirty``, or ``commit not recorded``."""
    chosen = info or build()
    if not chosen.commit:
        return "commit not recorded"
    return f"commit {chosen.commit[:SHORT]}{'+dirty' if chosen.dirty else ''}"


def text(info: Optional[BuildInfo] = None) -> str:
    """``dsql-fallback-replicator 0.1.0 (commit 7f3e2a1)``, ``(commit 7f3e2a1+dirty)``, or
    ``(commit not recorded)``: ``dfr --version``. The day goes to ``detail()``'s ``built`` row."""
    chosen = info or build()
    return f"{NAME} {chosen.version} ({commit_text(chosen)})"


def report_text(info: Optional[BuildInfo] = None) -> str:
    """A crash file's ``version:`` line: ``text()``'s commit, as ``dfr --version`` names it, and the
    day the build was built, ``dsql-fallback-replicator 0.1.0 (commit 7f3e2a1, built 2026-12-02)``;
    ``(commit 7f3e2a1+dirty)`` from a checkout; ``(commit not recorded)``."""
    chosen = info or build()
    return f"{NAME} {chosen.version} ({commit_text(chosen)}{', built ' + chosen.built if chosen.built else ''})"


# --------------------------------------------------------------------------- dfr --version --verbose

# Where the program is installed (install.sh's $VENV): the docs and the install record are there.
PREFIX = "/opt/dsql-fallback-replicator"
# What install.sh wrote of the wrapper and the unit it installed: ``sha256  path``, one a line.
INSTALL_RECORD = f"{PREFIX}/install.sha256"
WRAPPER = "/usr/local/bin/dfr"
UNIT = "/etc/systemd/system/dsql-fallback-replicator.service"
# Each SQL client is asked its version with this timeout, in seconds: dfr shell needs one.
CLIENT_TIMEOUT = 2.0
CLIENTS = (("psql", ("psql",)), ("mysql", ("mysql", "mariadb")))
_LABEL = 10
_WIDTH = 76


def _row(label: str, value: str) -> list[str]:
    """``  label     value`` within 76 columns: a longer value wraps at its spaces, 2 columns further
    in (a path stays whole)."""
    import textwrap

    column = 2 + _LABEL
    parts = textwrap.wrap(value, width=_WIDTH - column, break_long_words=False, break_on_hyphens=False) or [""]
    return [f"  {label:<{_LABEL}}{parts[0]}", *(" " * (column + 2) + part for part in parts[1:])]


def client_version(names: tuple[str, ...], *, runner: Runner = subprocess.run,
                   which: Callable[[str], Optional[str]] = shutil.which) -> str:
    """The first of ``names`` that is installed, asked ``--version``: ``16.4``, ``mariadb 10.11.9``,
    ``8.0.36``; ``not installed (dfr shell needs it)``; ``did not answer in 2s``."""
    for name in names:
        path = which(name)
        if path is None:
            continue
        try:
            done = runner([path, "--version"], capture_output=True, text=True, timeout=CLIENT_TIMEOUT, check=False,
                          stdin=subprocess.DEVNULL)
        except subprocess.TimeoutExpired:
            return f"did not answer in {CLIENT_TIMEOUT:g}s"
        except (OSError, subprocess.SubprocessError) as exc:
            return f"did not run ({type(exc).__name__})"
        said = (done.stdout or done.stderr or "").strip().splitlines()
        first = said[0] if said else ""
        maria = re.search(r"(\d+\.\d+\.\d+)-MariaDB", first)
        if maria or "mariadb" in os.path.basename(path):
            found = maria or re.search(r"(\d+\.\d+\.\d+)", first)
            return f"mariadb {found.group(1)}" if found else first[:60] or "answered nothing"
        found = re.search(r"Ver (\S+)", first) or re.search(r"(\d+(?:\.\d+)+)", first)
        return found.group(1).rstrip(",") if found else first[:60] or "answered nothing"
    return "not installed (dfr shell needs it)"


def _digest(path: Path) -> Optional[str]:
    try:
        return hashlib.sha256(path.read_bytes()).hexdigest()
    except OSError:
        return None


def recorded(record: Optional[str] = None) -> Optional[dict[str, str]]:
    """The install record: {path: sha256}; None when it is not there (an install before it)."""
    try:
        text = Path(record or INSTALL_RECORD).read_text(encoding="utf-8")
    except OSError:
        return None
    found: dict[str, str] = {}
    for line in text.splitlines():
        digest, _, path = line.partition("  ")
        if re.fullmatch(r"[0-9a-f]{64}", digest) and path:
            found[path.lstrip("*")] = digest
    return found


def installed_state(path: str, record: Optional[dict[str, str]]) -> str:
    """``as installed``, ``changed since the install``, ``missing`` or ``not recorded (…)``."""
    if record is None:
        return "not recorded (installed before this version)"
    digest = _digest(Path(path))
    if digest is None:
        return "missing"
    if path not in record:
        return "not recorded (installed before this version)"
    return "as installed" if record[path] == digest else "changed since the install"


def _installed(kind: str, record: Optional[dict[str, str]]) -> str:
    """The recorded path of the wrapper (``dfr``) or the unit (``.service``), else the default."""
    for path in record or {}:
        if (kind == "unit") == path.endswith(".service"):
            return path
    return UNIT if kind == "unit" else WRAPPER


def _drop_ins(unit: str) -> list[str]:
    try:
        return sorted(entry.name for entry in Path(f"{unit}.d").glob("*.conf"))
    except OSError:
        return []


def tools_line(now: Optional[datetime] = None) -> str:
    """``this host's 5; 5 for the admin shell (05:01 UTC)``: this host's tools version, and the one
    the newest line of the activity log that wrote the admin shell's tools (a preparation's, or the
    tools-only block's) printed for it, with when; ``older`` for a line before the number was
    recorded. Only what the log says: the host cannot see the admin shell unpack them, so never
    "the admin shell's" (re-test Q-16's review, UX-10). A teardown's script fetched after that line
    ends it: ``none for the admin shell since the teardown`` (the admin shell may have removed
    ~/dfr-setup since, and a new fallback's preparation writes them again). Versions only, no
    advice (re-test Q-16): ``dfr`` and the setup screens say when to write them again."""
    from . import activity
    from .cli.output import when
    from .cli.surface import TOOLS_VERSION

    host = f"this host's {TOOLS_VERSION}"
    try:
        lines = [line for line in activity.setup_lines()
                 if line.form in ("prepare", activity.TOOLS_FORM, "teardown") and line.exit_code == 0]
    except Exception:  # noqa: BLE001 - a line of a bug report, never what decides it
        return f"{host}; the activity log cannot be read"
    if not lines:
        return f"{host}; none for the admin shell yet"
    newest = lines[-1]
    if newest.form == "teardown":
        return f"{host}; none for the admin shell since the teardown"
    written = when(newest.at, now or datetime.now(timezone.utc), ago=False)
    return f"{host}; {newest.tools if newest.tools is not None else 'older'} for the admin shell ({written})"


def detail(info: Optional[BuildInfo] = None, *, record: Optional[str] = None, docs: Optional[str] = None,
           now: Optional[datetime] = None) -> str:
    """``dfr --version --verbose`` (the module docstring)."""
    chosen = info or build()
    lines = [text(chosen)]
    if chosen.built:
        lines += _row("built", chosen.built)
    lines += _row("python", platform.python_version())
    lines += _row("platform", " ".join(part for part in (platform.system(), platform.release(), platform.machine())
                                       if part))
    for label, names in CLIENTS:
        lines += _row(label, client_version(names))
    lines += _row("tools", tools_line(now))
    where = docs or f"{PREFIX}/docs"
    lines += _row("docs", where if os.path.isdir(where) else f"{where} is missing")
    found = recorded(record)
    wrapper = _installed("wrapper", found)
    lines += _row("wrapper", f"{wrapper}: {installed_state(wrapper, found)}")
    unit = _installed("unit", found)
    extra = _drop_ins(unit)
    state = installed_state(unit, found) + (f"; drop-ins: {', '.join(extra)}" if extra else "")
    lines += _row("unit", f"{os.path.basename(unit)}: {state}")
    return "\n".join(lines)
