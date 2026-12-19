# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Which build is installed: the build hook (hatch_build.py) and the version module.

The hands-on host ran an install whose ``--version`` could not tell the new build from the old
one: the version is the same between releases. install.sh builds as root in the operator's clone,
where git refuses a plain ``rev-parse`` (the tree is another user's), and a root-owned
``_build.py`` left in the tree named the wrong commit. These tests run in-process, without a build
backend: the hook's logic is in plain functions, and git is a fake unless a test makes a real
repository of its own."""

from __future__ import annotations

import hashlib
import importlib.util
import os
import shutil
import subprocess
import sys
import zipfile
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import ModuleType
from typing import Any, Optional

import pytest

from dsql_fallback_replicator import __version__, version

ROOT = Path(__file__).resolve().parents[2]
COMMIT = "7f3e2a1c9b04"
SHORT = COMMIT[:7]              # the commit as dfr --version names it (git log's form)


def _load_hook() -> ModuleType:
    spec = importlib.util.spec_from_file_location("hatch_build_under_test", ROOT / "hatch_build.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


hatch_build = _load_hook()


class FakeGit:
    """git as the hook and the version module run it: answers, refuses, or is not installed."""

    def __init__(self, commit: Optional[str] = COMMIT, status: str = "", *, missing: bool = False,
                 needs_safe_directory: Optional[Path] = None) -> None:
        self.commit, self.status, self.missing = commit, status, missing
        self.needs_safe_directory = needs_safe_directory
        self.calls: list[list[str]] = []

    def __call__(self, argv: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        self.calls.append(list(argv))
        if self.missing:
            raise FileNotFoundError(2, "No such file or directory", "git")
        assert kwargs.get("timeout") and kwargs.get("capture_output") and kwargs.get("text")
        if self.needs_safe_directory is not None and f"safe.directory={self.needs_safe_directory}" not in argv:
            return subprocess.CompletedProcess(argv, 128, "", "fatal: detected dubious ownership in repository")
        words = argv[argv.index("-c") + 2:] if "-c" in argv else argv[1:]
        if words[:1] == ["rev-parse"]:
            if self.commit is None:
                return subprocess.CompletedProcess(argv, 128, "", "fatal: not a git repository")
            return subprocess.CompletedProcess(argv, 0, self.commit + "\n", "")
        if words[:1] == ["status"]:
            return subprocess.CompletedProcess(argv, 0, self.status, "")
        return subprocess.CompletedProcess(argv, 1, "", "unexpected")


def _recorded(commit: Optional[str] = COMMIT, dirty: bool = False, built: Optional[str] = "2026-12-02") -> ModuleType:
    module = ModuleType("dsql_fallback_replicator._build")
    exec(hatch_build.build_module({"COMMIT": commit, "DIRTY": dirty}, built=built or ""), module.__dict__)
    return module


# --------------------------------------------------------------------------- the version module


def test_an_installed_build_reads_its_build_file() -> None:
    info = version.read_build(root=None, recorded=_recorded())
    assert info == version.BuildInfo(version=__version__, commit=COMMIT, dirty=False, built="2026-12-02")
    assert version.build_id(info) == COMMIT
    # The 7 digits git log and GitHub show; the day is the detail's built row (decision 1 of the
    # 2026-12-18 redesign), the 12 digits the id the records and install.sh compare. The crash
    # file names it as --version does, with the day (one form wherever a person reads it).
    assert version.text(info) == f"dsql-fallback-replicator {__version__} (commit {SHORT})"
    assert version.report_text(info) == f"dsql-fallback-replicator {__version__} (commit {SHORT}, built 2026-12-02)"


def test_a_dirty_build_says_so() -> None:
    info = version.read_build(root=None, recorded=_recorded(dirty=True))
    assert version.build_id(info) == f"{COMMIT}+dirty"
    assert version.text(info) == f"dsql-fallback-replicator {__version__} (commit {SHORT}+dirty)"
    assert version.report_text(info) == (f"dsql-fallback-replicator {__version__} (commit {SHORT}+dirty, built "
                                         "2026-12-02)")


def test_without_a_build_file_or_a_checkout_the_build_is_unknown() -> None:
    """Said as a fact, not a fault: (commit not recorded), 52 columns, where (build unknown) was."""
    info = version.read_build(root=None, recorded=None)
    assert info.commit is None and version.build_id(info) is None
    assert version.text(info) == f"dsql-fallback-replicator {__version__} (commit not recorded)"
    assert version.report_text(info) == f"dsql-fallback-replicator {__version__} (commit not recorded)"
    nothing = version.read_build(root=None, recorded=_recorded(commit=None, dirty=True))
    assert version.build_id(nothing) is None and not nothing.dirty         # a build git did not answer


def test_a_checkout_asks_git_when_called(tmp_path: Path) -> None:
    (tmp_path / "pyproject.toml").write_text("")
    git = FakeGit()
    info = version.read_build(root=tmp_path, recorded=None, git=git)
    assert info == version.BuildInfo(version=__version__, commit=COMMIT, dirty=False, built=None)
    assert version.text(info) == f"dsql-fallback-replicator {__version__} (commit {SHORT})"
    assert version.report_text(info) == f"dsql-fallback-replicator {__version__} (commit {SHORT})"
    assert git.calls == [["git", "-c", f"safe.directory={tmp_path}", "rev-parse", "--short=12", "HEAD"],
                         ["git", "-c", f"safe.directory={tmp_path}", "status", "--porcelain", "--untracked-files=no"]]
    dirty = version.read_build(root=tmp_path, recorded=None, git=FakeGit(status=" M src/x.py\n"))
    assert version.build_id(dirty) == f"{COMMIT}+dirty"


def test_a_checkout_without_git_is_unknown(tmp_path: Path) -> None:
    for git in (FakeGit(missing=True), FakeGit(commit=None)):
        info = version.read_build(root=tmp_path, recorded=None, git=git)
        assert version.text(info) == f"dsql-fallback-replicator {__version__} (commit not recorded)"


def test_git_refusing_another_users_tree_is_answered_with_safe_directory(tmp_path: Path) -> None:
    """Root building in ssm-user's clone: without -c safe.directory git says dubious ownership."""
    git = FakeGit(needs_safe_directory=tmp_path)
    assert version.build_id(version.read_build(root=tmp_path, recorded=None, git=git)) == COMMIT
    assert hatch_build.build_info(tmp_path, git=git) == {"COMMIT": COMMIT, "DIRTY": False}
    assert all(call[1:3] == ["-c", f"safe.directory={tmp_path}"] for call in git.calls)


def test_a_stale_build_file_in_a_checkout_is_not_trusted(tmp_path: Path) -> None:
    """A root-owned _build.py of another commit left in the tree: git knows better. Only an
    unpacked sdist (PKG-INFO) keeps its own, and asks no git (another repository's, if any)."""
    stale = _recorded(commit="deadbeef0000", built="2026-01-01")
    assert version.build_id(version.read_build(root=tmp_path, recorded=stale, git=FakeGit())) == COMMIT
    (tmp_path / "PKG-INFO").write_text("Metadata-Version: 2.4\n")
    git = FakeGit()
    assert version.build_id(version.read_build(root=tmp_path, recorded=stale, git=git)) == "deadbeef0000"
    assert version.build_id(version.read_build(root=tmp_path, recorded=None, git=git)) is None
    assert git.calls == []


def test_the_checkout_root_is_found_only_in_a_src_layout(tmp_path: Path) -> None:
    package = tmp_path / "src" / "dsql_fallback_replicator"
    package.mkdir(parents=True)
    assert version.checkout_root(package) is None                       # no pyproject.toml
    (tmp_path / "pyproject.toml").write_text("")
    assert version.checkout_root(package) == tmp_path
    site = tmp_path / "lib" / "python3.11" / "site-packages" / "dsql_fallback_replicator"
    site.mkdir(parents=True)
    assert version.checkout_root(site) is None


def test_this_checkouts_build_is_its_head() -> None:
    """The tests run from a source checkout: build() asks git (once), as the editable install has
    no _build.py."""
    git = shutil.which("git")
    if git is None or version.checkout_root() is None:
        pytest.skip("not a git checkout")
    head = subprocess.run([git, "-c", f"safe.directory={ROOT}", "rev-parse", "--short=12", "HEAD"], cwd=ROOT,
                          capture_output=True, text=True, timeout=30)
    if head.returncode != 0:
        pytest.skip("git does not answer here")
    version.build.cache_clear()
    try:
        info = version.build()
        assert info.commit == head.stdout.strip() and info.built is None
        assert version.build() is info                                  # cached: git runs once
        assert version.text().startswith(f"dsql-fallback-replicator {__version__} (commit {info.commit[:7]}")
        assert version.build_id() in (info.commit, f"{info.commit}+dirty")
    finally:
        version.build.cache_clear()


def test_build_reads_the_packaged_build_file(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(version, "checkout_root", lambda package=None: None)
    monkeypatch.setitem(sys.modules, "dsql_fallback_replicator._build", _recorded())
    version.build.cache_clear()
    try:
        assert version.text() == f"dsql-fallback-replicator {__version__} (commit {SHORT})"
        assert version.build_id() == COMMIT
    finally:
        version.build.cache_clear()


def test_the_version_text_imports_nothing_heavy() -> None:
    """install.sh reads it through the venv's python before and after an upgrade."""
    code = ("import sys; from dsql_fallback_replicator import version; version.text(); "
            "heavy = ('boto3', 'botocore', 'psycopg', 'mysql', 'pydantic', 'yaml'); "
            "print(sorted(m for m in heavy if m in sys.modules))")
    done = subprocess.run([sys.executable, "-I", "-c", code], capture_output=True, text=True, timeout=60,
                          env={**os.environ, "PYTHONPATH": ""})
    assert done.returncode == 0, done.stderr
    assert done.stdout.strip() == "[]"


# --------------------------------------------------------------------------- the build hook


class Hook(hatch_build.CustomBuildHook):  # type: ignore[misc,valid-type]
    """The hook as hatchling would make it, for one target, without hatchling."""

    def __init__(self, root: Path, target: str) -> None:
        self._root, self._target = root, target

    @property
    def root(self) -> str:  # type: ignore[override]
        return str(self._root)

    @property
    def target_name(self) -> str:  # type: ignore[override]
        return self._target


def _fake_git_for_the_hook(monkeypatch: pytest.MonkeyPatch, git: FakeGit) -> None:
    real = hatch_build.build_info
    monkeypatch.setattr(hatch_build, "build_info", lambda root, git_=git: real(root, git=git_))


def test_the_build_file_text_round_trips() -> None:
    text = hatch_build.build_module({"COMMIT": COMMIT, "DIRTY": True}, built="2026-12-02")
    names: dict[str, Any] = {}
    exec(text, names)
    assert (names["COMMIT"], names["DIRTY"], names["BUILT"]) == (COMMIT, True, "2026-12-02")
    none: dict[str, Any] = {}
    exec(hatch_build.build_module({"COMMIT": None, "DIRTY": False}, built="2026-12-02"), none)
    assert none["COMMIT"] is None


def test_the_build_date_follows_source_date_epoch() -> None:
    assert hatch_build.built_today({"SOURCE_DATE_EPOCH": "1764651600"}) == "2025-12-02"
    assert len(hatch_build.built_today({})) == 10


def test_build_info_without_git_or_with_a_refusal(tmp_path: Path) -> None:
    assert hatch_build.build_info(tmp_path, git=FakeGit(missing=True)) == {"COMMIT": None, "DIRTY": False}
    assert hatch_build.build_info(tmp_path, git=FakeGit(commit=None)) == {"COMMIT": None, "DIRTY": False}
    assert hatch_build.build_info(tmp_path, git=FakeGit(status=" M x\n")) == {"COMMIT": COMMIT, "DIRTY": True}


@pytest.mark.parametrize(("target", "path"), [("wheel", "dsql_fallback_replicator/_build.py"),
                                              ("sdist", "src/dsql_fallback_replicator/_build.py")])
def test_the_hook_force_includes_a_temporary_build_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
                                                        target: str, path: str) -> None:
    _fake_git_for_the_hook(monkeypatch, FakeGit())
    hook = Hook(tmp_path, target)
    build_data: dict[str, Any] = {"force_include": {"/elsewhere/LICENSE": "LICENSE"}}
    hook.initialize("standard", build_data)
    written = [source for source, dest in build_data["force_include"].items() if dest == path]
    assert len(written) == 1 and build_data["force_include"]["/elsewhere/LICENSE"] == "LICENSE"
    source = Path(written[0])
    assert not source.is_relative_to(tmp_path)                    # nothing written into the tree
    names: dict[str, Any] = {}
    exec(source.read_text(), names)
    assert names["COMMIT"] == COMMIT and names["DIRTY"] is False and len(names["BUILT"]) == 10
    hook.finalize("standard", build_data, str(tmp_path / "out.whl"))
    assert not source.exists()


def test_an_editable_build_gets_no_build_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    git = FakeGit()
    _fake_git_for_the_hook(monkeypatch, git)
    build_data: dict[str, Any] = {"force_include": {}}
    Hook(tmp_path, "wheel").initialize("editable", build_data)
    assert build_data == {"force_include": {}} and git.calls == []


def test_the_hook_ignores_a_stale_build_file_without_pkg_info(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    stale = tmp_path / "src" / "dsql_fallback_replicator" / "_build.py"
    stale.parent.mkdir(parents=True)
    stale.write_text(hatch_build.build_module({"COMMIT": "deadbeef0000", "DIRTY": False}, built="2026-01-01"))
    _fake_git_for_the_hook(monkeypatch, FakeGit())
    hook = Hook(tmp_path, "wheel")
    build_data: dict[str, Any] = {}
    hook.initialize("standard", build_data)
    (source,) = [s for s, d in build_data["force_include"].items() if d == "dsql_fallback_replicator/_build.py"]
    assert Path(source) != stale and f"COMMIT = {COMMIT!r}" in Path(source).read_text()
    hook.finalize("standard", build_data, "")


def test_the_hook_trusts_an_sdists_own_build_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A wheel built from an unpacked sdist (PKG-INFO): its _build.py is the sdist's record."""
    kept = tmp_path / "src" / "dsql_fallback_replicator" / "_build.py"
    kept.parent.mkdir(parents=True)
    kept.write_text(hatch_build.build_module({"COMMIT": "abcdef012345", "DIRTY": False}, built="2026-11-30"))
    (tmp_path / "PKG-INFO").write_text("Metadata-Version: 2.4\n")
    git = FakeGit()
    _fake_git_for_the_hook(monkeypatch, git)
    build_data: dict[str, Any] = {}
    Hook(tmp_path, "wheel").initialize("standard", build_data)
    assert build_data["force_include"] == {str(kept): "dsql_fallback_replicator/_build.py"}
    assert git.calls == []
    kept.unlink()                                                  # an sdist without one: unknown, no git
    unknown: dict[str, Any] = {}
    hook = Hook(tmp_path, "wheel")
    hook.initialize("standard", unknown)
    (source,) = unknown["force_include"]
    assert "COMMIT = None" in Path(source).read_text() and git.calls == []
    hook.finalize("standard", unknown, "")


def test_the_hook_reads_a_real_repository_owned_by_this_user(tmp_path: Path) -> None:
    """The real git, in a repository of the test's own: the commit, then dirty after a change."""
    git = shutil.which("git")
    if git is None:
        pytest.skip("git is not installed")
    env = {**os.environ, "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1"}
    run = [git, "-c", "user.name=t", "-c", "user.email=t@example.invalid", "-c", "commit.gpgsign=false"]
    subprocess.run([git, "init", "-q", str(tmp_path)], check=True, env=env, timeout=30)
    (tmp_path / "f").write_text("1\n")
    subprocess.run([*run, "-C", str(tmp_path), "add", "f"], check=True, env=env, timeout=30)
    subprocess.run([*run, "-C", str(tmp_path), "commit", "-q", "-m", "one"], check=True, env=env, timeout=30)
    head = subprocess.run([git, "-C", str(tmp_path), "rev-parse", "--short=12", "HEAD"], capture_output=True,
                          text=True, check=True, env=env, timeout=30).stdout.strip()
    assert hatch_build.build_info(tmp_path) == {"COMMIT": head, "DIRTY": False}
    (tmp_path / "untracked").write_text("")                       # untracked files do not make it dirty
    assert hatch_build.build_info(tmp_path) == {"COMMIT": head, "DIRTY": False}
    (tmp_path / "f").write_text("2\n")
    assert hatch_build.build_info(tmp_path) == {"COMMIT": head, "DIRTY": True}
    assert version.from_git(tmp_path) == (head, True)


def _real_repository(git: str, path: Path, env: dict[str, str]) -> str:
    """A repository with one commit at ``path``; its 12-digit id."""
    run = [git, "-c", "user.name=t", "-c", "user.email=t@example.invalid", "-c", "commit.gpgsign=false"]
    subprocess.run([git, "init", "-q", str(path)], check=True, env=env, timeout=30)
    subprocess.run([*run, "-C", str(path), "commit", "-q", "--allow-empty", "-m", "one"], check=True, env=env,
                   timeout=30)
    return subprocess.run([git, "-C", str(path), "rev-parse", "--short=12", "HEAD"], capture_output=True, text=True,
                          check=True, env=env, timeout=30).stdout.strip()


def test_a_tree_without_git_inside_another_repository_is_not_that_ones_commit(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A source tree without .git (an archive unpacked in a home kept under git): git must not
    answer with the enclosing repository's commit. A GIT_DIR or GIT_INDEX_FILE in the environment
    (a build run from a git hook) does not point it elsewhere either."""
    git = shutil.which("git")
    if git is None:
        pytest.skip("git is not installed")
    env = {**os.environ, "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1"}
    for name in hatch_build.GIT_REDIRECTS:
        env.pop(name, None)
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", os.devnull)
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    outer = tmp_path / "home"
    _real_repository(git, outer, env)
    tree = outer / "dfr"
    (tree / "src" / "dsql_fallback_replicator").mkdir(parents=True)
    (tree / "pyproject.toml").write_text("")
    assert hatch_build.build_info(tree) == {"COMMIT": None, "DIRTY": False}
    assert version.from_git(tree) is None
    assert version.read_build(root=tree, recorded=None) == version.read_build(root=None, recorded=None)
    own = _real_repository(git, tmp_path / "own", env)
    monkeypatch.setenv("GIT_DIR", str(outer / ".git"))
    monkeypatch.setenv("GIT_INDEX_FILE", str(tmp_path / "elsewhere-index"))
    assert hatch_build.build_info(tmp_path / "own") == {"COMMIT": own, "DIRTY": False}
    assert version.from_git(tmp_path / "own") == (own, False)


def test_git_takes_no_optional_lock_in_the_tree(tmp_path: Path) -> None:
    """Root reading ssm-user's clone writes nothing into its .git (git status refreshes the index
    when it can take the lock)."""
    seen: list[dict[str, str]] = []

    def git(argv: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        seen.append(kwargs["env"])
        return FakeGit()(argv, **kwargs)

    assert hatch_build.build_info(tmp_path, git=git)["COMMIT"] == COMMIT
    assert version.from_git(tmp_path, git=git) == (COMMIT, False)
    assert len(seen) == 4
    for env in seen:
        assert env["GIT_OPTIONAL_LOCKS"] == "0" and env["GIT_CEILING_DIRECTORIES"] == str(tmp_path.resolve().parent)
        assert not set(env) & set(hatch_build.GIT_REDIRECTS)


def test_a_real_wheel_has_the_build_file(tmp_path: Path) -> None:
    """Optional: a real build with the installed hatchling (no network)."""
    pytest.importorskip("hatchling")
    uv = shutil.which("uv")
    if uv is None:
        pytest.skip("uv is not installed")
    done = subprocess.run([uv, "build", "--wheel", "--no-build-isolation", "--out-dir", str(tmp_path)], cwd=ROOT,
                          capture_output=True, text=True, timeout=300)
    assert done.returncode == 0, done.stderr
    (wheel,) = tmp_path.glob("dsql_fallback_replicator-*.whl")
    with zipfile.ZipFile(wheel) as archive:
        names = archive.namelist()
        assert "dsql_fallback_replicator/_build.py" in names
        assert not [name for name in names if "/_data/" in name or name.startswith("dsql_fallback_replicator/_data")]
        assert "COMMIT = " in archive.read("dsql_fallback_replicator/_build.py").decode()
    assert not (ROOT / "src" / "dsql_fallback_replicator" / "_build.py").exists()


# --------------------------------------------------------------------------- dfr --version --verbose

NOW = datetime(2026, 12, 3, 5, 30, tzinfo=timezone.utc)


def _installed(tmp_path: Path) -> tuple[Path, Path, Path]:
    """A wrapper, a unit and install.sh's record of both (``sha256  path``, as sha256sum writes it)."""
    wrapper, unit = tmp_path / "usr/local/bin/dfr", tmp_path / "etc/systemd/system/dsql-fallback-replicator.service"
    for path, body in ((wrapper, "#!/bin/sh\n"), (unit, "[Unit]\n")):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(body)
    record = tmp_path / "install.sha256"
    record.write_text("".join(f"{hashlib.sha256(path.read_bytes()).hexdigest()}  {path}\n" for path in (wrapper, unit)))
    return wrapper, unit, record


def _rows(text: str) -> dict[str, str]:
    """``detail()``'s rows by their label, a wrapped value joined."""
    rows: dict[str, str] = {}
    label = ""
    for line in text.splitlines()[1:]:
        if line[2:3] != " ":
            label, value = line[2:12].strip(), line[12:]
            rows[label] = value
        else:
            rows[label] += " " + line.strip()
    return rows


@pytest.fixture
def local(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, ...]]:
    """No real SQL client, no activity log, and no network: a socket raises (other24: local only)."""
    import socket

    from dsql_fallback_replicator import activity

    asked: list[tuple[str, ...]] = []

    def client(names: tuple[str, ...], **_: Any) -> str:
        asked.append(names)
        return {"psql": "16.4", "mysql": "mariadb 10.11.9"}[names[0]]

    def no_network(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("dfr --version --verbose made a network call")

    monkeypatch.setattr(version, "client_version", client)
    monkeypatch.setattr(activity, "setup_lines", lambda settings=None: [])
    monkeypatch.setattr(socket, "socket", no_network)
    monkeypatch.setattr(socket, "create_connection", no_network)
    return asked


def test_detail_names_the_parts_a_bug_report_needs(tmp_path: Path, local: list[tuple[str, ...]]) -> None:
    """other24 of the 2026-12-09 CLI benchmark: the build line, then python, the platform, the SQL
    clients, the admin shell's tools, the docs, and whether the wrapper and the unit are the ones
    install.sh recorded; within 76 columns, from local files and programs only."""
    wrapper, unit, record = _installed(tmp_path)
    docs = tmp_path / "docs"
    docs.mkdir()
    info = version.BuildInfo(version="0.1.0", commit=COMMIT, dirty=False, built="2026-12-02")
    text = version.detail(info, record=str(record), docs=str(docs), now=NOW)
    lines = text.splitlines()
    # The build's day on a row of its own: the build's, not the commit's (decision 1 of the
    # 2026-12-18 redesign).
    assert lines[:2] == [f"dsql-fallback-replicator 0.1.0 (commit {SHORT})", "  built     2026-12-02"]
    rows = _rows(text)
    assert list(rows) == ["built", "python", "platform", "psql", "mysql", "tools", "docs", "wrapper", "unit"]
    assert rows["psql"] == "16.4" and rows["mysql"] == "mariadb 10.11.9" and local == [("psql",), ("mysql", "mariadb")]
    from dsql_fallback_replicator.cli.surface import TOOLS_VERSION

    assert rows["tools"] == f"this host's {TOOLS_VERSION}; none for the admin shell yet"
    assert rows["docs"] == str(docs)
    assert rows["wrapper"] == f"{wrapper}: as installed"
    assert rows["unit"] == "dsql-fallback-replicator.service: as installed"
    assert all(len(line) <= 76 for line in lines if str(tmp_path) not in line)    # a path stays whole
    # Edited since the install, a drop-in, then gone.
    wrapper.write_text("#!/bin/sh\necho edited\n")
    (unit.parent / f"{unit.name}.d").mkdir()
    (unit.parent / f"{unit.name}.d" / "override.conf").write_text("[Service]\n")
    rows = _rows(version.detail(info, record=str(record), docs=str(tmp_path / "nowhere"), now=NOW))
    assert rows["wrapper"] == f"{wrapper}: changed since the install"
    assert rows["unit"] == "dsql-fallback-replicator.service: as installed; drop-ins: override.conf"
    assert rows["docs"] == f"{tmp_path / 'nowhere'} is missing"
    wrapper.unlink()
    assert _rows(version.detail(info, record=str(record), docs=str(docs), now=NOW))["wrapper"] == f"{wrapper}: missing"
    # An install before the record: said so, for both.
    text = version.detail(info, record=str(tmp_path / "none.sha256"), docs=str(docs), now=NOW)
    assert all(len(line) <= 76 for line in text.splitlines() if str(tmp_path) not in line)
    rows = _rows(text)
    assert rows["wrapper"] == f"{version.WRAPPER}: not recorded (installed before this version)"
    assert rows["unit"] == "dsql-fallback-replicator.service: not recorded (installed before this version)"


def test_a_build_without_its_day_has_no_built_row(tmp_path: Path, local: list[tuple[str, ...]]) -> None:
    """A source checkout's build records no day: no built row, and the line keeps +dirty."""
    info = version.BuildInfo(version="0.1.0", commit=COMMIT, dirty=True, built=None)
    text = version.detail(info, record=str(tmp_path / "none.sha256"), docs=str(tmp_path), now=NOW)
    assert text.splitlines()[0] == f"dsql-fallback-replicator 0.1.0 (commit {SHORT}+dirty)"
    assert list(_rows(text))[:2] == ["python", "platform"] and "built" not in _rows(text)


def test_a_crash_file_names_the_commit_as_version_does_and_the_day(monkeypatch: pytest.MonkeyPatch) -> None:
    """The crash file's version: line names the commit as dfr --version does (7 digits, the one
    form a person reads; the 12 are build_id's, for the records, JSON and install.sh), and the
    build's day."""
    from dsql_fallback_replicator import crash

    monkeypatch.setattr(version, "build", lambda: version.BuildInfo("0.1.0", COMMIT, False, "2026-12-02"))
    text = crash.report_text(ValueError("x"), now=NOW, config=None, command="dfr status")
    assert text.splitlines()[2] == f"version: dsql-fallback-replicator 0.1.0 (commit {SHORT}, built 2026-12-02)"
    monkeypatch.setattr(version, "build", lambda: version.BuildInfo("0.1.0", None, False, None))
    text = crash.report_text(ValueError("x"), now=NOW, config=None, command="dfr status")
    assert text.splitlines()[2] == "version: dsql-fallback-replicator 0.1.0 (commit not recorded)"


def test_detail_says_which_tools_the_admin_shell_wrote(monkeypatch: pytest.MonkeyPatch,
                                                       local: list[tuple[str, ...]]) -> None:
    """The tools this host prints (TOOLS_VERSION) and the newest activity line that wrote them (a
    preparation's or the tools-only block's, exit 0), with when; versions only, no advice (re-test
    Q-16: dfr says when to write them again)."""
    from dsql_fallback_replicator import activity
    from dsql_fallback_replicator.cli.surface import TOOLS_VERSION

    def line(form: str, tools: Optional[int], minutes: int, code: int = 0) -> activity.SetupLine:
        notes = (f"tools {tools}",) if tools is not None else ()
        return activity.SetupLine(NOW - timedelta(minutes=minutes), "ssm-user", form, notes, code)

    def tools(*lines: activity.SetupLine) -> str:
        monkeypatch.setattr(activity, "setup_lines", lambda settings=None: list(lines))
        return version.tools_line(NOW)

    host = f"this host's {TOOLS_VERSION}"
    assert tools(line("prepare", TOOLS_VERSION, 29)) == f"{host}; {TOOLS_VERSION} for the admin shell (05:01 UTC)"
    assert tools(line("prepare", TOOLS_VERSION, 90), line(activity.TOOLS_FORM, TOOLS_VERSION, 29),
                 line("clone", None, 5)) == f"{host}; {TOOLS_VERSION} for the admin shell (05:01 UTC)"
    assert tools(line("prepare", TOOLS_VERSION - 1, 29)) == (
        f"{host}; {TOOLS_VERSION - 1} for the admin shell (05:01 UTC)")
    assert tools(line("prepare", None, 60 * 24 + 29)) == f"{host}; older for the admin shell (2026-12-02 05:01 UTC)"
    assert tools(line("prepare", TOOLS_VERSION, 29, code=1)) == f"{host}; none for the admin shell yet"
    # A teardown's script fetched after them: none since (the admin shell may have removed
    # ~/dfr-setup), until a preparation writes them again; a fetch that failed fetched nothing.
    since = f"{host}; none for the admin shell since the teardown"
    assert tools(line("prepare", TOOLS_VERSION, 90), line("teardown", None, 29)) == since
    assert tools(line("prepare", TOOLS_VERSION, 90), line("teardown", None, 60),
                 line("prepare", TOOLS_VERSION, 29)) == f"{host}; {TOOLS_VERSION} for the admin shell (05:01 UTC)"
    assert tools(line("prepare", TOOLS_VERSION, 29), line("teardown", None, 5, code=2)) == (
        f"{host}; {TOOLS_VERSION} for the admin shell (05:01 UTC)")

    def unreadable(settings: Any = None) -> list[activity.SetupLine]:
        raise OSError("permission denied")

    monkeypatch.setattr(activity, "setup_lines", unreadable)
    assert version.tools_line(NOW) == f"{host}; the activity log cannot be read"


def test_the_tools_row_after_a_teardown_reads_the_log_as_written(tmp_path: Path,
                                                                 monkeypatch: pytest.MonkeyPatch) -> None:
    """The 2026-12-18 run's lines, read from the file: the preparation at 02:45 wrote tools 5,
    then the teardown's script was fetched (03:22, 05:09) and the admin shell removed ~/dfr-setup.
    The row named the 5 of 02:45; it now says none since the teardown."""
    from dsql_fallback_replicator import activity
    from dsql_fallback_replicator.cli.surface import TOOLS_VERSION

    rows = ["2026-12-18T02:45:12Z  root  setup --packed  → exit 0 · 0.3s · tools 5",
            "2026-12-18T02:53:40Z  root  setup clone --packed  → exit 0 · 0.3s · tools 5",
            "2026-12-18T03:20:37Z  ssm-user  teardown  → exit 0 · 1m 7s · host part done",
            "2026-12-18T03:22:03Z  root  setup teardown --packed  → exit 0 · 0.3s",
            "2026-12-18T05:09:10Z  root  setup teardown --packed  → exit 0 · 0.3s"]
    log = tmp_path / "activity.log"
    monkeypatch.setattr(activity.current, "path", str(log))
    now = datetime(2026, 12, 18, 6, 0, tzinfo=timezone.utc)
    host = f"this host's {TOOLS_VERSION}"
    log.write_text("".join(f"{row}\n" for row in rows[:3]))      # between the teardown's two parts
    assert version.tools_line(now) == f"{host}; 5 for the admin shell (02:45 UTC)"
    log.write_text("".join(f"{row}\n" for row in rows))
    assert version.tools_line(now) == f"{host}; none for the admin shell since the teardown"


def test_every_tools_row_is_one_line_of_76_columns(monkeypatch: pytest.MonkeyPatch) -> None:
    """Re-test Q-16: the row's continuation hung 2 columns past its value. Every form, another day's
    and a two-digit version included, now fits one row: no continuation."""
    from dsql_fallback_replicator import activity
    from dsql_fallback_replicator.cli import surface

    monkeypatch.setattr(surface, "TOOLS_VERSION", 12)
    forms: list[list[activity.SetupLine]] = [
        [activity.SetupLine(NOW - timedelta(days=1), "ssm-user", "prepare", notes, 0)]
        for notes in (("tools 11",), ("tools 12",), ())]
    forms.append([])
    forms.append([activity.SetupLine(NOW, "root", "teardown", (), 0)])
    for lines in forms:
        monkeypatch.setattr(activity, "setup_lines", lambda settings=None, lines=lines: list(lines))
        row = version._row("tools", version.tools_line(NOW))
        assert len(row) == 1 and len(row[0]) <= 76, row
    monkeypatch.setattr(activity, "setup_lines", lambda settings=None: [])
    assert version._row("tools", version.tools_line(NOW)) == [
        "  tools     this host's 12; none for the admin shell yet"]


@pytest.mark.parametrize(("said", "shown"), [
    ("psql (PostgreSQL) 16.4", "16.4"),
    ("mysql  Ver 15.1 Distrib 10.11.9-MariaDB, for Linux (aarch64) using  EditLine wrapper", "mariadb 10.11.9"),
    ("mysql  Ver 8.0.36 for Linux on x86_64 (MySQL Community Server - GPL)", "8.0.36"),
])
def test_a_clients_version_is_its_number(said: str, shown: str) -> None:
    def runner(argv: list[str], **kwargs: Any) -> "subprocess.CompletedProcess[str]":
        assert argv[1:] == ["--version"] and kwargs["timeout"] == version.CLIENT_TIMEOUT
        return subprocess.CompletedProcess(argv, 0, said + "\n", "")

    assert version.client_version(("psql",), runner=runner, which=lambda name: f"/usr/bin/{name}") == shown


def test_a_missing_client_says_dfr_shell_needs_it() -> None:
    assert version.client_version(("mysql", "mariadb"), which=lambda name: None) == "not installed (dfr shell needs it)"


def test_a_client_that_does_not_answer_is_left_after_its_timeout(tmp_path: Path,
                                                                 monkeypatch: pytest.MonkeyPatch) -> None:
    """A client that hangs (a broken install, a wrapper waiting on a terminal) costs the timeout,
    not the report."""
    import time

    stub = tmp_path / "psql"
    stub.write_text("#!/bin/sh\nsleep 5\n")
    stub.chmod(0o755)
    monkeypatch.setattr(version, "CLIENT_TIMEOUT", 0.5)
    started = time.monotonic()
    assert version.client_version(("psql",), which=lambda name: str(stub)) == "did not answer in 0.5s"
    assert time.monotonic() - started < 3


def test_version_verbose_prints_the_detail_and_version_alone_is_as_it_was(monkeypatch: pytest.MonkeyPatch,
                                                                          capsys: pytest.CaptureFixture[str]) -> None:
    """--version exits at once with its one line, byte for byte; with --verbose or -v (before or
    after it, or the hidden word version) the detail."""
    from dsql_fallback_replicator.cli.main import main

    monkeypatch.setattr(version, "detail", lambda *args, **kwargs: "DETAIL")
    for argv in (["--version", "--verbose"], ["--verbose", "--version"], ["-v", "--version"], ["version", "-v"],
                 ["prod.yaml", "--version", "--verbose"]):
        with pytest.raises(SystemExit) as stop:
            main(argv)
        assert stop.value.code == 0 and capsys.readouterr().out == "DETAIL\n", argv
    for argv in (["--version"], ["version"], ["--version", "status", "--verbose"]):
        with pytest.raises(SystemExit) as stop:
            main(argv)
        assert stop.value.code == 0 and capsys.readouterr().out == version.text() + "\n", argv


def test_a_bug_asks_for_the_detail() -> None:
    """other24: a bug's error ends with the command whose output its report attaches."""
    from dsql_fallback_replicator import crash
    from dsql_fallback_replicator.errors import ReplicatorError
    from dsql_fallback_replicator.runnable import Command

    err = crash.bug(ReplicatorError("unexpected internal error: a bug in dfr"), crash.Written("/var/log/x.txt"),
                    write=False, stands=Command("dfr"))
    assert [command.text for command in err.commands] == ["dfr --version --verbose"]
