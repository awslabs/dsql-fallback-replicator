# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``dfr configure --rehearsal NAME`` (the benchmark review of 2026-12-09, other3; batch D, D13):
NAME.yaml next to the service's file, from config.yaml's own values (never config.d's), with
another target, no SNS topic and a namespace of its own; shown, asked ``yes``, written 0640 with
NAME.d/ 0750, never over a file, and refused while the service or a background resync runs."""

from __future__ import annotations

import copy
import io
import shutil
import stat
import tempfile
from collections.abc import Iterator
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

import pytest
import yaml

from dsql_fallback_replicator import activity, systemd
from dsql_fallback_replicator.cli import config_cmd, configure_cmd
from dsql_fallback_replicator.cli.main import parse_args
from dsql_fallback_replicator.cli.output import format_error
from dsql_fallback_replicator.cli.prompt import Gate
from dsql_fallback_replicator.config.model import ReplicatorConfig
from dsql_fallback_replicator.errors import ConfigError
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.runnable import HOST_CONFIG

from .conftest import _MINIMAL
from .runnable_checks import rendered_problems

ETC = "/etc/dsql-fallback-replicator"
HOST = "orders-fallback.cluster-abc123.ap-northeast-2.rds.amazonaws.com"
TOPIC = "arn:aws:sns:ap-northeast-2:111122223333:dfr-alerts"
CLONE_SECRET = "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:dfr-clone-ZyXwVu"
NOW = datetime(2026, 12, 12, 4, 0, tzinfo=timezone.utc)


class Terminal(io.StringIO):
    def isatty(self) -> bool:
        return True


@pytest.fixture
def etc() -> Iterator[Path]:
    """A directory as long as the service's, so that the screens wrap as they do on the host."""
    root = Path(tempfile.mkdtemp(prefix="dfr-configure-t-", dir="/tmp"))
    assert len(str(root)) == len(ETC)
    try:
        yield root
    finally:
        shutil.rmtree(root)


@pytest.fixture(autouse=True)
def _quiet(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(config_cmd, "unit_phase", lambda: "never")
    monkeypatch.setattr(config_cmd, "replication_started", lambda cfg, environ, **kw: None)
    monkeypatch.setattr(configure_cmd, "_is_root", lambda: False)
    monkeypatch.setattr(activity, "_notes", [])
    activity.configure(None, False)


def service_data() -> dict[str, Any]:
    data = copy.deepcopy(_MINIMAL)
    data["target"]["host"] = HOST
    data["target"]["clone_of"] = "orders"
    data["observability"] = {"activity_log": None, "sns_topic_arn": TOPIC}
    data["baseline"] = {"start": "at-timestamp", "cutover_at": "2026-12-01T00:00:00Z"}
    return data


@pytest.fixture
def service(etc: Path) -> Path:
    """The service's config.yaml, and its config.d/50-clone.yaml (the clone script's: its secret
    and cutover_at), which must not reach the rehearsal's file."""
    path = etc / "config.yaml"
    path.write_text(yaml.safe_dump(service_data(), sort_keys=False))
    path.chmod(0o640)
    (etc / "config.d").mkdir()
    (etc / "config.d" / "50-clone.yaml").write_text(yaml.safe_dump(
        {"target": {"credentials": {"secret_arn": CLONE_SECRET}},
         "baseline": {"cutover_at": "2026-12-11T05:00:00Z"}}))
    return path


def none_running(unit: str) -> Optional[systemd.UnitState]:
    return None


def unit(active: str) -> systemd.UnitState:
    return systemd.UnitState("loaded", active, "running" if active == "active" else "dead", "success", None,
                             None, 0, None, None, "enabled")


def run(service: Path, *, mode: str = "ask", typed: str = "yes\n", name: str = "rehearsal",
        config: Optional[str] = None, read_unit: Any = none_running) -> tuple[int, str]:
    out = Terminal()
    code = configure_cmd.run_rehearsal(name, out, config=config or str(service), service=service,
                                       gate=Gate(mode, Terminal(typed), out), environ={}, read_unit=read_unit,
                                       now=NOW)
    return code, out.getvalue()


def refused(service: Path, **kwargs: Any) -> str:
    with pytest.raises(ConfigError) as error:
        run(service, **kwargs)
    assert error.value.exit_code == ExitCode.CONFIG_ERROR
    text = format_error(error.value)
    assert rendered_problems(text, tolerate=()) == [], text
    return " ".join(text.split())


# --------------------------------------------------------------------------- the file


def test_the_rehearsal_s_values_are_config_yaml_s_with_its_separations() -> None:
    data = service_data()
    cfg = ReplicatorConfig.model_validate(data)
    derived = configure_cmd.rehearsal_data(data, cfg, "rehearsal")
    assert derived["target"]["host"] == "orders-rehearsal.cluster-abc123.ap-northeast-2.rds.amazonaws.com"
    assert derived["target"]["clone_of"] == "orders"
    assert "sns_topic_arn" not in derived["observability"]
    assert derived["observability"]["cloudwatch_namespace"] == f"{cfg.observability.cloudwatch_namespace}/rehearsal"
    # No cutover_at, nor the start that needs it: the rehearsal clone's script writes both.
    assert "baseline" not in derived
    # The rest is config.yaml's own, its credentials too (the rehearsal clone's script reads them
    # to know which secret to replace in NAME.d/50-clone.yaml); the input is never changed.
    assert derived["target"]["credentials"] == data["target"]["credentials"]
    assert data == service_data()
    ReplicatorConfig.model_validate(derived)


@pytest.mark.parametrize(("name", "says"), [
    ("x" * 57, "would be 64 characters: RDS takes 63 at most"),
    ("a_b", "is no RDS name"),
    ("r-", "is no RDS name"),
    ("fallback", "is the service's target"),
])
def test_a_rehearsal_target_rds_cannot_name_is_refused(name: str, says: str) -> None:
    data = service_data()
    data["target"]["host"] = "orders-fallback.cluster-abc123.ap-northeast-2.rds.amazonaws.com"
    cfg = ReplicatorConfig.model_validate(data)
    with pytest.raises(ConfigError) as error:
        configure_cmd.rehearsal_data(data, cfg, name)
    assert says in error.value.what


def test_a_rehearsal_needs_an_original() -> None:
    data = service_data()
    del data["target"]["clone_of"]
    with pytest.raises(ConfigError) as error:
        configure_cmd.rehearsal_data(data, ReplicatorConfig.model_validate(data), "rehearsal")
    assert "needs target.clone_of" in error.value.what


# --------------------------------------------------------------------------- the command


def test_it_shows_the_file_asks_yes_and_writes_it_0640_with_its_drop_in_directory(service: Path) -> None:
    code, screen = run(service)
    assert code == 0, screen
    path, drop_ins = service.with_name("rehearsal.yaml"), service.with_name("rehearsal.d")
    assert stat.S_IMODE(path.stat().st_mode) == 0o640 and not path.is_symlink()
    assert drop_ins.is_dir() and stat.S_IMODE(drop_ins.stat().st_mode) == 0o750 and not any(drop_ins.iterdir())
    text = screen.replace(str(service.parent), ETC)
    assert f"would write {ETC}/rehearsal.yaml (a new file;" in " ".join(text.split())
    assert "observability.sns_topic_arn         (empty: no notices from a rehearsal)" in text
    # The one question form (conventions §4), then the skeleton: line 1, one next: (bare dfr for it).
    assert "Type yes to write rehearsal.yaml (Enter cancels): " in text
    assert text.endswith("(Enter cancels): done: the rehearsal's configuration is written: rehearsal.yaml\n"
                         "\n"
                         "next: [host] see what is left to do:\n"
                         "    dfr --config rehearsal\n"), text
    assert rendered_problems(screen, tolerate=()) == [], screen
    # config.d's values never reach it; config.yaml is as it was.
    written = path.read_text()
    assert CLONE_SECRET not in written and "2026-12-11T05:00:00Z" not in written and TOPIC not in written
    assert "2026-12-01T00:00:00Z" not in written
    assert yaml.safe_load(service.read_text()) == service_data()
    loaded = yaml.safe_load(written)
    assert loaded["target"]["host"].startswith("orders-rehearsal.")
    assert written.startswith("# dsql-fallback-replicator ") and "dfr --config rehearsal runs with it" in written


def test_no_writes_nothing(service: Path) -> None:
    code, screen = run(service, typed="no\n")
    assert code == 0
    assert not service.with_name("rehearsal.yaml").exists() and not service.with_name("rehearsal.d").exists()
    # The conventions' cancel, with the command to run it again.
    assert screen.endswith('cancelled: nothing changed (got "no", not yes)\n\n'
                           "next: [host] to go ahead after all, run it again:\n"
                           "    dfr configure --rehearsal rehearsal\n"), screen


def test_without_a_terminal_it_shows_the_file_and_exits_2(service: Path) -> None:
    """No --yes: a new file is asked for, in a terminal (the task's rule for a new write)."""
    code, screen = run(service, mode="preview")
    assert code == 2
    text = " ".join(screen.split())
    assert text.startswith(f"dfr 0.1.0 configure: {service} dry run: nothing changed (no terminal to ask in) "
                           "dfr configure would write")
    assert text.endswith("next: [host] run it in a terminal: dfr configure --rehearsal rehearsal")
    assert not service.with_name("rehearsal.yaml").exists() and not service.with_name("rehearsal.d").exists()
    assert rendered_problems(screen, tolerate=()) == [], screen


def test_it_never_writes_over_a_file_or_a_drop_in_directory(service: Path) -> None:
    path = service.with_name("rehearsal.yaml")
    path.write_text("# an operator's\n")
    error = refused(service)
    assert error.startswith("error: rehearsal.yaml is there already: dfr never writes over it")
    assert error.endswith(" dfr --config rehearsal")
    assert path.read_text() == "# an operator's\n"
    path.unlink()
    path.symlink_to(service)
    assert "is there already" in refused(service)
    path.unlink()
    service.with_name("rehearsal.d").mkdir()
    error = refused(service)
    assert error.startswith("error: rehearsal.d/ is there already: its drop-ins would apply over the new file")
    assert not path.exists()


@pytest.mark.parametrize("busy", [systemd.UNIT, systemd.RESYNC_UNIT])
@pytest.mark.parametrize("active", ["active", "activating", "deactivating"])
def test_it_refuses_while_the_service_or_a_resync_runs(service: Path, busy: str, active: str) -> None:
    """A rehearsal reads the service's stream on the same host: its file is written before the cut
    over, never while the service or a background resync runs (the task's rule for a new write)."""
    asked: list[str] = []

    def read_unit(name: str) -> Optional[systemd.UnitState]:
        asked.append(name)
        return unit(active) if name == busy else unit("inactive")

    error = refused(service, read_unit=read_unit)
    if busy == systemd.UNIT:
        assert error.startswith("error: the service is running: a rehearsal's file is written before the cut over")
        # Never dfr stop: the service runs after the cut over, which a rehearsal comes before.
        assert error.endswith(" dfr status") and "dfr stop" not in error and "dfr start" not in error
    else:
        assert error.startswith(f"error: a resync is running ({systemd.RESYNC_UNIT})")
        assert error.endswith(" dfr status")
    assert not service.with_name("rehearsal.yaml").exists() and not service.with_name("rehearsal.d").exists()
    assert systemd.UNIT in asked


@pytest.mark.parametrize("name", ["config", "../x", "-h", "_x", "a b", "x" * 65, ""])
def test_a_name_dfr_config_does_not_take_is_refused_before_anything_is_read(service: Path, name: str) -> None:
    error = refused(service, name=name)
    assert error.startswith("error: configure --rehearsal takes a name of letters, digits, _ and -")
    assert sorted(p.name for p in service.parent.iterdir()) == ["config.d", "config.yaml"]


def test_it_runs_with_the_service_s_file_only(service: Path) -> None:
    other = service.with_name("rehearsal.yaml")
    error = refused(service, config=str(service.with_name("other.yaml")))
    assert error.startswith("error: configure --rehearsal writes a rehearsal's file from the service's configuration")
    assert error.endswith(" dfr configure --rehearsal rehearsal")
    assert not other.exists()


def test_the_option_is_configure_s_and_not_with_example(capsys: pytest.CaptureFixture[str]) -> None:
    assert parse_args([HOST_CONFIG, "configure", "--rehearsal", "r2"]).rehearsal == "r2"
    assert parse_args([HOST_CONFIG, "configure"]).rehearsal is None
    with pytest.raises(SystemExit):
        parse_args([HOST_CONFIG, "configure", "--example", "--rehearsal", "r2"])
    assert "not allowed with argument" in capsys.readouterr().err


# --------------------------------------------------------------------------- its own password variables (D-SAFE-1)


def with_passwords(data: dict[str, Any]) -> dict[str, Any]:
    data["target"]["credentials"] = {"username": "dfr_app", "password_env": "DFR_TARGET_PASSWORD"}
    data["target"]["admin_credentials"] = {"username": "dfr_admin", "password_env": "DFR_ADMIN_PASSWORD"}
    return data


def test_a_rehearsal_s_password_variables_are_its_own() -> None:
    """Both files read the one environment file: the rehearsal's variables are the service's with
    _NAME after them, so that set-password under --config NAME never writes the service's."""
    data = with_passwords(service_data())
    derived = configure_cmd.rehearsal_data(data, ReplicatorConfig.model_validate(data), "dry-run")
    assert derived["target"]["credentials"] == {"username": "dfr_app", "password_env": "DFR_TARGET_PASSWORD_DRY_RUN"}
    assert derived["target"]["admin_credentials"]["password_env"] == "DFR_ADMIN_PASSWORD_DRY_RUN"
    assert data == with_passwords(service_data())
    ReplicatorConfig.model_validate(derived)


def test_its_screens_name_its_own_variables_and_the_command_that_writes_each(etc: Path) -> None:
    path = etc / "config.yaml"
    path.write_text(yaml.safe_dump(with_passwords(service_data()), sort_keys=False))
    code, screen = run(path)
    assert code == 0, screen
    assert rendered_problems(screen, tolerate=()) == [], screen
    text = screen.replace(str(etc), ETC)
    folded = " ".join(text.split())
    assert ("target.credentials.password_env DFR_TARGET_PASSWORD_REHEARSAL (its own: dfr --config rehearsal "
            "config set-password DFR_TARGET_PASSWORD_REHEARSAL writes it)") in folded
    assert "target.admin_credentials.password_env DFR_ADMIN_PASSWORD_REHEARSAL (its own:" in folded
    assert ("the clone orders-rehearsal must be new in this account and Region: the rehearsal clone's script "
            "stops at one there already that is not tagged as the fallback of orders") in folded
    # One next: (conventions §3), the first variable's command alone: a block of two would paste the
    # second command as the first one's password. The preview's rows name the command of each.
    assert text.endswith(
        "done: the rehearsal's configuration is written: rehearsal.yaml\n"
        "\n"
        "next: [host] write the password it logs in with:\n"
        "    dfr --config rehearsal config set-password DFR_TARGET_PASSWORD_REHEARSAL\n"), text
    written = yaml.safe_load(etc.joinpath("rehearsal.yaml").read_text())
    assert written["target"]["credentials"]["password_env"] == "DFR_TARGET_PASSWORD_REHEARSAL"
