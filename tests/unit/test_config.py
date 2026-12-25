# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

from datetime import timezone
from pathlib import Path
from typing import Any, Optional

import pytest
import yaml
from pydantic import BaseModel

from dsql_fallback_replicator.config import ReplicatorConfig, load_config
from dsql_fallback_replicator.config.layers import SEE_EACH_PROBLEM
from dsql_fallback_replicator.config.model import (
    BaselineConfig,
    ConcurrencyConfig,
    RollbackConfig,
    PolicyConfig,
)
from dsql_fallback_replicator.errors import ConfigError
from dsql_fallback_replicator.runnable import program_command
from dsql_fallback_replicator.exit_codes import ExitCode

from dsql_fallback_replicator.config.loader import write_hint

from .conftest import KINESIS_ARN, _MINIMAL
from .runnable_checks import parser_commands, problems
from .test_runnable import problems_in


def write(tmp_path: Path, data: dict[str, Any]) -> Path:
    path = tmp_path / "dfr.yaml"
    path.write_text(yaml.safe_dump(data), encoding="utf-8")
    return path


def config_error(data: dict[str, Any], tmp_path: Path) -> ConfigError:
    with pytest.raises(ConfigError) as caught:
        load_config(write(tmp_path, data), environ={})
    return caught.value


def required_paths(model: type[BaseModel], prefix: str = "") -> set[str]:
    """Required inputs, counting a required section with no required fields as one input."""
    paths: set[str] = set()
    for name, field in model.model_fields.items():
        if not field.is_required():
            continue
        path = f"{prefix}{name}"
        nested = field.annotation if isinstance(field.annotation, type) and issubclass(field.annotation, BaseModel) else None
        inner = required_paths(nested, f"{path}.") if nested else set()
        paths |= inner or {path}
    return paths


# ---------------------------------------------------------------- required inputs (1-3)


def test_at_most_five_required_inputs() -> None:
    """source.cdc_stream_id is no longer one: init finds the CDC stream by its Kinesis stream."""
    assert required_paths(ReplicatorConfig) == {
        "source.cluster_id",
        "source.kinesis_stream_arn",
        "target.engine",
        "target.host",
        "target.credentials",
    }


def test_minimal_config_loads_with_conservative_defaults(minimal: dict[str, Any], tmp_path: Path) -> None:
    cfg = load_config(write(tmp_path, minimal), environ={})
    assert cfg.source.effective_region == "ap-northeast-2"
    assert cfg.source.effective_endpoint == "exampleclusterid0123456789.dsql.ap-northeast-2.on.aws"
    assert cfg.target.effective_port == 5432
    assert cfg.target.database == "postgres"
    assert cfg.policy == PolicyConfig()
    assert cfg.policy.lossy == "fail" and cfg.policy.zero_date == "fail" and cfg.policy.triggers == "drop-and-restore"
    assert cfg.policy.dlq_threshold.count == 10
    assert cfg.concurrency == ConcurrencyConfig()
    assert cfg.concurrency.workers == 4 and cfg.concurrency.batch_rows == 500
    assert cfg.baseline == BaselineConfig() and cfg.baseline.mode == "declared"
    assert cfg.rollback == RollbackConfig()
    assert cfg.lease.ttl_seconds == 60
    assert cfg.source.min_retention_hours == 168


def test_mysql_default_port(minimal: dict[str, Any], tmp_path: Path) -> None:
    minimal["target"]["engine"] = "aurora-mysql"
    assert load_config(write(tmp_path, minimal), environ={}).target.effective_port == 3306


@pytest.mark.parametrize(
    ("section", "key"),
    [
        ("source", "cluster_id"),
        ("source", "kinesis_stream_arn"),
        ("target", "engine"),
        ("target", "host"),
        ("target", "credentials"),
    ],
)
def test_each_missing_required_input_is_named(
    minimal: dict[str, Any], tmp_path: Path, section: str, key: str
) -> None:
    del minimal[section][key]
    err = config_error(minimal, tmp_path)
    assert err.exit_code == ExitCode.CONFIG_ERROR
    assert f"{section}.{key}: required value is missing" in (err.why or "")
    # E9: dfr config shows each problem with its line and the edit; the program with this file.
    assert err.commands == (program_command(str(tmp_path / "dfr.yaml"), "config"),)
    assert err.action == SEE_EACH_PROBLEM == "see each problem with its line and the edit that fixes it"


def test_all_problems_are_reported_at_once(minimal: dict[str, Any], tmp_path: Path) -> None:
    del minimal["source"]["cluster_id"]
    minimal["concurrency"] = {"workers": 0}
    why = config_error(minimal, tmp_path).why or ""
    assert "source.cluster_id" in why
    assert "concurrency.workers" in why


def test_empty_required_value_reads_as_missing(minimal: dict[str, Any], tmp_path: Path) -> None:
    minimal["source"]["cluster_id"] = None  # what an unfilled example file produces
    assert "source.cluster_id: required value is missing" in (config_error(minimal, tmp_path).why or "")


# ---------------------------------------------------------------- validation rules


def test_unknown_key_is_rejected(minimal: dict[str, Any], tmp_path: Path) -> None:
    minimal["policy"] = {"lossey": "null"}
    assert "policy.lossey: unknown key; did you mean policy.lossy?" in (config_error(minimal, tmp_path).why or "")


def test_bad_kinesis_arn(minimal: dict[str, Any], tmp_path: Path) -> None:
    minimal["source"]["kinesis_stream_arn"] = "dfr-cdc"
    assert "source.kinesis_stream_arn" in (config_error(minimal, tmp_path).why or "")


def test_region_must_match_kinesis_arn(minimal: dict[str, Any], tmp_path: Path) -> None:
    minimal["source"]["region"] = "us-east-1"
    why = config_error(minimal, tmp_path).why or ""
    assert "differs from the Region in kinesis_stream_arn" in why


def test_reader_endpoint_is_rejected(minimal: dict[str, Any], tmp_path: Path) -> None:
    minimal["target"]["host"] = "app.cluster-ro-c1a2b3.ap-northeast-2.rds.amazonaws.com"
    assert "reader endpoint" in (config_error(minimal, tmp_path).why or "")


@pytest.mark.parametrize(
    ("credentials", "message"),
    [
        ({}, "set exactly one of secret_arn, iam_auth, password_env"),
        ({"secret_arn": "x", "iam_auth": True}, "must look like arn:aws:secretsmanager"),
        (
            {"iam_auth": True, "password_env": "PW", "username": "u"},
            "set exactly one of secret_arn, iam_auth, password_env (got: iam_auth, password_env)",
        ),
        ({"iam_auth": True}, "username is required with iam_auth"),
        ({"password_env": "PW"}, "username is required with password_env"),
    ],
)
def test_credentials_need_exactly_one_method(
    minimal: dict[str, Any], tmp_path: Path, credentials: dict[str, Any], message: str
) -> None:
    minimal["target"]["credentials"] = credentials
    assert message in (config_error(minimal, tmp_path).why or "")


def test_username_conflicts_with_secret(minimal: dict[str, Any], tmp_path: Path) -> None:
    minimal["target"]["credentials"]["username"] = "dfr"
    assert "username comes from the secret" in (config_error(minimal, tmp_path).why or "")


def test_removed_settings_load_at_their_defaults_and_refuse_otherwise(minimal: dict[str, Any], tmp_path: Path) -> None:
    """An example configuration generated by an earlier version still has them (D60)."""
    old = {**minimal, "observability": {"prometheus": {"enabled": False, "bind": "127.0.0.1", "port": 9108}},
           "evidence": {"apply_log": False, "apply_log_retention_hours": 24}}
    load_config(write(tmp_path, old), environ={})
    old["evidence"] = {"apply_log": True}
    assert "evidence.apply_log was removed" in (config_error(old, tmp_path).why or "")
    old["evidence"] = {}
    old["observability"] = {"prometheus": {"enabled": True}}
    assert "Prometheus endpoint was never available" in (config_error(old, tmp_path).why or "")


def test_at_timestamp_requires_cutover_time(minimal: dict[str, Any], tmp_path: Path) -> None:
    minimal["baseline"] = {"start": "at-timestamp"}
    assert "requires cutover_at" in (config_error(minimal, tmp_path).why or "")


def test_cutover_time_needs_timezone(minimal: dict[str, Any], tmp_path: Path) -> None:
    path = tmp_path / "dfr.yaml"
    path.write_text(yaml.safe_dump(minimal) + "baseline:\n  cutover_at: '2026-11-01T09:00:00'\n")
    with pytest.raises(ConfigError) as caught:
        load_config(path, environ={})
    assert "2026-11-01T09:00:00 has no timezone: add one" in (caught.value.why or "")


def test_cutover_time_is_normalized_to_utc(minimal: dict[str, Any], tmp_path: Path) -> None:
    minimal["baseline"] = {"start": "at-timestamp", "cutover_at": "2026-11-01T18:00:00+09:00"}
    cutover = load_config(write(tmp_path, minimal), environ={}).baseline.cutover_at
    assert cutover is not None and cutover.tzinfo == timezone.utc and cutover.hour == 9


def test_batches_must_fit_in_memory(minimal: dict[str, Any], tmp_path: Path) -> None:
    minimal["concurrency"] = {"workers": 64, "batch_bytes": 256 * 1024 * 1024}
    assert "exceeds half of memory_limit_bytes" in (config_error(minimal, tmp_path).why or "")


def test_table_keys_must_be_schema_dot_table(minimal: dict[str, Any], tmp_path: Path) -> None:
    minimal["mapping"] = {"exclude_tables": ["orders"]}
    assert "must be written as schema.table" in (config_error(minimal, tmp_path).why or "")


def test_log_level_is_case_insensitive(minimal: dict[str, Any], tmp_path: Path) -> None:
    minimal["observability"] = {"log_level": "debug"}
    assert load_config(write(tmp_path, minimal), environ={}).observability.log_level == "DEBUG"


def test_config_is_immutable(minimal: dict[str, Any], tmp_path: Path) -> None:
    cfg = load_config(write(tmp_path, minimal), environ={})
    with pytest.raises(Exception):
        cfg.concurrency.workers = 8  # type: ignore[misc]


# ---------------------------------------------------------------- warnings


def test_mysql_iam_auth_is_flagged_as_unverified(minimal: dict[str, Any], tmp_path: Path) -> None:
    minimal["target"]["engine"] = "aurora-mysql"
    minimal["target"]["credentials"] = {"iam_auth": True, "username": "dfr_run"}
    cfg = load_config(write(tmp_path, minimal), environ={})
    assert any("not verified" in w for w in cfg.warnings())


def test_an_empty_trigger_policy_of_an_earlier_configuration_means_the_default(minimal: dict[str, Any],
                                                                              tmp_path: Path) -> None:
    minimal["policy"] = {"triggers": None}
    assert load_config(write(tmp_path, minimal), environ={}).policy.triggers == "drop-and-restore"


@pytest.mark.parametrize("removed", ["keep", "guard-variable"])
def test_removed_trigger_policies_are_refused(minimal: dict[str, Any], tmp_path: Path, removed: str) -> None:
    """Triggers firing for replicated changes would apply an effect twice: DSQL's CDC records already carry it."""
    minimal["policy"] = {"triggers": removed}
    error = config_error(minimal, tmp_path)
    assert "no longer supported" in (error.why or "") and "policy.triggers" in (error.why or "")


def test_no_warnings_for_recommended_setup(minimal: dict[str, Any], tmp_path: Path) -> None:
    assert load_config(write(tmp_path, minimal), environ={}).warnings() == []


# ---------------------------------------------------------------- overrides and precedence


def test_precedence_file_then_environment_then_set(minimal: dict[str, Any], tmp_path: Path) -> None:
    minimal["concurrency"] = {"workers": 1, "batch_rows": 100}
    minimal["lease"] = {"ttl_seconds": 30}
    path = write(tmp_path, minimal)
    environ = {"DFR__CONCURRENCY__WORKERS": "2", "DFR__CONCURRENCY__BATCH_ROWS": "200"}
    cfg = load_config(path, environ=environ, overrides=["concurrency.workers=3"])
    assert cfg.concurrency.workers == 3  # --set beats environment
    assert cfg.concurrency.batch_rows == 200  # environment beats file
    assert cfg.lease.ttl_seconds == 30  # file beats default


def test_environment_creates_missing_sections(minimal: dict[str, Any], tmp_path: Path) -> None:
    environ = {"DFR__OBSERVABILITY__LOG_LEVEL": "debug", "DFR_TEST_PG_DSN": "ignored"}
    cfg = load_config(write(tmp_path, minimal), environ=environ)
    assert cfg.observability.log_level == "DEBUG"


def test_environment_can_supply_required_values(minimal: dict[str, Any], tmp_path: Path) -> None:
    del minimal["source"]["cluster_id"]
    cfg = load_config(write(tmp_path, minimal), environ={"DFR__SOURCE__CLUSTER_ID": "fromenv"})
    assert cfg.source.cluster_id == "fromenv"


def test_override_values_are_not_reinterpreted_as_yaml(minimal: dict[str, Any], tmp_path: Path) -> None:
    cfg = load_config(write(tmp_path, minimal), environ={}, overrides=["source.cluster_id=on"])
    assert cfg.source.cluster_id == "on"


def test_override_typo_is_reported(minimal: dict[str, Any], tmp_path: Path) -> None:
    with pytest.raises(ConfigError) as caught:
        load_config(write(tmp_path, minimal), environ={}, overrides=["concurency.workers=2"])
    assert "concurency: unknown key" in (caught.value.why or "")


def test_an_override_error_names_the_override_not_the_file(minimal: dict[str, Any], tmp_path: Path) -> None:
    """The file does not contain the key: an operator who opens it finds nothing wrong."""
    path = write(tmp_path, minimal)
    with pytest.raises(ConfigError) as caught:
        load_config(path, environ={"DFR__CONCURENCY__WORKERS": "2"})
    assert caught.value.what == f"the configuration ({path} plus overrides) is invalid: 1 problem"
    # The advice that reads the problem lines follows them in the why (--verbose's and the
    # record's); the default screen's one next: is dfr config, the same for every problem.
    assert caught.value.why == ("concurency: unknown key; did you mean concurrency? (set by environment variable "
                                "DFR__CONCURENCY__WORKERS)\n"
                                'where a line says "set by", fix it there, not in the file')
    assert caught.value.action == SEE_EACH_PROBLEM
    with pytest.raises(ConfigError) as caught:
        load_config(path, environ={"DFR__CONCURRENCY__WORKERS": "2"}, overrides=["concurrency.workers=hunter2"])
    why = (caught.value.why or "").splitlines()
    assert why[0].startswith("concurrency.workers: ") and why[0].endswith(" (set by --set concurrency.workers)")
    assert why[1:] == ['where a line says "set by", fix it there, not in the file']
    assert "hunter2" not in "\n".join(why)    # names and paths only, never a value


def test_the_default_screen_of_an_override_s_problem_needs_no_problem_line(minimal: dict[str, Any],
                                                                            tmp_path: Path) -> None:
    """The 2026-12-18 skeleton: the problem lines are --verbose's (and the record's), so the default
    screen's next: never points at one ("where a line says set by"): line 1 counts them and dfr
    config shows each with its line and the edit. --verbose keeps the lines and the advice."""
    from dsql_fallback_replicator.cli.output import format_error

    path = write(tmp_path, minimal)
    with pytest.raises(ConfigError) as caught:
        load_config(path, environ={"DFR__CONCURENCY__WORKERS": "2"})
    screen = format_error(caught.value)
    assert "set by" not in screen and "includes" not in screen and "a line" not in screen, screen
    lines = screen.splitlines()
    head = " ".join(screen.split("\n\n", 1)[0].split())          # line 1, wrapped at a long path
    assert head == f"error: the configuration ({path} plus overrides) is invalid: 1 problem", screen
    assert f"next: [host] {SEE_EACH_PROBLEM}:" in lines, screen
    assert [c.text for c in caught.value.commands] == [program_command(str(path), "config").text]
    full = " ".join(format_error(caught.value, verbose=True).split())
    assert "(set by environment variable DFR__CONCURENCY__WORKERS)" in full
    assert 'where a line says "set by", fix it there, not in the file' in full


def test_a_section_check_names_the_overrides_inside_it(minimal: dict[str, Any], tmp_path: Path) -> None:
    with pytest.raises(ConfigError) as caught:
        load_config(write(tmp_path, minimal), environ={"DFR__CONCURRENCY__WORKERS": "64"},
                    overrides=["concurrency.batch_bytes=100000000"])
    why = (caught.value.why or "").splitlines()
    assert why[0].startswith("concurrency: workers × batch_bytes exceeds half of memory_limit_bytes")
    assert why[0].endswith("(includes values from environment variable DFR__CONCURRENCY__WORKERS and "
                           "--set concurrency.batch_bytes)")
    assert why[1:] == ['a line that says "includes" checks the file and those overrides together: look at both']
    assert caught.value.action == SEE_EACH_PROBLEM


def test_an_override_only_inside_a_failing_section_is_not_blamed(minimal: dict[str, Any], tmp_path: Path) -> None:
    """The file's workers and batch_bytes fail the check; the override sets something else in the section.
    "Fix it there, not in the file" sent the operator to the one place that is fine."""
    minimal["concurrency"] = {"workers": 64, "batch_bytes": 100_000_000}
    with pytest.raises(ConfigError) as caught:
        load_config(write(tmp_path, minimal), environ={"DFR__CONCURRENCY__WATCHDOG_SECONDS": "600"})
    why = (caught.value.why or "").splitlines()
    assert why[0].endswith("(includes a value from environment variable DFR__CONCURRENCY__WATCHDOG_SECONDS)")
    assert not any("fix it there" in line for line in why)
    assert why[1:] == ['a line that says "includes" checks the file and those overrides together: look at both']
    assert caught.value.action == SEE_EACH_PROBLEM


def test_a_file_error_next_to_an_override_does_not_blame_the_override(minimal: dict[str, Any],
                                                                     tmp_path: Path) -> None:
    minimal["policy"] = {"lossey": "fail"}
    error = config_error(minimal, tmp_path)
    assert error.what == f"the configuration in {tmp_path / 'dfr.yaml'} is invalid: 1 problem"
    with pytest.raises(ConfigError) as caught:
        load_config(tmp_path / "dfr.yaml", environ={"DFR__CONCURRENCY__WORKERS": "2"})
    assert caught.value.why == "policy.lossey: unknown key; did you mean policy.lossy?"
    assert caught.value.action == SEE_EACH_PROBLEM


def test_a_value_where_a_section_belongs_is_named_in_plain_words(minimal: dict[str, Any], tmp_path: Path) -> None:
    with pytest.raises(ConfigError) as caught:
        load_config(write(tmp_path, minimal), environ={}, overrides=["target.credentials=foo"])
    assert (caught.value.why or "").splitlines()[0] == ("target.credentials: must be a section (a mapping of keys), "
                                                        "not a single value (set by --set target.credentials)")
    minimal["policy"] = ["fail"]
    assert config_error(minimal, tmp_path).why == "policy: must be a section (a mapping of keys), not a list"


@pytest.mark.parametrize("item", ["workers", "=2", "concurrency..workers=2"])
def test_malformed_override(minimal: dict[str, Any], tmp_path: Path, item: str) -> None:
    with pytest.raises(ConfigError):
        load_config(write(tmp_path, minimal), environ={}, overrides=[item])


def test_override_into_scalar_is_rejected(minimal: dict[str, Any], tmp_path: Path) -> None:
    with pytest.raises(ConfigError) as caught:
        load_config(write(tmp_path, minimal), environ={}, overrides=["target.host.name=x"])
    assert "target.host is not a section" in caught.value.what


# ---------------------------------------------------------------- file errors


def test_missing_file(tmp_path: Path) -> None:
    with pytest.raises(ConfigError) as caught:
        load_config(tmp_path / "nope.yaml", environ={})
    assert "does not exist" in caught.value.what


def test_invalid_yaml(tmp_path: Path) -> None:
    path = tmp_path / "dfr.yaml"
    path.write_text("source: [unclosed\n")
    with pytest.raises(ConfigError) as caught:
        load_config(path, environ={})
    assert "not valid YAML" in caught.value.what


def test_a_key_given_twice_is_refused_with_its_lines(tmp_path: Path) -> None:
    """YAML keeps the last silently: a `mapping:` or `policy:` pasted below an existing one dropped
    the first one's settings without a word."""
    path = tmp_path / "dfr.yaml"
    path.write_text(yaml.safe_dump(_MINIMAL) + "policy:\n  lossy: fail\nmapping: {}\n"
                    "policy:\n  lossy: clamp\n  zero_date: fail\n  zero_date: null\n")
    with pytest.raises(ConfigError) as caught:
        load_config(path, environ={})
    assert caught.value.what == f"configuration file {path} gives a key more than once"
    lines = len(yaml.safe_dump(_MINIMAL).splitlines())
    assert caught.value.why == (f"policy appears twice (lines {lines + 1} and {lines + 4})\n"
                                f"policy.zero_date appears twice (lines {lines + 6} and {lines + 7})")
    assert caught.value.exit_code == ExitCode.CONFIG_ERROR


def test_a_key_given_twice_on_one_line_is_placed_by_column(tmp_path: Path) -> None:
    """In a flow mapping both are on one line: "lines 10 and 10" points nowhere."""
    path = tmp_path / "dfr.yaml"
    path.write_text(yaml.safe_dump(_MINIMAL) + "policy: {lossy: fail, lossy: clamp}\n")
    with pytest.raises(ConfigError) as caught:
        load_config(path, environ={})
    line = len(yaml.safe_dump(_MINIMAL).splitlines()) + 1
    assert caught.value.why == f"policy.lossy appears twice (line {line}, columns 10 and 23)"


def test_a_merge_key_is_not_a_repeat(tmp_path: Path) -> None:
    path = tmp_path / "dfr.yaml"
    text = yaml.safe_dump(_MINIMAL) + "x-defaults: &d\n  workers: 2\nconcurrency:\n  <<: *d\n  workers: 3\n"
    path.write_text(text)
    with pytest.raises(ConfigError) as caught:     # x-defaults is unknown, but nothing is repeated
        load_config(path, environ={})
    assert caught.value.why == "x-defaults: unknown key; check the spelling"


def test_top_level_must_be_mapping(tmp_path: Path) -> None:
    path = tmp_path / "dfr.yaml"
    path.write_text("- a\n- b\n")
    with pytest.raises(ConfigError) as caught:
        load_config(path, environ={})
    assert "mapping at the top level" in caught.value.what


def test_kinesis_arn_constant_is_valid() -> None:
    # Guards the fixture: every other test depends on it.
    assert KINESIS_ARN.startswith("arn:aws:kinesis:")


# ---------------------------------------------------------------- TLS (2-6)


def test_the_certificate_is_verified_by_default(minimal: dict[str, Any], tmp_path: Path) -> None:
    cfg = load_config(write(tmp_path, minimal), environ={})
    assert cfg.target.tls == "verify-full" and cfg.target.tls_ca_file is None and cfg.source.tls_ca_file is None


def test_tls_can_be_disabled_only_for_loopback(minimal: dict[str, Any], tmp_path: Path) -> None:
    minimal["target"]["tls"] = "disable"
    assert "accepted only for a loopback host" in (config_error(minimal, tmp_path).why or "")
    minimal["target"]["host"] = "127.0.0.1"
    assert load_config(write(tmp_path, minimal), environ={}).target.tls == "disable"


def test_verify_full_uses_the_shipped_bundles_unless_a_file_is_given(minimal: dict[str, Any], tmp_path: Path) -> None:
    from dsql_fallback_replicator import certs

    for name in (certs.RDS_BUNDLE, certs.AMAZON_TRUST_ROOTS):
        text = Path(certs.path(name)).read_text()
        assert text.count("BEGIN CERTIFICATE") >= 5, name
    minimal["target"]["tls_ca_file"] = "/etc/ssl/rds-govcloud.pem"
    assert load_config(write(tmp_path, minimal), environ={}).target.tls_ca_file == "/etc/ssl/rds-govcloud.pem"


def test_a_missing_configuration_says_how_to_write_and_install_it(tmp_path: Path) -> None:
    """The first error a new operator can meet: the program's own name is not on PATH, and the
    file the questions write goes where it was looked for (S16: dfr configure writes it itself; for
    a file other than the service's, the program with that file)."""
    missing = tmp_path / "etc dir" / "config.yaml"
    with pytest.raises(ConfigError) as caught:
        load_config(missing, environ={})
    action = caught.value.action or ""
    assert problems_in(action) == [], action
    assert action == "check the path, or write it from a few questions"
    assert [c.text for c in caught.value.commands] == [
        f'/opt/dsql-fallback-replicator/bin/dsql-fallback-replicator "{missing}" configure']
    assert problems(caught.value.commands) == []
    hint = write_hint(missing)
    assert problems_in(hint) == [] or "config" not in parser_commands(), hint
    assert hint.startswith("To write it from a few questions: "
                           "/opt/dsql-fallback-replicator/bin/dsql-fallback-replicator ")
    assert hint.endswith("Every setting, explained: dfr configure --example.")


# ---------------------------------------------------------------- SNS topic and secret ARNs (D19, §2.2.7)


@pytest.mark.parametrize("arn", ["arn:aws:sns:ap-northeast-2:111122223333:dfr-alerts",
                                 "arn:aws:sns:us-east-1:111122223333:dfr_alerts.fifo",
                                 "arn:aws-us-gov:sns:us-gov-west-1:111122223333:a"])
def test_an_sns_topic_arn_is_checked(minimal: dict[str, Any], tmp_path: Path, arn: str) -> None:
    minimal["observability"] = {"sns_topic_arn": arn}
    assert load_config(write(tmp_path, minimal), environ={}).observability.sns_topic_arn == arn


@pytest.mark.parametrize("arn", ["dfr-alerts", "arn:aws:sns:ap-northeast-2:111122223333:",
                                 "arn:aws:sns:ap-northeast-2:1111:dfr", "arn:aws:sqs:ap-northeast-2:111122223333:q",
                                 "arn:aws:sns:ap-northeast-2:111122223333:a/b"])
def test_a_value_that_is_no_sns_topic_arn_is_refused(minimal: dict[str, Any], tmp_path: Path, arn: str) -> None:
    minimal["observability"] = {"sns_topic_arn": arn}
    assert "observability.sns_topic_arn: must look like arn:aws:sns:<region>:<account-id>:<topic name>" in (
        config_error(minimal, tmp_path).why or "")


def test_an_empty_sns_topic_is_no_topic(minimal: dict[str, Any], tmp_path: Path) -> None:
    """The description says leave it empty to send none: an empty string read as none before the
    check, and still does."""
    minimal["observability"] = {"sns_topic_arn": ""}
    assert load_config(write(tmp_path, minimal), environ={}).observability.sns_topic_arn is None
    cfg = load_config(write(tmp_path, {**minimal, "observability": {}}),
                      environ={"DFR__OBSERVABILITY__SNS_TOPIC_ARN": " "})
    assert cfg.observability.sns_topic_arn is None and cfg.observability.sns_region is None


def test_the_notifier_calls_sns_in_the_topic_s_region(minimal: dict[str, Any], tmp_path: Path,
                                                      monkeypatch: pytest.MonkeyPatch) -> None:
    from dsql_fallback_replicator import services

    regions: list[str] = []
    monkeypatch.setattr(services, "_boto_client", lambda name, region: regions.append(region) or object())
    box = services.Services(aws=None, resolver=None)          # type: ignore[arg-type]
    assert box.notifier(load_config(write(tmp_path, minimal), environ={})) is None
    minimal["observability"] = {"sns_topic_arn": "arn:aws:sns:us-east-1:111122223333:dfr-alerts"}
    cfg = load_config(write(tmp_path, minimal), environ={})
    assert cfg.observability.sns_region == "us-east-1" and cfg.source.effective_region == "ap-northeast-2"
    assert box.notifier(cfg) is not None and regions == ["us-east-1"]


def test_the_sns_description_names_no_alarm() -> None:
    from dsql_fallback_replicator.config.model import ObservabilityConfig

    text = ObservabilityConfig.model_fields["sns_topic_arn"].description or ""
    assert "alarm" not in text.lower()
    assert text.endswith("Leave empty to send none: then nobody is told, and only dfr status shows the verdict.")


def test_a_secret_arn_without_its_suffix_is_a_warning_not_an_error(minimal: dict[str, Any], tmp_path: Path) -> None:
    short = "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:dfr-run"
    minimal["target"]["credentials"] = {"secret_arn": short}
    minimal["target"]["admin_credentials"] = {
        "secret_arn": "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:rds!cluster-0123-AbCdEf"}
    warnings = load_config(write(tmp_path, minimal), environ={}).warnings()
    assert warnings == ["target.credentials.secret_arn has no -XXXXXX suffix: Secrets Manager then reads it as a "
                        "partial ARN, which can match another secret whose name ends in a hyphen and six "
                        "characters; use the full ARN, as the Secrets Manager console shows it"]
    assert "`" not in warnings[0] and "aws " not in warnings[0]
    minimal["target"]["admin_credentials"] = {"secret_arn": short}
    minimal["target"]["credentials"] = {"secret_arn": short + "-AbC123"}
    assert [w.split(" ", 1)[0] for w in load_config(write(tmp_path, minimal), environ={}).warnings()] == [
        "target.admin_credentials.secret_arn"]


# ---------------------------------------------------------------- key paths (dfr config's KEY)


def test_key_paths_take_a_table_as_one_segment() -> None:
    from dsql_fallback_replicator.config import paths

    path = paths.resolve("mapping.exclude_columns.app.orders")
    assert (path.segments, path.kind, path.item_type, path.optional) == (
        ("mapping", "exclude_columns", "app.orders"), "map_list", str, False)
    assert path.dotted == "mapping.exclude_columns.app.orders" and path.is_list
    entry = paths.resolve("mapping.column_overrides.app.orders.total")
    assert (entry.segments, entry.kind) == (("mapping", "column_overrides", "app.orders", "total"), "map_map")
    assert paths.resolve("mapping.table_overrides.app.t").kind == "map_scalar"
    assert paths.resolve("mapping.exclude_tables").kind == "list"
    scalar = paths.resolve("evidence.ledger_retention_hours")
    assert (scalar.kind, scalar.optional) == ("scalar", True)
    assert paths.resolve("concurrency.workers").optional is False
    admin = paths.resolve("target.admin_credentials.secret_arn")
    assert (admin.segments, admin.optional) == (("target", "admin_credentials", "secret_arn"), True)
    assert paths.split("mapping.column_expressions.app.t.c") == ("mapping", "column_expressions", "app.t", "c")
    assert paths.split("mapping") == ("mapping",) and paths.split("target.credentials") == ("target", "credentials")
    leaves = paths.leaf_paths()
    assert leaves[0] == "source.cluster_id" and "mapping.exclude_columns" in leaves
    assert "target.admin_credentials.password_env" in leaves and "target" not in leaves
    assert paths.parse_assignment("observability.log_level=DEBUG=x") == (
        paths.resolve("observability.log_level"), "DEBUG=x")


@pytest.mark.parametrize(("key", "what", "why"), [
    ("concurrency.wrokers", "concurrency.wrokers is not a configuration key", "did you mean concurrency.workers?"),
    # CFG-3 (the 2026-12-07 output review): no section of that name, so the sections themselves.
    ("zzz.qqq", "zzz.qqq is not a configuration key", "the sections are source, target, mapping, baseline, "
                                                      "policy, concurrency, retry, lease, observability, verify, "
                                                      "evidence, rollback"),
    ("retry.foo", "retry.foo is not a configuration key", "check the spelling"),     # with dfr config retry
    ("observability.prometheus.enabled", "observability.prometheus.enabled is not a configuration key", None),
    ("concurrency", "concurrency is a section, not a key", None),
    ("mapping.exclude_columns.orders", "mapping.exclude_columns.orders does not name an entry of "
                                       "mapping.exclude_columns", "its keys are tables: "
                                                                  "mapping.exclude_columns.<schema.table>"),
    ("concurrency.workers.x", "concurrency.workers.x is not a configuration key", None),
    ("concurrency..workers", "concurrency..workers is not a configuration key", None),
])
def test_an_unknown_key_path_is_refused_with_the_closest(key: str, what: str, why: Optional[str]) -> None:
    from dsql_fallback_replicator.config import paths

    with pytest.raises(ConfigError) as caught:
        paths.resolve(key)
    assert caught.value.what == what and caught.value.exit_code == ExitCode.CONFIG_ERROR
    if why is not None:
        assert caught.value.why == why
    if caught.value.commands:
        assert problems(caught.value.commands) == []
    with pytest.raises(ConfigError, match="is not KEY=VALUE"):
        paths.parse_assignment("concurrency.workers")
