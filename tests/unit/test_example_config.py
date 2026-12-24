# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel

from dsql_fallback_replicator.config import ReplicatorConfig, render_example_config
from dsql_fallback_replicator.config.example import COMMENTED_OUT, _model_type

from .conftest import KINESIS_ARN, SECRET_ARN

ROOT = Path(__file__).resolve().parents[2]


def model_paths(model: type[BaseModel], prefix: str = "") -> set[str]:
    paths: set[str] = set()
    for name, field in model.model_fields.items():
        path = f"{prefix}{name}"
        paths.add(path)
        nested = _model_type(field.annotation)
        default = None if field.is_required() else field.get_default(call_default_factory=True)
        if nested is not None and (field.is_required() or default is not None):
            paths |= model_paths(nested, f"{path}.")
    return paths


def data_paths(data: dict[str, Any], prefix: str = "") -> set[str]:
    paths: set[str] = set()
    for key, value in data.items():
        path = f"{prefix}{key}"
        paths.add(path)
        if isinstance(value, dict) and value and path not in {"mapping.table_overrides", "mapping.column_overrides"}:
            paths |= data_paths(value, f"{path}.")
    return paths


def _uncommented(text: str, section: str) -> str:
    """The example with ``section`` written in (it is commented out, line by line)."""
    lines = text.splitlines()
    start = lines.index(f"# {section}:")
    end = next((i for i in range(start + 1, len(lines)) if not lines[i].startswith("#   ")), len(lines))
    return "\n".join(lines[:start] + [line[2:] for line in lines[start:end]] + lines[end:]) + "\n"


def test_example_is_valid_yaml_and_covers_every_setting() -> None:
    text = render_example_config()
    data = yaml.safe_load(text)
    commented = {p for p in model_paths(ReplicatorConfig) if p.split(".", 1)[0] in COMMENTED_OUT}
    assert data_paths(data) == model_paths(ReplicatorConfig) - commented
    # Written in, the commented sections are complete too.
    assert data_paths(yaml.safe_load(_uncommented(text, "baseline"))) == model_paths(ReplicatorConfig)


def test_the_example_leaves_the_baseline_to_setup_clone() -> None:
    """A live baseline: section (declared, trim-horizon, no cutover_at) made setup clone's host step
    skip writing cutover_at (it adds the section only to a file without one), and run then read
    from the trim horizon. init refuses that now; the example no longer produces it."""
    text = render_example_config()
    assert not any(line.startswith("baseline:") for line in text.splitlines())
    assert "# baseline:\n#   # declared:" in text
    comments = " ".join(line.removeprefix("# ") for line in text.splitlines() if line.startswith("# "))
    assert "Commented out on purpose: on the cut over day the script of dfr setup clone writes cutover_at and " \
        "start: at-timestamp into config.d/50-clone.yaml, which comes after this file." in comments
    data = yaml.safe_load(_uncommented(text, "baseline"))["baseline"]
    assert data == {"mode": "declared", "start": "trim-horizon", "cutover_at": None}    # the model's defaults


def test_example_marks_required_inputs() -> None:
    text = render_example_config()
    for key in ("cluster_id", "kinesis_stream_arn", "engine", "host", "credentials"):
        assert f"{key}:  # REQUIRED" in text
    assert "cdc_stream_id: null" in text          # found by init when left out


def test_every_setting_is_documented() -> None:
    def walk(model: type[BaseModel], prefix: str = "") -> None:
        for name, field in model.model_fields.items():
            assert field.description, f"{prefix}{name} has no description"
            nested = _model_type(field.annotation)
            if nested is not None:
                walk(nested, f"{prefix}{name}.")

    walk(ReplicatorConfig)


def test_filled_example_equals_minimal_config(minimal: dict[str, Any]) -> None:
    data = yaml.safe_load(render_example_config())
    data["source"].update(cluster_id=minimal["source"]["cluster_id"], cdc_stream_id="str-abc123", kinesis_stream_arn=KINESIS_ARN)
    data["target"].update(engine="aurora-postgresql", host=minimal["target"]["host"])
    data["target"]["credentials"]["secret_arn"] = SECRET_ARN
    # Every default written in the example must equal the model default.
    assert ReplicatorConfig.model_validate(data) == ReplicatorConfig.model_validate(minimal)


def test_the_example_states_the_rules_operators_otherwise_meet_late() -> None:
    """Rules that lived only in a docstring or a validation error, and a knob whose second duty
    (pausing verification) an operator diagnosing verify_stale could not find."""
    from dsql_fallback_replicator.config.model import ConcurrencyConfig, PolicyConfig, TargetConfig

    def described(model: type[BaseModel], name: str) -> str:
        return " ".join((model.model_fields[name].description or "").split())

    assert described(TargetConfig, "credentials").endswith("Set exactly one of secret_arn, iam_auth, password_env.")
    assert described(TargetConfig, "admin_credentials").endswith("Same rule as credentials.")
    assert "Continuous verification also waits: rounds do not start, and a running round pauses between tables." \
        in described(ConcurrencyConfig, "background_pause_lag_seconds")
    # lossy: null never writes NULL for extra fractional seconds; clamp rounds them on MySQL.
    assert ("clamp writes the nearest value the column holds (NaN still fails). For extra fractional seconds null "
            "does not apply (they fail) and clamp rounds them; see fractional_seconds.") in described(PolicyConfig,
                                                                                                    "lossy")
    assert "also with lossy: null; on aurora-mysql, lossy: clamp stores it rounded too" in described(
        PolicyConfig, "fractional_seconds")
    text = render_example_config()
    assert "Set exactly one of secret_arn,\n  # iam_auth, password_env." in text


def test_example_config_is_the_generated_one() -> None:
    assert (ROOT / "examples" / "config.yaml").read_text() == render_example_config(), \
        "regenerate: dsql-fallback-replicator configure --example > examples/config.yaml"
