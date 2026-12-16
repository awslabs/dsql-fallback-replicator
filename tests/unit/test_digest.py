# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The configuration's digests: what init checked (INIT_KEY) and what run runs with (status)."""

from __future__ import annotations

import copy
import json
import os
import re
import subprocess
import sys
from datetime import datetime, timezone
from typing import Any

import pytest

from dsql_fallback_replicator.config import digest
from dsql_fallback_replicator.config.model import PolicyConfig, ReplicatorConfig

from .conftest import _MINIMAL


def config(**sections: dict[str, Any]) -> ReplicatorConfig:
    data = copy.deepcopy(_MINIMAL)
    for name, values in sections.items():
        data.setdefault(name, {}).update(values)
    return ReplicatorConfig.model_validate(data)


def test_one_digest_per_init_section() -> None:
    digests = digest.section_digests(config())
    assert list(digests) == list(digest.INIT_SECTIONS) == ["source", "target", "mapping", "baseline", "policy"]
    assert all(re.fullmatch(r"[0-9a-f]{16}", d) for d in digests.values()), digests
    assert digest.section_digests(config(), ["baseline"]).keys() == {"baseline"}
    with pytest.raises(ValueError, match="not a configuration section: nothing"):
        digest.section_digests(config(), ["nothing"])


def test_the_digest_is_sha256_of_the_sorted_json() -> None:
    import hashlib

    cfg = config(baseline={"start": "at-timestamp", "cutover_at": "2026-12-01T04:59:00Z"})
    text = json.dumps({"cutover_at": "2026-12-01T04:59:00Z", "start": "at-timestamp"}, sort_keys=True,
                      separators=(",", ":"))
    assert digest.section_digests(cfg)["baseline"] == hashlib.sha256(text.encode()).hexdigest()[:16]


def test_the_digests_are_the_same_in_another_process() -> None:
    cfg = config(mapping={"exclude_tables": ["app.audit"], "column_overrides": {"app.t": {"b": "x", "a": "y"}}},
                 baseline={"start": "at-timestamp", "cutover_at": datetime(2026, 12, 1, 4, 59, tzinfo=timezone.utc)})
    program = ("import json, sys\n"
               "from dsql_fallback_replicator.config import digest\n"
               "from dsql_fallback_replicator.config.model import ReplicatorConfig\n"
               "cfg = ReplicatorConfig.model_validate(json.loads(sys.stdin.read()))\n"
               "print(json.dumps([digest.section_digests(cfg), digest.all_digests(cfg)]))\n")
    done = subprocess.run([sys.executable, "-c", program], input=json.dumps(cfg.model_dump(mode="json")),
                          capture_output=True, text=True, check=True, env={**os.environ, "PYTHONHASHSEED": "123"})
    assert json.loads(done.stdout) == [digest.section_digests(cfg), digest.all_digests(cfg)]


@pytest.mark.parametrize(("section", "values"), [
    ("source", {"kinesis_stream_arn": "arn:aws:kinesis:ap-northeast-2:111122223333:stream/other"}),
    ("source", {"cdc_stream_id": "str-other"}),
    ("target", {"host": "app-fallback.cluster-c1a2b3.ap-northeast-2.rds.amazonaws.com"}),
    ("target", {"credentials": {"password_env": "DFR_TARGET_PASSWORD", "username": "dfr"}}),
    ("mapping", {"exclude_tables": ["app.audit"]}),
    ("baseline", {"mode": "snapshot"}),
    ("baseline", {"start": "at-timestamp", "cutover_at": "2026-12-01T04:59:00Z"}),
    ("policy", {"lossy": "clamp"}),
    ("policy", {"fractional_seconds": "round"}),
    ("policy", {"zero_date": "default"}),
])
def test_a_change_init_checks_changes_its_section_only(section: str, values: dict[str, Any]) -> None:
    before, after = digest.section_digests(config()), digest.section_digests(config(**{section: values}))
    assert digest.changed(before, after) == [section]
    assert digest.changed(digest.all_digests(config()), digest.all_digests(config(**{section: values}))) == [section]


@pytest.mark.parametrize(("section", "values"), [
    ("policy", {"dlq_threshold": {"count": 50}}),
    ("policy", {"hold_timeout_seconds": 600}),
    ("concurrency", {"workers": 2}),
    ("observability", {"sns_topic_arn": "arn:aws:sns:ap-northeast-2:111122223333:dfr"}),
    ("verify", {"enabled": False}),
])
def test_a_change_init_does_not_check_shows_only_in_all_digests(section: str, values: dict[str, Any]) -> None:
    changed = config(**{section: values})
    assert digest.section_digests(changed) == digest.section_digests(config())
    assert digest.changed(digest.all_digests(config()), digest.all_digests(changed)) == [section]


def test_a_default_spelled_out_is_the_same_configuration() -> None:
    """A later version that adds a setting with a default, or a file that writes the default out,
    must not read as a configuration init has not checked."""
    spelled = config(policy={"lossy": "fail", "triggers": "drop-and-restore"}, baseline={"mode": "declared"},
                     mapping={"exclude_tables": []})
    assert digest.section_digests(spelled) == digest.section_digests(config())
    assert digest.all_digests(spelled) == digest.all_digests(config())


def test_with_cdc_stream_changes_the_source_digest() -> None:
    """Why callers pass the configuration as configured: the stream id run fills in is not the
    operator's change."""
    data = copy.deepcopy(_MINIMAL)
    del data["source"]["cdc_stream_id"]
    cfg = ReplicatorConfig.model_validate(data)
    assert digest.changed(digest.section_digests(cfg), digest.section_digests(cfg.with_cdc_stream("str-x"))) == [
        "source"]


def test_the_keys_init_checks_are_settings_of_the_model() -> None:
    """``include`` ignores a name the model does not have: a renamed setting would drop out of the
    digest without a word (``policy.triggers`` has one value, so no change can show it)."""
    assert set(digest.INIT_SECTIONS) <= set(ReplicatorConfig.model_fields)
    assert set(digest.POLICY_KEYS) <= set(PolicyConfig.model_fields)


def test_all_digests_cover_every_section() -> None:
    assert list(digest.all_digests(config())) == list(ReplicatorConfig.model_fields)


def test_changed_compares_only_what_both_recorded() -> None:
    current = {"source": "1", "target": "2", "policy": "3"}
    assert digest.changed({"source": "1", "target": "x", "policy": "y"}, current) == ["target", "policy"]
    assert digest.changed({"source": "1"}, current) == []
    assert digest.changed({}, current) == []
    assert digest.changed({"policy": "3", "gone": "4"}, current) == []


@pytest.mark.parametrize(("names", "touches"), [
    (["source"], True), (["target.host"], True), (["mapping.exclude_tables"], True),
    (["baseline.cutover_at", "baseline.start"], True),
    (["policy"], True), (["policy.lossy"], True), (["policy.triggers"], True), (["policy.zero_date"], True),
    (["policy.dlq_threshold.count"], False), (["policy.hold_timeout_seconds"], False),
    (["observability.sns_topic_arn"], False), (["concurrency"], False), ([], False),
    (["verify.enabled", "policy.fractional_seconds"], True),
    (["sourcey"], False), (["policyx.lossy"], False),
])
def test_touches_init(names: list[str], touches: bool) -> None:
    assert digest.touches_init(names) is touches
