# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""baseline.cutover_at as a person gives it, and a cut over time that is likely wrong (the
2026-12-09 CLI benchmark, rank 4, parts (2) and (3)).

- The model's before-validator (``config.model.cutover_time``): a number is not a time here
  (``20261209`` loaded as 1970-08-23 12:06:49 UTC and replayed every record since the stream was
  created), nor a date alone, a time without a date (dfr's today-only form), or a relative time.
  It takes dfr's own absolute form (``2026-12-03 04:59 UTC``) and ISO 8601 with Z or an offset.
- ``dfr config set`` refuses such a value as its own error (``error:`` / ``next:`` with the
  command to fill in), before anything is written, exit 2.
- init, check and config set give a ``!`` item with its code when the time is later than this
  host's clock plus the start margin (``[cutover_ahead]``) or, for a declared baseline, before the
  Kinesis stream was created (``[cutover_before_stream]``).
"""

from __future__ import annotations

import copy
import io
import re
import shutil
from collections.abc import Iterator
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Optional

import pytest
import yaml
from pydantic import TypeAdapter, ValidationError

from dsql_fallback_replicator import activity
from dsql_fallback_replicator.cli import config_cmd, init_cmd
from dsql_fallback_replicator.cli.output import Checklist, format_error, plain
from dsql_fallback_replicator.cli.prompt import Gate
from dsql_fallback_replicator.cli.report import render_json, render_text
from dsql_fallback_replicator.config.layers import ConfigInvalid, load_layers
from dsql_fallback_replicator.config.model import BaselineConfig, CutoverTime, cutover_refusal
from dsql_fallback_replicator.errors import ConfigError
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.source import retention
from dsql_fallback_replicator.source.aws import CdcStreamInfo, KinesisStreamInfo

from .conftest import _MINIMAL
from .runnable_checks import problems, rendered_problems
from .test_check_cmd import CheckServices, FakeInit, full, init_checks, patch_plan, stored
from .test_check_cmd import mysql as check_config
from .test_init_frozen import NOW, Target, init, lines  # noqa: F401 - the init fixture

UTC = timezone.utc
TIME = TypeAdapter(Optional[CutoverTime])
FILL_IN = "dfr config set baseline.cutover_at='<cut over time>'"


# --------------------------------------------------------------------------- the model (part 2)


@pytest.mark.parametrize(("given", "expected"), [
    ("2026-12-03 04:59 UTC", datetime(2026, 12, 3, 4, 59, tzinfo=UTC)),           # dfr's own form
    ("2026-12-03 04:59:07 UTC", datetime(2026, 12, 3, 4, 59, 7, tzinfo=UTC)),     # with its seconds
    ("2026-12-03 04:59 utc", datetime(2026, 12, 3, 4, 59, tzinfo=UTC)),
    (" 2026-12-03 04:59 UTC ", datetime(2026, 12, 3, 4, 59, tzinfo=UTC)),
    ("2026-12-03T04:59:00Z", datetime(2026, 12, 3, 4, 59, tzinfo=UTC)),           # what the clone's script writes
    ("2026-12-03T04:59Z", datetime(2026, 12, 3, 4, 59, tzinfo=UTC)),
    ("2026-12-03T13:59:00+09:00", datetime(2026, 12, 3, 4, 59, tzinfo=UTC)),      # an offset, in UTC once read
    ("2026-12-03 13:59:00+0900", datetime(2026, 12, 3, 4, 59, tzinfo=UTC)),
    ("2026-12-03T04:59:00.123456+00:00", datetime(2026, 12, 3, 4, 59, 0, 123456, tzinfo=UTC)),
    (datetime(2026, 12, 3, 4, 59, tzinfo=UTC), datetime(2026, 12, 3, 4, 59, tzinfo=UTC)),   # a YAML timestamp
])
def test_dfr_s_own_form_and_iso_with_a_timezone_are_times(given: Any, expected: datetime) -> None:
    moment = BaselineConfig(start="at-timestamp", cutover_at=given).cutover_at
    assert moment == expected and moment.tzinfo == UTC
    assert cutover_refusal(given) is None


@pytest.mark.parametrize(("given", "message"), [
    (20261209, "20261209 is a number, not a time"),                    # YAML's int, config set's word
    ("20261209", "20261209 is a number, not a time"),
    (1765252800.5, "1765252800.5 is a number, not a time"),
    ("1765252800", "1765252800 is a number, not a time"),
    ("@1765252800", "@1765252800 is a number, not a time"),             # epoch input is not wanted
    ("-5", "-5 is a number, not a time"),
    (True, "true is not a time"),
    ("2026-12-09", "2026-12-09 is a date without a time"),
    (date(2026, 12, 9), "2026-12-09 is a date without a time"),         # YAML's date
    ("04:59 UTC", "04:59 UTC has no date"),                             # dfr's today-only form
    ("04:59", "04:59 has no date"),
    ("5m ago", "5m ago is not a time dfr reads"),                       # relative
    ("now", "now is not a time dfr reads"),
    ("2026-12-03 04:59 UTC (5m ago)", "2026-12-03 04:59 UTC (5m ago) is not a time dfr reads"),
    ("2026-12-03T04:59:00 UTC", "2026-12-03T04:59:00 UTC is not a time dfr reads"),
    # A day or an hour out of range, in either form, in the same words (the review of the safety
    # batch, W10): pydantic's said "unexpected extra characters" for 25:00.
    ("2026-13-03 04:59 UTC", "2026-13-03 04:59 UTC is not a real date and time"),
    ("2026-02-30 04:59 UTC", "2026-02-30 04:59 UTC is not a real date and time"),
    ("2026-12-03 25:00 UTC", "2026-12-03 25:00 UTC is not a real date and time"),
    ("2026-12-03T25:00:00Z", "2026-12-03T25:00:00Z is not a real date and time"),
    ("2026-02-30T04:59:00Z", "2026-02-30T04:59:00Z is not a real date and time"),
    ("2026-12-03T04:59:00+24:00", "2026-12-03T04:59:00+24:00 is not a real date and time"),
])
def test_numbers_dates_alone_today_only_and_relative_forms_are_refused(given: Any, message: str) -> None:
    with pytest.raises(ValidationError) as refused:
        BaselineConfig(start="at-timestamp", cutover_at=given)
    [error] = refused.value.errors()
    assert error["msg"] == f"Value error, {message}: give a date and a time, e.g. 2026-12-03 04:59 UTC"


@pytest.mark.parametrize(("given", "shown"), [("2026-12-03T04:59:00", "2026-12-03T04:59:00"),
                                             ("2026-12-03 04:59", "2026-12-03 04:59"),
                                             (datetime(2026, 12, 3, 4, 59), "2026-12-03T04:59:00")])
def test_a_time_without_a_timezone_names_the_value_and_what_is_missing(given: Any, shown: str) -> None:
    """It said "must include a timezone, e.g. 2026-11-01T09:00:00Z": not the value, and another
    example than the hint's (the review of the safety batch, W10). A YAML timestamp without its
    zone is a datetime, shown in ISO."""
    with pytest.raises(ValidationError) as refused:
        BaselineConfig(start="at-timestamp", cutover_at=given)
    assert refused.value.errors()[0]["msg"] == (f"Value error, {shown} has no timezone: add one, e.g. "
                                                "2026-12-03 04:59 UTC")


def test_config_set_s_typing_refuses_a_number_too() -> None:
    """config.write._typed types a value by the field's annotation: the validator is in it, so
    ``20261209`` stays text for the model to refuse, never 1970-08-23 written as a time."""
    from dsql_fallback_replicator.config import paths
    from dsql_fallback_replicator.config.write import parse_assignments

    assert paths.resolve("baseline.cutover_at").item_type == Optional[CutoverTime]
    with pytest.raises(ValidationError):
        TIME.validate_python("20261209")
    [edit] = parse_assignments(["baseline.cutover_at=20261209"])
    assert edit.value == "20261209"
    [edit] = parse_assignments(["baseline.cutover_at=2026-12-03 04:59 UTC"])
    assert edit.value == datetime(2026, 12, 3, 4, 59, tzinfo=UTC)


def _files(root: Path, cutover: str) -> Path:
    data = copy.deepcopy(_MINIMAL)
    path = root / "config.yaml"
    path.write_text(yaml.safe_dump(data, sort_keys=False) + f"baseline:\n  start: at-timestamp\n  cutover_at: {cutover}\n")
    path.chmod(0o640)
    return path


def test_a_file_s_number_is_refused_with_the_form_to_give(tmp_path: Path) -> None:
    with pytest.raises(ConfigInvalid) as refused:
        load_layers(_files(tmp_path, "20261209"), environ={})
    assert refused.value.why == ("baseline.cutover_at: 20261209 is a number, not a time: give a date and a time, "
                                 "e.g. 2026-12-03 04:59 UTC")
    # dfr's own form unquoted in YAML is text, read as UTC; an ISO timestamp YAML reads itself.
    assert load_layers(_files(tmp_path, "2026-12-03 04:59 UTC"), environ={}).config.baseline.cutover_at == \
        datetime(2026, 12, 3, 4, 59, tzinfo=UTC)
    assert load_layers(_files(tmp_path, "2026-12-03T04:59:00Z"), environ={}).config.baseline.cutover_at == \
        datetime(2026, 12, 3, 4, 59, tzinfo=UTC)


def test_an_environment_variable_s_number_is_refused(tmp_path: Path) -> None:
    path = _files(tmp_path, "2026-12-03T04:59:00Z")
    with pytest.raises(ConfigInvalid) as refused:
        load_layers(path, environ={"DFR__BASELINE__CUTOVER_AT": "20261209"})
    assert "baseline.cutover_at: 20261209 is a number, not a time" in (refused.value.why or "")


# --------------------------------------------------------------------------- dfr config set (parts 2, 3)

ETC = "/etc/dsql-fallback-replicator"


@pytest.fixture
def root(tmp_path: Path) -> Iterator[Path]:
    """The configuration's directory (the screens below do not depend on its length)."""
    path = tmp_path / "etc"
    path.mkdir()
    yield path


@pytest.fixture(autouse=True)
def _quiet(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(config_cmd, "unit_phase", lambda: "never")
    monkeypatch.setattr(config_cmd, "replication_started", lambda cfg, environ, **kw: None)
    monkeypatch.setattr(config_cmd, "_is_root", lambda: True)
    monkeypatch.setattr(config_cmd, "stream_created", _no_aws)
    monkeypatch.delenv("DFR_ENV_FILE", raising=False)
    activity.configure(None, False)


def _no_aws(cfg: Any, **_: Any) -> Any:
    raise AssertionError("a test never asks AWS")


def _installed(root: Path, baseline: Optional[dict[str, Any]] = None) -> Path:
    data = copy.deepcopy(_MINIMAL)
    data["observability"] = {"activity_log": None}
    if baseline:
        data["baseline"] = baseline
    path = root / "config.yaml"
    path.write_text(yaml.safe_dump(data, sort_keys=False), encoding="utf-8")
    path.chmod(0o640)
    return path


# config set's item for the cut over time (its [code] is the record's since the 2026-12-18 redesign).
ITEM = "  ! baseline  cutover_at"
AHEAD = "is later than this"


def _set(path: Path, *assignments: str, gate: Optional[Gate] = None, stream: Any = None) -> tuple[int, str]:
    out = io.StringIO()
    code = config_cmd.run_config("set", config_path=str(path), file=None, label=None, keys=[],
                                 assignments=list(assignments), changed=False, as_json=False, by=None, environ={},
                                 out=out, err=io.StringIO(), stdin=io.StringIO(), gate=gate or Gate("go"),
                                 stream=stream or (lambda cfg: None))
    return code, out.getvalue().replace(str(path.parent), ETC)


def test_config_set_refuses_a_number_as_the_example_shows(root: Path) -> None:
    path = _installed(root)
    with pytest.raises(ConfigError) as refused:
        _set(path, "baseline.cutover_at=20261209")
    error = refused.value
    assert error.exit_code == ExitCode.CONFIG_ERROR
    # The 2026-12-18 redesign: line 1, then one next: with its tag; the why is the full rendering's.
    assert format_error(error) == (
        "error: baseline.cutover_at: 20261209 is a number, not a time\n"
        "\n"
        "next: [host] give a date and a time, e.g. 2026-12-03 04:59 UTC:\n"
        f"    {FILL_IN}")
    assert ("  why: a number counts seconds since 1970: 20261209 would be\n"
            "       1970-08-23 12:06 UTC\n") in format_error(error, verbose=True)
    assert rendered_problems(format_error(error), strict_width=True) == []
    assert problems(error.commands) == []
    assert not (root / "config.d").exists()                              # nothing was written
    # Colored, only the lead is painted (V2-15): error: bold red; the plain text stays.
    colored = format_error(error, color=True)
    assert colored.startswith("\x1b[1;31merror:\x1b[0m baseline.cutover_at") and plain(colored) == format_error(error)


@pytest.mark.parametrize(("word", "what"), [
    ("baseline.cutover_at=2026-12-09", "baseline.cutover_at: 2026-12-09 is a date without a time"),
    ("baseline.cutover_at=04:59 UTC", "baseline.cutover_at: 04:59 UTC has no date"),
    ("baseline.cutover_at=30m ago", "baseline.cutover_at: 30m ago is not a time dfr reads"),
    ("baseline.cutover_at=2026-02-30 04:59 UTC", "baseline.cutover_at: 2026-02-30 04:59 UTC is not a real date "
     "and time"),
    ("baseline.cutover_at=2026-12-03T25:00:00Z", "baseline.cutover_at: 2026-12-03T25:00:00Z is not a real date "
     "and time"),
    ("baseline.cutover_at=@1765252800", "baseline.cutover_at: @1765252800 is a number, not a time"),
])
def test_config_set_refuses_other_forms_the_same_way(root: Path, word: str, what: str) -> None:
    path = _installed(root)
    with pytest.raises(ConfigError) as refused:
        _set(path, "baseline.start=at-timestamp", word, gate=Gate("preview", io.StringIO(), io.StringIO()))
    assert refused.value.what == what and refused.value.why is None
    assert refused.value.action == "give a date and a time, e.g. 2026-12-03 04:59 UTC"
    assert [c.text for c in refused.value.commands] == [FILL_IN]
    assert not (root / "config.d").exists()


@pytest.mark.parametrize("value", ["2026-12-03T04:59:00", "2026-12-03 04:59"])
def test_config_set_names_a_time_without_its_timezone_and_what_to_add(root: Path, value: str) -> None:
    """The value and the gap, with one example, the hint's (the review of the safety batch, W10):
    it said "must include a timezone, e.g. 2026-11-01T09:00:00Z", then "give a date and a time"."""
    path = _installed(root)
    with pytest.raises(ConfigError) as refused:
        _set(path, "baseline.start=at-timestamp", f"baseline.cutover_at={value}",
             gate=Gate("preview", io.StringIO(), io.StringIO()))
    assert format_error(refused.value) == (
        f"error: baseline.cutover_at: {value} has no timezone\n"
        "\n"
        "next: [host] add one, e.g. 2026-12-03 04:59 UTC:\n"
        f"    {FILL_IN}")
    assert rendered_problems(format_error(refused.value), strict_width=True) == []
    assert not (root / "config.d").exists()


def test_config_set_takes_dfr_s_own_form_and_writes_iso(root: Path) -> None:
    path = _installed(root)
    code, text = _set(path, "baseline.start=at-timestamp", "baseline.cutover_at=2026-12-03 04:59 UTC")
    assert code == 0, text
    assert "  baseline.cutover_at  (none) → 2026-12-03T04:59:00Z" in text
    written = yaml.safe_load((root / "config.d" / "90-local.yaml").read_text())
    assert written["baseline"]["cutover_at"] in ("2026-12-03T04:59:00Z", datetime(2026, 12, 3, 4, 59, tzinfo=UTC))
    assert ITEM not in text                               # a time in the past, the stream not known: no item


def test_config_set_gives_an_item_for_a_time_ahead_of_the_host_s_clock(root: Path) -> None:
    path = _installed(root)
    ahead = (datetime.now(UTC) + timedelta(days=2, hours=1)).replace(second=0, microsecond=0)
    word = f"baseline.cutover_at={ahead:%Y-%m-%d %H:%M} UTC"
    screen = io.StringIO()
    code, _ = _set(path, "baseline.start=at-timestamp", word, gate=Gate("preview", io.StringIO(), screen),
                   stream=_no_aws)                         # the clock alone says it: no AWS read
    preview = screen.getvalue().replace(str(root), ETC)
    assert code == ExitCode.CONFIG_ERROR                   # no terminal, no --yes: the preview (S5)
    rows = preview.splitlines()
    at = rows.index(f"  baseline.cutover_at  (none) → {ahead:%Y-%m-%dT%H:%M:%S}Z")
    assert rows[at + 1].startswith(f"  ! baseline  cutover_at {ahead:%Y-%m-%d %H:%M} UTC (in 2d ")
    # No [code] on a default screen since the 2026-12-18 redesign (the record keeps it).
    assert " ".join(preview.split()).count(
        "is later than this host's clock: the replicator would skip what is written before it → if it is "
        f"not the time the clone was made, set that time: {FILL_IN}") == 1, preview
    assert rendered_problems(preview, strict_width=True) == []
    # With --yes no preview is printed: the written screen has the item under the changes.
    code, text = _set(path, "baseline.start=at-timestamp", word)
    assert code == 0 and AHEAD in text, text
    assert text.index(AHEAD) < text.index("to undo:") < text.index("next:")
    assert rendered_problems(text, strict_width=True) == []


def test_config_set_gives_an_item_for_a_time_before_the_kinesis_stream(root: Path) -> None:
    path = _installed(root)
    created = datetime(2026, 11, 20, 3, 0, tzinfo=UTC)
    asked: list[Any] = []

    def stream(cfg: Any) -> datetime:
        asked.append(cfg.source.kinesis_stream_arn)
        return created

    code, text = _set(path, "baseline.start=at-timestamp", "baseline.cutover_at=2025-11-20 03:00 UTC", stream=stream)
    assert code == 0 and len(asked) == 1
    assert " ".join(text.split()).count(
        "! baseline cutover_at 2025-11-20 03:00 UTC is before the Kinesis stream was created (2026-11-20 03:00 "
        "UTC): no record holds the changes in between") == 1, text
    assert rendered_problems(text, strict_width=True) == []


def test_config_set_judges_only_a_new_time_and_only_where_it_is_read(root: Path) -> None:
    created = datetime(2026, 11, 20, 3, 0, tzinfo=UTC)
    # Snapshot mode: the resync loads every table, so a time before the stream needs no item (and no read).
    path = _installed(root, {"mode": "snapshot"})
    code, text = _set(path, "baseline.start=at-timestamp", "baseline.cutover_at=2025-11-20 03:00 UTC",
                      stream=_no_aws)
    assert code == 0 and ITEM not in text
    shutil.rmtree(root / "config.d")
    # The trim horizon: cutover_at is not where the replicator reads from.
    path = _installed(root)
    code, text = _set(path, "baseline.cutover_at=2025-11-20 03:00 UTC", stream=_no_aws)
    assert code == 0 and ITEM not in text
    # Another key changes, the time stays: nothing judged.
    shutil.rmtree(root / "config.d")
    path = _installed(root, {"start": "at-timestamp", "cutover_at": "2025-11-20T03:00:00Z"})
    code, text = _set(path, "concurrency.workers=8", stream=_no_aws)
    assert code == 0 and ITEM not in text
    # AWS does not answer (None): no item; the time is judged again by init and check.
    code, text = _set(path, "baseline.cutover_at=2025-11-21 03:00 UTC", stream=lambda cfg: None)
    assert code == 0 and ITEM not in text
    code, text = _set(path, "baseline.cutover_at=2025-11-22 03:00 UTC", stream=lambda cfg: created)
    assert "is before the Kinesis stream was created" in " ".join(text.split())


def test_the_stream_read_is_bounded_and_never_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    """``stream_created``: AWS's answer, or None when it fails or does not come in time."""
    import threading

    from dsql_fallback_replicator.config.model import ReplicatorConfig
    from dsql_fallback_replicator.source import aws

    monkeypatch.undo()
    cfg = ReplicatorConfig.model_validate(copy.deepcopy(_MINIMAL))
    created = datetime(2026, 11, 20, 3, 0, tzinfo=UTC)
    released = threading.Event()

    class Answers:
        def __init__(self, region: str) -> None:
            self.region = region

        def kinesis_stream(self, arn: str) -> KinesisStreamInfo:
            return KinesisStreamInfo(arn, "ACTIVE", created, 168, 10240, 1, 0, "KMS")

    class Fails(Answers):
        def kinesis_stream(self, arn: str) -> KinesisStreamInfo:
            raise RuntimeError("AccessDenied")

    class Hangs(Answers):
        def kinesis_stream(self, arn: str) -> KinesisStreamInfo:
            released.wait(5)
            raise RuntimeError("late")

    for fake, expected in ((Answers, created), (Fails, None), (Hangs, None)):
        monkeypatch.setattr(aws, "Boto3Resources", fake)
        assert config_cmd.stream_created(cfg, timeout=0.2) == expected
    released.set()


# --------------------------------------------------------------------------- init and check (part 3)


def _declared(cutover: datetime, **baseline: Any) -> Any:
    from .test_init_frozen import config

    cfg = config()
    return cfg.model_copy(update={"baseline": BaselineConfig(start="at-timestamp", cutover_at=cutover, **baseline)})


def test_init_gives_an_item_for_a_time_ahead_of_the_host_s_clock(init: Any) -> None:  # noqa: F811
    # The item as --verbose and the record show it: its [code] and its later step under then:.
    code, text = init(Target(triggers=(), consumed=False), _declared(NOW + timedelta(hours=2)),
                      forward_cdc_stopped=True, verbose=True)
    assert code == 0, text                                 # a look: the exit codes stay
    flat = " ".join(text.split())
    assert text.splitlines()[1].startswith(
        "init passed; dfr start would start replication; 2 items need a look"), text
    assert re.search(r"! baseline cutover_at (\d{4}-\d\d-\d\d )?\d\d:\d\d UTC \(in (1h \d+m|2h)\) is later than this host's clock: "
                     r"the replicator would skip what is written before it \[cutover_ahead\] → set the time the clone "
                     r"was made, then check again: "
                     # config set asks, so init is the next step's, under then: (output.steps).
                     + re.escape(f"{FILL_IN} then: [host] check and prepare the target: "
                                 "dfr init --confirm-migration-complete"), flat), text
    assert rendered_problems(text, strict_width=True) == []
    # Within the start margin: a clock that fast still reaches AWS, and the replicator reads from 5m
    # before it.
    code, text = init(Target(triggers=(), consumed=False), _declared(NOW + timedelta(minutes=4)),
                      forward_cdc_stopped=True, verbose=True)
    assert code == 0 and "[cutover_ahead]" not in text
    # --strict: it blocks, as the CDC stream's baseline item does.
    code, text = init(Target(triggers=(), consumed=False), _declared(NOW + timedelta(hours=2)),
                      forward_cdc_stopped=True, strict=True, verbose=True)
    assert code == 1 and "✗ baseline" in text and "[cutover_ahead]" in text
    # The default screen: the item's first step only, no [code] (the 2026-12-18 redesign).
    code, text = init(Target(triggers=(), consumed=False), _declared(NOW + timedelta(hours=2)),
                      forward_cdc_stopped=True)
    assert code == 0 and "! baseline" in text and "[cutover_ahead]" not in text and "then:" not in text
    assert rendered_problems(text, strict_width=True) == []


def test_init_gives_one_item_for_a_time_before_the_kinesis_stream(init: Any) -> None:  # noqa: F811
    """The harness's Kinesis and CDC streams were created 10 days ago: a cut over 20 days ago is
    before both, and the Kinesis item says it (the CDC stream's would say less)."""
    code, text = init(Target(triggers=(), consumed=False), _declared(NOW - timedelta(days=20)),
                      forward_cdc_stopped=True, verbose=True)         # with its [code] and then: steps
    flat = " ".join(text.split())
    assert code == 0, text
    assert (f"! baseline cutover_at {NOW - timedelta(days=20):%Y-%m-%d %H:%M} UTC is before the Kinesis stream was "
            f"created ({NOW - timedelta(days=10):%Y-%m-%d %H:%M} UTC): no record holds the changes in between "
            "[cutover_before_stream] → if the time is wrong, set the time the clone was made, then check again: "
            f"{FILL_IN} then: [host] check and prepare the target: dfr init --confirm-migration-complete "
            "→ or, for a clone that old, load every table again once replication is on: "
            "dfr admin resync --all") in flat, text
    assert "the CDC stream was created at" not in text
    assert rendered_problems(text, strict_width=True) == []
    # Not before the Kinesis stream (created with the CDC stream): neither item.
    code, text = init(Target(triggers=(), consumed=False), _declared(NOW - timedelta(days=10, seconds=-1)),
                      forward_cdc_stopped=True, verbose=True)
    assert "[cutover_before_stream]" not in text and "[cutover_ahead]" not in text


def test_init_s_item_in_json_keeps_the_schema(init: Any) -> None:  # noqa: F811
    import json

    code, text = init(Target(triggers=(), consumed=False), _declared(NOW + timedelta(hours=2)),
                      forward_cdc_stopped=True, as_json=True)
    document = json.loads(text)
    [item] = [item for item in document["items"] if item.get("code") == "cutover_ahead"]
    assert item["label"] == "baseline" and item["mark"] == "warn" and item["text"].startswith("cutover_at ")
    assert [c["text"] for c in item["commands"]] == [FILL_IN, "dfr init --confirm-migration-complete"]


def test_check_shows_init_s_item_as_a_look(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    """dfr check is init's check phase merged with the plan: the item is a look, exit 0."""
    cfg = check_config()
    checklist = Checklist()
    kinesis = KinesisStreamInfo(cfg.source.kinesis_stream_arn, "ACTIVE", datetime(2026, 11, 20, tzinfo=UTC), 168,
                                10240, 1, 0, "KMS")
    ahead = cfg.model_copy(update={"baseline": BaselineConfig(start="at-timestamp",
                                                              cutover_at=datetime.now(UTC) + timedelta(hours=3))})
    init_cmd._check_cutover(ahead, CdcStreamInfo("c", "s", "ACTIVE", None, kinesis.arn, kinesis.created_at),
                            checklist, init_cmd.InitOptions(), kinesis)
    [item] = checklist.items
    assert item.state == "warn" and item.code == retention.AHEAD
    patch_plan(monkeypatch, stored(cfg))
    report = full(monkeypatch, cfg, CheckServices(tmp_path=tmp_path), FakeInit([*init_checks(), item], changes=[]))
    assert report.exit_code == 0
    text = render_text(report)
    # The 2026-12-18 redesign (G06): line 1 is the state, the look a row under it; --json keeps the verdict.
    assert text.splitlines()[0] == "not yet: replication has not started", text
    # The moment as rule 4 says it: its date too when it is not today's (3h on may pass midnight UTC).
    row = text.splitlines()[1]
    assert re.match(rf"  ! baseline: cutover_at (\d{{4}}-\d\d-\d\d )?{ahead.baseline.cutover_at:%H:%M} UTC \(in ",
                    row), text
    assert render_json(report)["verdict"] == ("check: replication would start; init's checks pass; 1 item "
                                                 "needs a look")
    assert "[cutover_ahead]" not in text and rendered_problems(text, strict_width=True) == []
    assert "[cutover_ahead]" in render_text(report, verbose=True)          # --verbose's and the record's
    assert [i for i in render_json(report)["items"] if i.get("code") == "cutover_ahead"]


def test_cutover_doubt_judges_by_the_margin_and_the_mode() -> None:
    now = datetime(2026, 12, 9, 5, 0, tzinfo=UTC)
    created = datetime(2026, 12, 1, tzinfo=UTC)
    doubt = retention.cutover_doubt
    assert doubt(now + retention.START_MARGIN, stream_created_at=created, now=now) is None
    ahead = doubt(now + retention.START_MARGIN + timedelta(seconds=1), stream_created_at=created, now=now)
    assert ahead is not None and ahead.code == "cutover_ahead"
    assert ahead.text == ("cutover_at 05:05 UTC (in 5m 1s) is later than this host's clock: the replicator would "
                          "skip what is written before it")
    before = doubt(created - timedelta(seconds=1), stream_created_at=created, now=now)
    assert before is not None and before.code == "cutover_before_stream"
    assert doubt(created - timedelta(seconds=1), stream_created_at=created, now=now, declared=False) is None
    assert doubt(created, stream_created_at=created, now=now) is None
    assert doubt(created - timedelta(days=1), stream_created_at=None, now=now) is None
    assert doubt(None, stream_created_at=created, now=now) is None
    # The 1970 that a number was read as is a time before the stream too.
    seventies = doubt(datetime(1970, 8, 23, 12, 6, 49, tzinfo=UTC), stream_created_at=created, now=now)
    assert seventies is not None and seventies.text.startswith("cutover_at 1970-08-23 12:06 UTC is before the Kinesis")
