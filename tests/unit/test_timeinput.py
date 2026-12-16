# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""One grammar for every time a person types (``timeinput.moment``; STYLE rule 38; the benchmark
review of 2026-12-09, other10 and other11): ``admin checkpoint reset --to`` and ``admin checkpoint
replay --since`` take dfr's own form, as its screens show a time, and ISO 8601 with Z or an
offset, as ``baseline.cutover_at`` does. A time with no timezone is refused with the same time in
UTC; anything else with the one example. No test here reads the real clock: every moment is a
literal on both sides.
"""

from __future__ import annotations

from datetime import datetime, timezone

import pytest

from dsql_fallback_replicator import timeinput
from dsql_fallback_replicator.config.model import CUTOVER_EXAMPLE, CUTOVER_HINT, cutover_refusal
from dsql_fallback_replicator.errors import ConfigError
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.runnable import quote

UTC = timezone.utc


@pytest.mark.parametrize(("given", "expected"), [
    ("2026-12-03 04:59 UTC", datetime(2026, 12, 3, 4, 59, tzinfo=UTC)),           # dfr's own form
    ("2026-12-03 04:59:07 UTC", datetime(2026, 12, 3, 4, 59, 7, tzinfo=UTC)),     # with its seconds
    ("2026-12-03 04:59 utc", datetime(2026, 12, 3, 4, 59, tzinfo=UTC)),           # UTC in any case
    (" 2026-12-03 04:59 UTC ", datetime(2026, 12, 3, 4, 59, tzinfo=UTC)),
    ("2026-12-03T04:59:00Z", datetime(2026, 12, 3, 4, 59, tzinfo=UTC)),           # ISO with Z
    ("2026-12-03t04:59:00z", datetime(2026, 12, 3, 4, 59, tzinfo=UTC)),           # its letters in lower case
    ("2026-12-03T04:59Z", datetime(2026, 12, 3, 4, 59, tzinfo=UTC)),
    ("2026-12-03T13:59:00+09:00", datetime(2026, 12, 3, 4, 59, tzinfo=UTC)),      # an offset, in UTC once read
    ("2026-12-03T13:59:00+0900", datetime(2026, 12, 3, 4, 59, tzinfo=UTC)),
    ("2026-12-02 23:59-05:00", datetime(2026, 12, 3, 4, 59, tzinfo=UTC)),
    ("2026-12-03T04:59:00.25Z", datetime(2026, 12, 3, 4, 59, 0, 250000, tzinfo=UTC)),
])
def test_dfr_s_own_form_and_iso_with_a_timezone_are_read_in_utc(given: str, expected: datetime) -> None:
    moment = timeinput.moment(given, "--to")
    assert moment == expected and moment.utcoffset() == expected.utcoffset() and moment.tzinfo == UTC
    assert cutover_refusal(given) is None            # the same grammar as baseline.cutover_at


@pytest.mark.parametrize(("given", "what", "suggestion"), [
    ("2026-12-03 04:59", '--to "2026-12-03 04:59" has no timezone', "2026-12-03 04:59 UTC"),
    ("2026-12-03T04:59", "--to 2026-12-03T04:59 has no timezone", "2026-12-03 04:59 UTC"),
    ("2026-12-03t04:59:07", "--to 2026-12-03t04:59:07 has no timezone", "2026-12-03 04:59:07 UTC"),
    # dfr's form has no fraction of a second: ISO's Z keeps it.
    ("2026-12-03T04:59:00.5", "--to 2026-12-03T04:59:00.5 has no timezone", "2026-12-03T04:59:00.5Z"),
])
def test_a_time_with_no_timezone_is_refused_with_the_same_time_in_utc(given: str, what: str,
                                                                     suggestion: str) -> None:
    """Never read as UTC (D2): a checkpoint moved by a guessed zone replays or skips hours. It said
    ``has no timezone: add Z or +09:00`` (main._reset_position) and ``needs a timezone`` with a
    November example (admin_checkpoint._parse_time)."""
    with pytest.raises(timeinput.TimeRefused) as refused:
        timeinput.moment(given, "--to")
    assert refused.value.what == what and refused.value.suggestion == suggestion
    assert timeinput.moment(suggestion, "--to").tzinfo == UTC          # the suggestion is a time it takes
    assert refused.value.action == f"give the time in UTC, as dfr's screens do: {quote(suggestion)}"
    assert isinstance(refused.value, ConfigError) and refused.value.exit_code == ExitCode.CONFIG_ERROR
    assert "+09:00" not in refused.value.action and "2026-11-" not in refused.value.action


@pytest.mark.parametrize(("given", "what"), [
    ("20261209", "--since 20261209 is a number, not a time"),
    ("@1700000000", "--since @1700000000 is a number, not a time"),           # GNU date's epoch form
    ("2026-12-03", "--since 2026-12-03 is a date without a time"),
    ("04:59 UTC", '--since "04:59 UTC" has no date'),                           # today-only: later (D3)
    ("04:59", "--since 04:59 has no date"),
    ("2026-12-03 25:00 UTC", '--since "2026-12-03 25:00 UTC" is not a real date and time'),
    ("2026-02-30T04:59:00Z", "--since 2026-02-30T04:59:00Z is not a real date and time"),
    ("2026-12-03T04:59:00+24:00", "--since 2026-12-03T04:59:00+24:00 is not a real date and time"),
    ("2026-02-30 04:59", '--since "2026-02-30 04:59" is not a real date and time'),   # no zone, and no day either
    ("yesterday", "--since yesterday is not a time dfr reads"),
    ("30m ago", '--since "30m ago" is not a time dfr reads'),                   # relative: a read filter's (D3)
    ("-1h", "--since -1h is not a time dfr reads"),
    ("   ", "--since is empty, not a time"),
])
def test_anything_else_is_refused_with_the_one_example(given: str, what: str) -> None:
    with pytest.raises(timeinput.TimeRefused) as refused:
        timeinput.moment(given, "--since")
    assert (refused.value.what, refused.value.action, refused.value.suggestion) == (what, CUTOVER_HINT, None)
    assert CUTOVER_EXAMPLE in CUTOVER_HINT and timeinput.EXAMPLE == CUTOVER_EXAMPLE


def test_a_long_value_is_cut_in_the_refusal() -> None:
    with pytest.raises(timeinput.TimeRefused) as refused:
        timeinput.moment("x" * 300, "--to")
    assert refused.value.what == f"--to {'x' * 40} is not a time dfr reads"
    assert refused.value.text == "x" * 300 and refused.value.option == "--to"


def test_the_iso_example_is_the_same_moment_as_dfr_s() -> None:
    """The admin shell's scripts take ISO (RESTORE_TIME, CUTOVER_AT): their example is the same
    moment as the one every screen shows (other11: 2026-11-20T09:00:00Z before)."""
    assert timeinput.moment(timeinput.ISO_EXAMPLE, "x") == timeinput.moment(timeinput.EXAMPLE, "x")


# --------------------------------------------------------------------------- a read filter's time (other30)

FILTER_NOW = datetime(2026, 11, 30, 10, 0, 5, tzinfo=timezone.utc)     # pinned: never the real clock


@pytest.mark.parametrize(("given", "expected"), [
    ("-1h", datetime(2026, 11, 30, 9, 0, 5, tzinfo=timezone.utc)),
    ("-90s", datetime(2026, 11, 30, 9, 58, 35, tzinfo=timezone.utc)),
    ("30m ago", datetime(2026, 11, 30, 9, 30, 5, tzinfo=timezone.utc)),
    ("2d  ago", datetime(2026, 11, 28, 10, 0, 5, tzinfo=timezone.utc)),
    ("-1w", datetime(2026, 11, 23, 10, 0, 5, tzinfo=timezone.utc)),
    ("now", FILTER_NOW),
    ("today", datetime(2026, 11, 30, tzinfo=timezone.utc)),
    ("Yesterday", datetime(2026, 11, 29, tzinfo=timezone.utc)),
    ("09:30", datetime(2026, 11, 30, 9, 30, tzinfo=timezone.utc)),
    ("2026-11-29", datetime(2026, 11, 29, tzinfo=timezone.utc)),
    ("2026-11-29 23:15:07", datetime(2026, 11, 29, 23, 15, 7, tzinfo=timezone.utc)),
    ("2026-11-29 23:15 UTC", datetime(2026, 11, 29, 23, 15, tzinfo=timezone.utc)),
    ("2026-11-29T23:15:00+09:00", datetime(2026, 11, 29, 14, 15, tzinfo=timezone.utc)),
])
def test_a_read_filter_takes_the_journal_s_forms_as_utc(given: str, expected: datetime) -> None:
    """``dfr logs --activity --since``: what journalctl's --since takes under the wrapper's TZ=UTC,
    resolved once against now. Only a read filter: a time that changes something stays exact."""
    assert timeinput.filter_moment(given, "--since", FILTER_NOW) == expected


@pytest.mark.parametrize("given", ["1h", "an hour ago", "-1y", "25:00", "2026-13-01", ""])
def test_a_read_filter_refuses_anything_else_with_its_forms(given: str) -> None:
    with pytest.raises(ConfigError) as caught:
        timeinput.filter_moment(given, "--until", FILTER_NOW)
    assert caught.value.what.startswith("--until ")
