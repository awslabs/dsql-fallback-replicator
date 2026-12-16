# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Canonical PK serialization (task 3.3, requirement 5-2-3)."""

from __future__ import annotations

import uuid
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal

import pytest
from hypothesis import assume, given
from hypothesis import strategies as st

from dsql_fallback_replicator.mapping.pk import (
    HASH_PREFIX,
    MAX_CHARS,
    SEPARATOR,
    PkError,
    canonical_pk,
    canonical_value,
    display_pk,
)
from dsql_fallback_replicator.record.decode import END_OF_DAY, INFINITY, NEG_INFINITY

scalar = st.one_of(
    st.integers(min_value=-(2**63), max_value=2**63 - 1),
    st.decimals(allow_nan=False, allow_infinity=False),
    st.text(),
    st.binary(max_size=64),
    st.uuids(),
    st.dates(),
    st.booleans(),
    st.datetimes(timezones=st.just(timezone.utc)),
)


def test_examples() -> None:
    assert canonical_pk([1001, 42]) == f"1001{SEPARATOR}42"
    assert canonical_value(Decimal("1.50")) == "1.5"
    assert canonical_value(Decimal("1E+2")) == "100"
    assert canonical_value(Decimal("-0.00")) == "0"
    assert canonical_value(b"\x00\xff") == "00ff"
    assert canonical_value(uuid.UUID("550E8400-E29B-41D4-A716-446655440000")) == "550e8400-e29b-41d4-a716-446655440000"
    assert canonical_value(True) == "t" and canonical_value(False) == "f"
    assert canonical_value(date(2024, 3, 15)) == "2024-03-15"
    assert canonical_value(datetime(2024, 3, 15, 1, 2, 3)) == "2024-03-15T01:02:03.000000"
    assert canonical_value(datetime(2024, 3, 15, 1, 2, 3, tzinfo=timezone.utc)) == "2024-03-15T01:02:03.000000Z"
    assert canonical_value(time(1, 2, 3, 4)) == "01:02:03.000004"
    assert canonical_value(timedelta(days=1, microseconds=5)) == "86400000005"
    assert (canonical_value(INFINITY), canonical_value(NEG_INFINITY), canonical_value(END_OF_DAY)) == \
        ("infinity", "-infinity", "24:00:00")


@given(st.integers(min_value=-(10**30), max_value=10**30), st.integers(min_value=0, max_value=20))
def test_decimal_and_integer_forms_of_one_number_match(number: int, zeros: int) -> None:
    padded = Decimal(f"{number}.{'0' * zeros}") if zeros else Decimal(number)
    assert canonical_pk([padded]) == canonical_pk([number])


@given(st.decimals(allow_nan=False, allow_infinity=False), st.integers(min_value=0, max_value=10))
def test_trailing_zeros_do_not_change_the_key(value: Decimal, extra: int) -> None:
    sign, digits, exponent = value.as_tuple()
    widened = Decimal((sign, digits + (0,) * extra, exponent - extra))
    assert widened == value
    assert canonical_value(widened) == canonical_value(value)


def test_numbers_beyond_the_default_decimal_precision_stay_distinct() -> None:
    """Decimal.normalize() rounds to 28 digits by default; 29-digit keys must not merge."""
    big = 10**28
    assert canonical_value(Decimal(big + 1)) != canonical_value(Decimal(big))
    assert canonical_value(Decimal("9" * 1000)) == "9" * 1000


@given(st.uuids())
def test_uuid_text_case_does_not_matter(value: uuid.UUID) -> None:
    assert canonical_value(uuid.UUID(str(value).upper())) == canonical_value(value)


@given(st.datetimes(timezones=st.just(timezone.utc)), st.integers(min_value=-14 * 60, max_value=14 * 60))
def test_same_instant_in_another_zone_matches(moment: datetime, offset_minutes: int) -> None:
    zone = timezone(timedelta(minutes=offset_minutes))
    try:
        shifted = moment.astimezone(zone)
    except OverflowError:
        assume(False)
    assert canonical_value(shifted) == canonical_value(moment)


@given(st.lists(scalar, min_size=1, max_size=4), st.lists(scalar, min_size=1, max_size=4))
def test_different_keys_never_collide(a: list, b: list) -> None:
    def normalized(values: list) -> list:
        return [canonical_value(v) for v in values]

    assume(normalized(a) != normalized(b))
    assert canonical_pk(a) != canonical_pk(b)


@given(st.text(), st.text(), st.text())
def test_separator_inside_values_cannot_merge_columns(x: str, y: str, z: str) -> None:
    left = [x + SEPARATOR + y, z]
    right = [x, y + SEPARATOR + z]
    assert canonical_pk(left) != canonical_pk(right)


def test_long_keys_are_hashed_and_cannot_be_forged() -> None:
    long_key = canonical_pk(["x" * (MAX_CHARS + 1)])
    assert long_key.startswith(HASH_PREFIX) and len(long_key) == len(HASH_PREFIX) + 64
    # A natural value that spells the hash form is escaped, so it stays distinct.
    forged = canonical_pk([long_key])
    assert forged != long_key and not forged.startswith(HASH_PREFIX)


def test_multibyte_keys_are_hashed_by_byte_length() -> None:
    key = canonical_pk(["한" * 700])        # 700 chars, 2100 bytes
    assert key.startswith(HASH_PREFIX)
    key = canonical_pk(["한" * 600])        # 600 chars, 1800 bytes
    assert not key.startswith(HASH_PREFIX)


def test_null_and_unsupported_values() -> None:
    with pytest.raises(PkError):
        canonical_pk([None])
    with pytest.raises(PkError):
        canonical_pk([])
    with pytest.raises(PkError):
        canonical_pk([object()])


def test_display_form() -> None:
    assert display_pk(canonical_pk([1, "a"])) == "1 | a"
