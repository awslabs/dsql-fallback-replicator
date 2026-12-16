# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""PostgreSQL statements are sent with $n placeholders and psycopg's RawCursor (D73)."""

import pytest

from dsql_fallback_replicator.target.db import numbered


def test_placeholders_become_numbered_in_order() -> None:
    assert numbered("INSERT INTO t VALUES (%s::int, %s), (%s, %s)") == "INSERT INTO t VALUES ($1::int, $2), ($3, $4)"


def test_doubled_percent_is_one_literal_percent_as_psycopg_does() -> None:
    assert numbered("SELECT %s, 100%%, 'a%%s'") == "SELECT $1, 100%, 'a%s'"


def test_a_statement_without_placeholders_is_unchanged() -> None:
    assert numbered("SELECT 1") == "SELECT 1"


def test_more_placeholders_than_postgresql_allows_are_refused() -> None:
    with pytest.raises(ValueError, match="65535"):
        numbered(", ".join(["%s"] * 65_536))
    assert numbered(", ".join(["%s"] * 65_535)).endswith("$65535")
