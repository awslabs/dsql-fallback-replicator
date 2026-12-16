# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Single-precision values as DSQL prints them and as a FLOAT or real column stores them."""

from __future__ import annotations

import struct


def single(value: float) -> float:
    """What a FLOAT (or real) column stores for ``value``, widened back to a double."""
    return struct.unpack("f", struct.pack("f", value))[0]


def pg_text(value: float) -> str:
    """The shortest text that reads back as the same single: how DSQL prints a real, and so the
    number in the CDC record."""
    stored = single(value)
    for digits in range(1, 10):
        text = f"{stored:.{digits}g}"
        if single(float(text)) == stored:
            return text
    raise AssertionError(value)
