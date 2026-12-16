# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Reassemble an oversized CDC record from its fragments (requirements 4-3, 4-4; design §3.6).

From the CDC record format documentation: sort a chunk's fragments by ``index``, concatenate
their ``data`` strings, and the result is the original ``before`` or ``after`` object as JSON
text. ``crc32c`` on the main record is a CRC32C over that concatenated string, as a decimal.

The full record is built by splicing the image text into the main record's JSON instead of
parsing and re-serializing it, so every number keeps the exact digits DSQL wrote. The result
is parsed again by the normal path (``build_batch``), which validates it.
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Mapping, Sequence
from decimal import Decimal

import google_crc32c

from .decode import DecodeError, dump_json


class ReassemblyError(ValueError):
    code = "reassembly_invalid"


def join(fragments: Sequence[str]) -> str:
    """Fragment texts, already in ``index`` order."""
    return "".join(fragments)


def checksum(image: str) -> int:
    """CRC32C of the image text: its UTF-8 bytes, as Kinesis delivered them."""
    return int(google_crc32c.value(image.encode("utf-8")))


def synthesize(main_text: str, images: Mapping[str, str]) -> bytes:
    """The ``full`` record equivalent to a ``chunked`` main record and its reassembled images."""
    try:
        document = json.loads(main_text, parse_float=Decimal)
    except ValueError as exc:
        raise ReassemblyError(f"main record is not valid JSON: {exc}") from None
    if not isinstance(document, dict) or document.get("type") != "chunked" or not isinstance(
            document.get("chunked"), dict):
        raise ReassemblyError("main record is not a chunked record")
    if set(images) - {"before", "after"} or set(images) != set(document["chunked"]):
        raise ReassemblyError(f"images {sorted(images)} do not match the chunked references "
                              f"{sorted(document['chunked'])}")
    token = uuid.uuid4().hex
    placeholders = {name: f"\x00dfr-image-{name}-{token}\x00" for name in images}
    document["type"] = "full"
    del document["chunked"]
    for name, placeholder in placeholders.items():
        document[name] = placeholder
    try:
        text = dump_json(document)
    except DecodeError as exc:
        raise ReassemblyError(str(exc)) from None
    for name, placeholder in placeholders.items():
        quoted = dump_json(placeholder)
        if text.count(quoted) != 1:
            raise ReassemblyError(f"cannot place the {name} image")
        text = text.replace(quoted, images[name])
    return text.encode("utf-8")
