# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""CDC payloads in the documented envelope format, for tests."""

from __future__ import annotations

import json
from typing import Any, Optional

CLUSTER = "exampleclusterid0123456789"


def change(table: str, op: str, row: dict[str, Any], ts_ns: int, *, tx: str = "tx1",
           record_id: Optional[str] = None, total: int = 1, version: Optional[str] = "1.1",
           with_transaction: bool = True) -> bytes:
    schema, name = table.split(".")
    source: dict[str, Any] = {"ts_ms": ts_ns // 1_000_000, "ts_ns": ts_ns, "txId": tx, "schema": schema,
                              "table": name, "db": "postgres", "cluster": CLUSTER}
    if version is not None:
        source["version"] = version
    document: dict[str, Any] = {
        "type": "full",
        "op": op,
        "before": row if op == "d" else None,
        "after": None if op == "d" else row,
        "source": source,
        "ts_ms": ts_ns // 1_000_000 + 125,
        "ts_ns": ts_ns + 125_000_000,
    }
    if with_transaction:
        document["transaction"] = {"total_records": total, "record_id": record_id or f"{tx}-{json.dumps(row)}"}
    return json.dumps(document).encode("utf-8")


def chunked(table: str, ts_ns: int, chunk_id: str, total_fragments: int, crc32c: int, *, tx: str = "tx1") -> bytes:
    schema, name = table.split(".")
    return json.dumps({
        "type": "chunked", "op": "c", "before": None, "after": None,
        "source": {"version": "1.1", "ts_ms": ts_ns // 1_000_000, "ts_ns": ts_ns, "txId": tx, "schema": schema,
                   "table": name, "db": "postgres", "cluster": CLUSTER},
        "chunked": {"after": {"chunk_id": chunk_id, "total_fragments": total_fragments, "crc32c": str(crc32c)}},
        "ts_ms": ts_ns // 1_000_000, "ts_ns": ts_ns,
        "transaction": {"total_records": 1, "record_id": f"{tx}-{chunk_id}"},
    }).encode("utf-8")


def fragment(chunk_id: str, index: int, data: str) -> bytes:
    return json.dumps({"type": "fragment", "chunk_id": chunk_id, "index": index, "data": data}).encode("utf-8")
