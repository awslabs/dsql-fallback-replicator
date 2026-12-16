# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Catalog snapshots of the DSQL source and the Aurora target (requirements 17-1, 17-2; design §5.1).

Both sides produce the same model. The DSQL snapshot is cached in
``_dfr_meta.catalog_cache`` so records can be decoded while DSQL is unreachable.

Type names:
- DSQL and PostgreSQL: ``udt_name`` (``int4``, ``varchar``, ``timestamptz``; the enum or
  base type name for enums and domains). ``full_type`` is ``format_type()`` and is used
  for casts in generated SQL.
- MySQL: ``data_type`` (``tinyint``, ``varchar``, ``enum``). ``full_type`` is
  ``column_type`` (``tinyint(1)``, ``bigint unsigned``, ``enum('a','b')``).
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from typing import Any, Literal, Optional

from .db import TargetDb

CATALOG_FORMAT = 1
Side = Literal["dsql", "target"]


@dataclass(frozen=True)
class ColumnInfo:
    name: str
    ordinal: int
    type: str
    full_type: str
    nullable: bool
    default: Optional[str] = None
    generated: bool = False                 # computed column; never written
    identity: Optional[str] = None          # PostgreSQL: "always" | "by-default"
    sequence: Optional[str] = None          # PostgreSQL: owned sequence (serial / identity)
    auto_increment: bool = False            # MySQL
    auto_update: bool = False               # MySQL: ON UPDATE CURRENT_TIMESTAMP
    char_max_length: Optional[int] = None
    numeric_precision: Optional[int] = None
    numeric_scale: Optional[int] = None
    datetime_precision: Optional[int] = None
    cast_type: Optional[str] = None         # PostgreSQL target: format_type(atttypid, -1), no typmod
    unsigned: bool = False                  # MySQL
    enum_labels: Optional[tuple[str, ...]] = None   # PostgreSQL enum or MySQL ENUM/SET labels
    charset: Optional[str] = None           # MySQL
    collation: Optional[str] = None

    @property
    def has_default(self) -> bool:
        return self.default is not None or self.identity is not None or self.auto_increment


@dataclass(frozen=True)
class UniqueInfo:
    name: str
    columns: Optional[tuple[str, ...]]      # None for an expression index
    partial: bool = False                   # PostgreSQL index with a WHERE clause


@dataclass(frozen=True)
class ForeignKeyInfo:
    name: str
    columns: tuple[str, ...]
    ref_table: str                          # "schema.table"
    ref_columns: tuple[str, ...]
    on_delete: str = "NO ACTION"
    on_update: str = "NO ACTION"


@dataclass(frozen=True)
class TriggerInfo:
    name: str
    timing: str                             # BEFORE | AFTER | INSTEAD OF
    events: tuple[str, ...]                 # INSERT | UPDATE | DELETE | TRUNCATE
    enabled: str = "origin"                 # PostgreSQL: origin | replica | always | disabled
    definition: Optional[str] = None        # MySQL: body (for guard checks and saved_objects)
    definer: Optional[str] = None           # MySQL


@dataclass(frozen=True)
class TableInfo:
    schema: str
    name: str
    columns: tuple[ColumnInfo, ...]
    pk: tuple[str, ...]
    unique: tuple[UniqueInfo, ...] = ()
    foreign_keys: tuple[ForeignKeyInfo, ...] = ()
    triggers: tuple[TriggerInfo, ...] = ()

    @property
    def key(self) -> str:
        return f"{self.schema}.{self.name}"

    def column(self, name: str) -> Optional[ColumnInfo]:
        for col in self.columns:
            if col.name == name:
                return col
        return None

    @property
    def column_types(self) -> dict[str, str]:
        return {col.name: col.type for col in self.columns}


@dataclass(frozen=True)
class CatalogSnapshot:
    side: Side
    engine: str                             # aurora-dsql | aurora-postgresql | aurora-mysql
    tables: Mapping[str, TableInfo]
    taken_at: datetime
    server: Mapping[str, Any] = field(default_factory=dict)   # version, lower_case_table_names, ...

    def table(self, key: str) -> Optional[TableInfo]:
        return self.tables.get(key)

    def to_json(self) -> str:
        data = {
            "format": CATALOG_FORMAT,
            "side": self.side,
            "engine": self.engine,
            "taken_at": self.taken_at.astimezone(timezone.utc).isoformat(),
            "server": dict(self.server),
            "tables": [asdict(t) for t in sorted(self.tables.values(), key=lambda t: t.key)],
        }
        return json.dumps(data, sort_keys=True, separators=(",", ":"), ensure_ascii=False)

    @classmethod
    def from_json(cls, text: str) -> "CatalogSnapshot":
        data = json.loads(text)
        if data.get("format") != CATALOG_FORMAT:
            raise ValueError(f"catalog cache format {data.get('format')!r} is not {CATALOG_FORMAT}; run init")
        tables = {}
        for raw in data["tables"]:
            table = _table_from_dict(raw)
            tables[table.key] = table
        return cls(
            side=data["side"],
            engine=data["engine"],
            tables=tables,
            taken_at=datetime.fromisoformat(data["taken_at"]),
            server=data.get("server", {}),
        )


def _tuple(value: Any) -> Optional[tuple[Any, ...]]:
    return None if value is None else tuple(value)


def _table_from_dict(raw: dict[str, Any]) -> TableInfo:
    columns = tuple(ColumnInfo(**{**c, "enum_labels": _tuple(c.get("enum_labels"))}) for c in raw["columns"])
    return TableInfo(
        schema=raw["schema"],
        name=raw["name"],
        columns=columns,
        pk=tuple(raw["pk"]),
        unique=tuple(UniqueInfo(u["name"], _tuple(u["columns"]), u.get("partial", False)) for u in raw["unique"]),
        foreign_keys=tuple(
            ForeignKeyInfo(f["name"], tuple(f["columns"]), f["ref_table"], tuple(f["ref_columns"]),
                           f.get("on_delete", "NO ACTION"), f.get("on_update", "NO ACTION"))
            for f in raw["foreign_keys"]
        ),
        triggers=tuple(
            TriggerInfo(t["name"], t["timing"], tuple(t["events"]), t.get("enabled", "origin"),
                        t.get("definition"), t.get("definer"))
            for t in raw["triggers"]
        ),
    )


def now_utc() -> datetime:
    return datetime.now(timezone.utc)


# --------------------------------------------------------------------------- cache


def save_catalog(db: TargetDb, snapshot: CatalogSnapshot) -> None:
    """Upsert one side of ``_dfr_meta.catalog_cache``. The caller commits."""
    table = db.dialect.meta("catalog_cache")
    taken = snapshot.taken_at.astimezone(timezone.utc)
    if db.dialect.is_mysql:
        db.execute(
            f"INSERT INTO {table} (`side`, `snapshot_json`, `taken_at`) VALUES (%s, %s, %s) AS new "
            "ON DUPLICATE KEY UPDATE `snapshot_json` = new.`snapshot_json`, `taken_at` = new.`taken_at`",
            (snapshot.side, snapshot.to_json(), taken.replace(tzinfo=None)),
        )
    else:
        db.execute(
            f"INSERT INTO {table} (side, snapshot_json, taken_at) VALUES (%s, %s, %s) "
            "ON CONFLICT (side) DO UPDATE SET snapshot_json = EXCLUDED.snapshot_json, taken_at = EXCLUDED.taken_at",
            (snapshot.side, snapshot.to_json(), taken),
        )


def load_catalog(db: TargetDb, side: Side) -> Optional[CatalogSnapshot]:
    row = db.fetchone(f"SELECT snapshot_json FROM {db.dialect.meta('catalog_cache')} WHERE side = %s", (side,))
    return CatalogSnapshot.from_json(row[0]) if row else None


def collect_target_catalog(db: TargetDb, schemas: Optional[Iterable[str]] = None) -> CatalogSnapshot:
    """Read the target catalog. ``schemas`` limits the PostgreSQL schemas / MySQL databases."""
    if db.dialect.is_mysql:
        from . import mysql

        return mysql.collect(db, schemas)
    from . import pg

    return pg.collect(db, schemas)
