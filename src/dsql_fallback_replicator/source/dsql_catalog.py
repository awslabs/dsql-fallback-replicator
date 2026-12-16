# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The Aurora DSQL source catalog (requirements 17-1, 17-2; design §5.1).

The snapshot is the decoding authority: a CDC value is decoded by its DSQL column type.
It is cached in ``_dfr_meta.catalog_cache`` so decoding keeps working while DSQL is
unreachable, which is exactly when a rollback may be needed.

Only ``information_schema`` is queried. ``connection`` is any PostgreSQL-protocol
connection wrapped in ``TargetDb`` (the DSQL connector's psycopg connection in production,
a PostgreSQL container in tests).
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import Optional

from ..target import pg
from ..target.catalog import CatalogSnapshot, TableInfo, now_utc
from ..target.db import TargetDb

ENGINE = "aurora-dsql"
CANARY_TABLE = "_dfr_canary"


def collect_dsql_catalog(connection: TargetDb, cluster_id: str,
                         schemas: Optional[Iterable[str]] = None) -> CatalogSnapshot:
    columns = pg.collect_columns(connection, schemas)
    pks, uniques, fks = pg.collect_constraints(connection, schemas)
    tables: dict[str, TableInfo] = {}
    for (schema, table), cols in columns.items():
        info = TableInfo(
            schema=schema,
            name=table,
            columns=tuple(cols),
            pk=pks.get((schema, table), ()),
            unique=tuple(uniques.get((schema, table), [])),
            foreign_keys=tuple(fks.get((schema, table), [])),
        )
        tables[info.key] = info
    connection.rollback()  # end the read transaction; DSQL transactions are time-limited
    return CatalogSnapshot(side="dsql", engine=ENGINE, tables=tables, taken_at=now_utc(),
                           server={"cluster_id": cluster_id})
