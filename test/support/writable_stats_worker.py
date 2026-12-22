#!/usr/bin/env python3
"""``simple_writable`` that also reports the true min/max of ``items.qty``, cacheable for an hour.

Lets a test check that a client forgets a table's statistics once it writes to it.
"""

from __future__ import annotations

import dataclasses
from typing import Any

import pyarrow as pa
from vgi._test_fixtures import simple_writable as sw
from vgi.catalog.catalog_interface import CatalogAttachResult, ColumnStatistics, TableColumnStatisticsResult, TableInfo


class StatsCatalog(sw.SimpleWritableCatalog):
    def catalog_attach(self, **kwargs: Any) -> CatalogAttachResult:
        return dataclasses.replace(super().catalog_attach(**kwargs), supports_column_statistics=True)

    def _all_table_infos(self, attach_opaque_data: bytes) -> dict[str, TableInfo]:
        infos = super()._all_table_infos(attach_opaque_data)
        infos["items"] = dataclasses.replace(infos["items"], supports_column_statistics=True)
        return infos

    def table_column_statistics_get(
        self, *, attach_opaque_data: Any, name: str, **kwargs: Any
    ) -> TableColumnStatisticsResult | None:
        if name != "items":
            return None
        with sw._connect(bytes(attach_opaque_data)) as conn:
            low, high = conn.execute('SELECT min(qty), max(qty) FROM "items"').fetchone()
        stats = ColumnStatistics("qty", pa.scalar(low, pa.int64()), pa.scalar(high, pa.int64()), has_null=False)
        return TableColumnStatisticsResult([stats], cache_max_age_seconds=3600)


class StatsWorker(sw.SimpleWritableWorker):
    catalog_interface = StatsCatalog


if __name__ == "__main__":
    StatsWorker.main()
