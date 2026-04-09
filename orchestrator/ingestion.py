from __future__ import annotations

import dlt

from orchestrator.config import DLT_DATASET_NAME, DLT_PIPELINE_NAME, WAREHOUSE_PATH
from orchestrator.dlt_sources import dummyjson_source, fetch_dummyjson_snapshot
from shared import IngestFlowResult, RelationRowCount


def run_dummyjson_raw_ingestion() -> IngestFlowResult:
    """Fetch DummyJSON and load the normalized raw tables into DuckDB with dlt."""

    WAREHOUSE_PATH.parent.mkdir(parents=True, exist_ok=True)
    snapshot = fetch_dummyjson_snapshot()

    pipeline = dlt.pipeline(
        pipeline_name=DLT_PIPELINE_NAME,
        destination=dlt.destinations.duckdb(str(WAREHOUSE_PATH)),
        dataset_name=DLT_DATASET_NAME,
        dev_mode=False,
    )
    load_info = pipeline.run(dummyjson_source(snapshot=snapshot))
    load_info.raise_on_failed_jobs()

    raw_row_counts = (
        RelationRowCount("raw.raw_dummyjson__products", len(snapshot.products)),
        RelationRowCount("raw.raw_dummyjson__product_reviews", len(snapshot.product_reviews)),
        RelationRowCount("raw.raw_dummyjson__carts", len(snapshot.carts)),
        RelationRowCount("raw.raw_dummyjson__cart_lines", len(snapshot.cart_lines)),
    )
    return IngestFlowResult(
        pipeline_name=DLT_PIPELINE_NAME,
        dataset_name=DLT_DATASET_NAME,
        destination_database_path=WAREHOUSE_PATH,
        source_load_timestamp_utc=snapshot.source_load_timestamp_utc,
        load_ids=tuple(load_info.loads_ids),
        raw_row_counts=raw_row_counts,
    )
