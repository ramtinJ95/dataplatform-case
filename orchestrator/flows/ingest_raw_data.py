from __future__ import annotations

from prefect import flow, get_run_logger, task

from orchestrator.artifact_metadata import write_ingest_runtime_summary
from orchestrator.config import INGEST_RAW_DATA_FLOW_NAME
from orchestrator.ingestion import run_dummyjson_raw_ingestion
from shared import IngestFlowResult


@task(retries=2, retry_delay_seconds=1)
def run_raw_ingestion_task() -> IngestFlowResult:
    """Load the four normalized DummyJSON raw tables into DuckDB with dlt."""

    result = run_dummyjson_raw_ingestion()
    logger = get_run_logger()
    logger.info(
        "Loaded raw dataset %s into %s with load ids %s",
        result.dataset_name,
        result.destination_database_path,
        list(result.load_ids),
    )
    return result


@task
def write_ingest_runtime_summary_task(result: IngestFlowResult) -> str:
    """Persist the latest ingest metadata for the control plane and demo stack."""

    summary_path = write_ingest_runtime_summary(result)
    logger = get_run_logger()
    logger.info("Updated artifact runtime summary at %s", summary_path)
    return str(summary_path)


@flow(name=INGEST_RAW_DATA_FLOW_NAME, log_prints=True)
def ingest_raw_data_flow() -> IngestFlowResult:
    """Prefect flow that ingests DummyJSON source data into raw DuckDB tables."""

    result = run_raw_ingestion_task()
    write_ingest_runtime_summary_task(result)
    logger = get_run_logger()
    logger.info(
        "Raw ingestion completed with %s raw relations",
        len(result.raw_row_counts),
    )
    return result
