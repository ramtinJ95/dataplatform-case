from __future__ import annotations

from prefect import flow, get_run_logger, task

from orchestrator.artifact_metadata import write_transform_runtime_summary
from orchestrator.config import TRANSFORM_DBT_FLOW_NAME
from orchestrator.dbt_runner import run_dbt_build
from orchestrator.flows.ingest_raw_data import ingest_raw_data_flow
from shared import DbtBuildResult, TransformFlowResult


@task
def run_dbt_build_task() -> DbtBuildResult:
    """Execute dbt build against the local DuckDB warehouse."""

    result = run_dbt_build()
    logger = get_run_logger()
    logger.info(
        "dbt build completed with %s executed nodes",
        result.executed_node_count,
    )
    return result


@task
def write_transform_runtime_summary_task(result: TransformFlowResult) -> str:
    """Persist the latest transform metadata for the control plane and demo stack."""

    summary_path = write_transform_runtime_summary(result)
    logger = get_run_logger()
    logger.info("Updated artifact runtime summary at %s", summary_path)
    return str(summary_path)


@flow(name=TRANSFORM_DBT_FLOW_NAME, log_prints=True)
def transform_dbt_flow(ingest_before_transform: bool = True) -> TransformFlowResult:
    """Prefect flow that optionally ingests raw data, then runs the dbt transformation graph."""

    ingest_result = ingest_raw_data_flow() if ingest_before_transform else None
    dbt_build_result = run_dbt_build_task()
    result = TransformFlowResult(
        ingest_result=ingest_result,
        dbt_build_result=dbt_build_result,
    )
    write_transform_runtime_summary_task(result)
    logger = get_run_logger()
    logger.info(
        "Transformation completed for %s published relations",
        len(dbt_build_result.published_row_counts),
    )
    return result
