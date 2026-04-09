from __future__ import annotations

import asyncio
from typing import Any, cast

from prefect import serve
from prefect.deployments.runner import RunnerDeployment
from prefect.flows import Flow

from orchestrator.config import INGEST_DEPLOYMENT_NAME, TRANSFORM_DEPLOYMENT_NAME
from orchestrator.flows.ingest_raw_data import ingest_raw_data_flow
from orchestrator.flows.transform_dbt import transform_dbt_flow


def build_runner_deployments() -> tuple[RunnerDeployment, RunnerDeployment]:
    """Build the two served deployments used by the Docker demo stack."""

    ingest_deployment = _to_deployment_sync(
        ingest_raw_data_flow,
        name=INGEST_DEPLOYMENT_NAME,
        description="Load DummyJSON products, reviews, carts, and cart lines into raw DuckDB tables.",
        tags=["dummyjson", "raw", "artifact-demo"],
    )
    transform_deployment = _to_deployment_sync(
        transform_dbt_flow,
        name=TRANSFORM_DEPLOYMENT_NAME,
        parameters={"ingest_before_transform": True},
        description="Optionally ingest DummyJSON raw data, then run dbt build for the analytical graph.",
        tags=["dummyjson", "dbt", "artifact-demo"],
    )
    return ingest_deployment, transform_deployment


def main() -> None:
    """Serve the two artifact deployments from a single local runner process."""

    deployments = build_runner_deployments()
    serve(*deployments, print_starting_message=False)


def _to_deployment_sync(
    flow: Flow[..., Any],
    **kwargs: Any,
) -> RunnerDeployment:
    deployment_or_coroutine = flow.to_deployment(**kwargs)
    if asyncio.iscoroutine(deployment_or_coroutine):
        return cast(RunnerDeployment, asyncio.run(deployment_or_coroutine))
    return cast(RunnerDeployment, deployment_or_coroutine)


if __name__ == "__main__":
    main()
