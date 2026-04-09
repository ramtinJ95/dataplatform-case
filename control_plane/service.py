from __future__ import annotations

import asyncio
from collections.abc import Mapping
from datetime import timedelta
from typing import Any, cast
from uuid import UUID

from prefect.client.orchestration import get_client
from prefect.client.schemas.objects import FlowRun
from prefect.client.schemas.sorting import DeploymentSort, FlowRunSort
from prefect.deployments import run_deployment

from control_plane.models import (
    ArtifactSummaryResponse,
    DeploymentResponse,
    FlowRunResponse,
    HealthResponse,
    PublishedAssetResponse,
    RelationRowCountResponse,
    TriggerRunResponse,
)
from orchestrator.artifact_metadata import load_artifact_runtime_summary
from orchestrator.config import (
    ARTIFACT_DEPLOYMENT_FULL_NAMES,
    ARTIFACT_FLOW_NAMES,
    INGEST_DEPLOYMENT_FULL_NAME,
    TRANSFORM_DEPLOYMENT_FULL_NAME,
)
from shared import RelationRowCount, load_published_asset_definitions

ALLOWED_ARTIFACT_DEPLOYMENTS = set(ARTIFACT_DEPLOYMENT_FULL_NAMES)
ALLOWED_ARTIFACT_FLOWS = set(ARTIFACT_FLOW_NAMES)


def get_health_response() -> HealthResponse:
    """Return a lightweight health view over Prefect reachability and artifact metadata."""

    prefect_api_available = _prefect_api_available()
    artifact_summary_available = load_artifact_runtime_summary() is not None
    return HealthResponse(
        status="ok" if prefect_api_available else "degraded",
        prefect_api_available=prefect_api_available,
        artifact_summary_available=artifact_summary_available,
    )


def list_published_assets() -> list[PublishedAssetResponse]:
    """List the published marts exposed by the reviewer-facing control plane."""

    summary = load_artifact_runtime_summary()
    latest_row_counts = {} if summary is None else _row_counts_by_relation(summary.published_row_counts)
    return [
        PublishedAssetResponse(
            relation_name=asset.relation_name,
            asset_kind=asset.asset_kind,
            grain=asset.grain,
            description=asset.description,
            latest_row_count=latest_row_counts.get(asset.relation_name),
        )
        for asset in load_published_asset_definitions()
    ]


def get_artifact_summary_response() -> ArtifactSummaryResponse | None:
    """Return the persisted artifact runtime summary if the pipeline has been run."""

    summary = load_artifact_runtime_summary()
    if summary is None:
        return None

    return ArtifactSummaryResponse(
        generated_at_utc=summary.generated_at_utc,
        latest_source_load_timestamp_utc=summary.latest_source_load_timestamp_utc,
        latest_raw_load_ids=list(summary.latest_raw_load_ids),
        raw_row_counts=_relation_row_counts_to_response(summary.raw_row_counts),
        published_row_counts=_relation_row_counts_to_response(summary.published_row_counts),
        dbt_executed_node_count=summary.dbt_executed_node_count,
        warehouse_path=summary.warehouse_path,
    )


def list_artifact_deployments() -> list[DeploymentResponse]:
    """Return the two Prefect deployments used by the local demo stack."""

    with get_client(sync_client=True) as client:
        flows = client.read_flows(limit=50)
        deployments = client.read_deployments(limit=50, sort=DeploymentSort.NAME_ASC)

    flow_names_by_id = {str(flow.id): flow.name for flow in flows}
    artifact_deployments: list[DeploymentResponse] = []
    for deployment in deployments:
        flow_name = flow_names_by_id.get(str(deployment.flow_id))
        if flow_name is None:
            continue

        full_name = _deployment_full_name(flow_name, deployment.name)
        if full_name not in ALLOWED_ARTIFACT_DEPLOYMENTS:
            continue

        artifact_deployments.append(
            DeploymentResponse(
                id=str(deployment.id),
                flow_name=flow_name,
                deployment_name=deployment.name,
                full_name=full_name,
                entrypoint=deployment.entrypoint,
                parameters=_coerce_mapping(deployment.parameters),
                tags=list(deployment.tags),
                status=_stringify_value(deployment.status),
            )
        )

    return artifact_deployments


def list_recent_artifact_flow_runs(limit: int = 20) -> list[FlowRunResponse]:
    """Return recent flow runs associated with the two artifact deployments."""

    with get_client(sync_client=True) as client:
        flows = client.read_flows(limit=50)
        deployments = client.read_deployments(limit=50)
        flow_runs = client.read_flow_runs(
            limit=max(limit * 10, 50),
            sort=FlowRunSort.START_TIME_DESC,
        )

    flow_names_by_id = {str(flow.id): flow.name for flow in flows}
    deployments_by_id = {str(deployment.id): deployment for deployment in deployments}

    artifact_runs: list[FlowRunResponse] = []
    for flow_run in flow_runs:
        flow_name = flow_names_by_id.get(str(flow_run.flow_id))
        deployment_name = None
        if flow_run.deployment_id is not None:
            deployment = deployments_by_id.get(str(flow_run.deployment_id))
            deployment_name = None if deployment is None else deployment.name

        if deployment_name is not None:
            if flow_name is None:
                continue

            full_name = _deployment_full_name(flow_name, deployment_name)
            if full_name not in ALLOWED_ARTIFACT_DEPLOYMENTS:
                continue
        elif flow_name not in ALLOWED_ARTIFACT_FLOWS:
            continue

        artifact_runs.append(
            _build_flow_run_response(
                flow_run=flow_run,
                flow_name=flow_name,
                deployment_name=deployment_name,
            )
        )
        if len(artifact_runs) >= limit:
            break

    return artifact_runs


def get_artifact_flow_run(flow_run_id: str) -> FlowRunResponse:
    """Return detailed metadata for a single artifact flow run."""

    flow_run_uuid = UUID(flow_run_id)
    with get_client(sync_client=True) as client:
        flow_run = client.read_flow_run(flow_run_uuid)
        flow = client.read_flow(flow_run.flow_id)
        deployment = None
        if flow_run.deployment_id is not None:
            deployment = client.read_deployment(flow_run.deployment_id)

    flow_name = flow.name
    deployment_name = None if deployment is None else deployment.name
    if deployment_name is not None:
        full_name = _deployment_full_name(flow_name, deployment_name)
        if full_name not in ALLOWED_ARTIFACT_DEPLOYMENTS:
            raise ValueError("Flow run does not belong to the artifact deployments.")
    elif flow_name not in ALLOWED_ARTIFACT_FLOWS:
        raise ValueError("Flow run does not belong to the artifact flows.")

    return _build_flow_run_response(
        flow_run=flow_run,
        flow_name=flow_name,
        deployment_name=deployment_name,
    )


def trigger_ingest_deployment_run() -> TriggerRunResponse:
    """Trigger the raw-ingestion deployment and return the created flow-run metadata."""

    return _trigger_deployment_run(INGEST_DEPLOYMENT_FULL_NAME)


def trigger_transform_deployment_run(ingest_before_transform: bool) -> TriggerRunResponse:
    """Trigger the transform deployment and return the created flow-run metadata."""

    return _trigger_deployment_run(
        TRANSFORM_DEPLOYMENT_FULL_NAME,
        parameters={"ingest_before_transform": ingest_before_transform},
    )


def _prefect_api_available() -> bool:
    try:
        with get_client(sync_client=True) as client:
            client.read_flows(limit=1)
        return True
    except Exception:
        return False


def _row_counts_by_relation(relation_row_counts: tuple[RelationRowCount, ...]) -> dict[str, int]:
    return {
        relation_row_count.relation_name: relation_row_count.row_count
        for relation_row_count in relation_row_counts
    }


def _relation_row_counts_to_response(
    relation_row_counts: tuple[RelationRowCount, ...],
) -> list[RelationRowCountResponse]:
    return [
        RelationRowCountResponse(
            relation_name=relation_row_count.relation_name,
            row_count=relation_row_count.row_count,
        )
        for relation_row_count in relation_row_counts
    ]


def _deployment_full_name(flow_name: str, deployment_name: str) -> str:
    return f"{flow_name}/{deployment_name}"


def _build_flow_run_response(
    flow_run: FlowRun,
    flow_name: str | None,
    deployment_name: str | None,
) -> FlowRunResponse:
    return FlowRunResponse(
        id=str(flow_run.id),
        name=flow_run.name,
        flow_name=flow_name,
        deployment_name=deployment_name,
        state_name=flow_run.state_name,
        state_type=_stringify_value(flow_run.state_type),
        expected_start_time=flow_run.expected_start_time,
        start_time=flow_run.start_time,
        end_time=flow_run.end_time,
        total_run_time_seconds=_timedelta_to_seconds(flow_run.total_run_time),
        parameters=_coerce_mapping(flow_run.parameters),
        tags=list(flow_run.tags),
    )


def _trigger_deployment_run(
    deployment_name: str,
    parameters: dict[str, Any] | None = None,
) -> TriggerRunResponse:
    run_kwargs: dict[str, Any] = {"name": deployment_name, "timeout": 0}
    if parameters is not None:
        run_kwargs["parameters"] = parameters

    flow_run = _run_deployment_sync(**run_kwargs)
    return TriggerRunResponse(
        deployment_name=deployment_name,
        flow_run_id=str(flow_run.id),
        flow_run_name=flow_run.name,
        state_name=flow_run.state_name,
    )


def _coerce_mapping(value: object) -> dict[str, Any]:
    if isinstance(value, Mapping):
        return {str(key): item for key, item in value.items()}
    return {}


def _stringify_value(value: object) -> str | None:
    if value is None:
        return None

    raw_value = getattr(value, "value", value)
    return str(raw_value)


def _timedelta_to_seconds(value: timedelta | None) -> float | None:
    if value is None:
        return None
    return value.total_seconds()


def _run_deployment_sync(**kwargs: Any) -> FlowRun:
    flow_run_or_coroutine = run_deployment(**kwargs)
    if asyncio.iscoroutine(flow_run_or_coroutine):
        return cast(FlowRun, asyncio.run(flow_run_or_coroutine))
    return cast(FlowRun, flow_run_or_coroutine)
