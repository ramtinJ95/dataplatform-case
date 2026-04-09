from __future__ import annotations

from fastapi import FastAPI, HTTPException, Query
from prefect.exceptions import ObjectNotFound

from control_plane.models import (
    ArtifactSummaryResponse,
    DeploymentResponse,
    FlowRunResponse,
    HealthResponse,
    PublishedAssetResponse,
    TriggerRunResponse,
    TriggerTransformRunRequest,
)
from control_plane.service import (
    get_artifact_flow_run,
    get_artifact_summary_response,
    get_health_response,
    list_artifact_deployments,
    list_published_assets,
    list_recent_artifact_flow_runs,
    trigger_ingest_deployment_run,
    trigger_transform_deployment_run,
)

app = FastAPI(
    title="DummyJSON Artifact Control Plane",
    version="0.1.0",
    description=(
        "Reviewer-facing API for the local DummyJSON ELT artifact. "
        "It exposes published assets plus Prefect-backed deployment and flow-run controls."
    ),
)


@app.get("/health", response_model=HealthResponse)
def health() -> HealthResponse:
    """Return the control-plane health view."""

    return get_health_response()


@app.get("/assets", response_model=list[PublishedAssetResponse])
def list_assets() -> list[PublishedAssetResponse]:
    """List the marts published by the artifact along with latest known row counts."""

    return list_published_assets()


@app.get("/artifact-summary", response_model=ArtifactSummaryResponse)
def artifact_summary() -> ArtifactSummaryResponse:
    """Return the latest persisted runtime summary written by the Prefect flows."""

    summary = get_artifact_summary_response()
    if summary is None:
        raise HTTPException(status_code=404, detail="No artifact runtime summary exists yet.")
    return summary


@app.get("/orchestration/deployments", response_model=list[DeploymentResponse])
def list_deployments() -> list[DeploymentResponse]:
    """List the two Prefect deployments managed by this artifact."""

    try:
        return list_artifact_deployments()
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Prefect API unavailable: {exc}") from exc


@app.get("/orchestration/runs", response_model=list[FlowRunResponse])
def list_runs(limit: int = Query(default=20, ge=1, le=100)) -> list[FlowRunResponse]:
    """List recent flow runs for the artifact deployments."""

    try:
        return list_recent_artifact_flow_runs(limit=limit)
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Prefect API unavailable: {exc}") from exc


@app.get("/orchestration/runs/{flow_run_id}", response_model=FlowRunResponse)
def get_run(flow_run_id: str) -> FlowRunResponse:
    """Return detailed metadata for a single artifact flow run."""

    try:
        return get_artifact_flow_run(flow_run_id)
    except ObjectNotFound as exc:
        raise HTTPException(status_code=404, detail="Artifact flow run not found.") from exc
    except ValueError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Prefect API unavailable: {exc}") from exc


@app.post("/orchestration/runs/ingest", response_model=TriggerRunResponse, status_code=202)
def trigger_ingest_run() -> TriggerRunResponse:
    """Trigger the raw-ingestion deployment."""

    try:
        return trigger_ingest_deployment_run()
    except Exception as exc:
        raise HTTPException(
            status_code=503, detail=f"Failed to trigger ingest deployment: {exc}"
        ) from exc


@app.post("/orchestration/runs/transform", response_model=TriggerRunResponse, status_code=202)
def trigger_transform_run(request: TriggerTransformRunRequest) -> TriggerRunResponse:
    """Trigger the transform deployment with optional upstream ingestion."""

    try:
        return trigger_transform_deployment_run(
            ingest_before_transform=request.ingest_before_transform,
        )
    except Exception as exc:
        raise HTTPException(
            status_code=503,
            detail=f"Failed to trigger transform deployment: {exc}",
        ) from exc
