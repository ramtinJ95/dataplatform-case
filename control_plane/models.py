from __future__ import annotations

from datetime import datetime
from typing import Any

from pydantic import BaseModel, Field


class HealthResponse(BaseModel):
    """Top-level health response for the local control plane."""

    status: str
    prefect_api_available: bool
    artifact_summary_available: bool


class RelationRowCountResponse(BaseModel):
    """Published row-count observation returned by the control plane."""

    relation_name: str
    row_count: int


class PublishedAssetResponse(BaseModel):
    """Static asset metadata enriched with the latest known published row count."""

    relation_name: str
    asset_kind: str
    grain: str
    description: str
    latest_row_count: int | None = None


class ArtifactSummaryResponse(BaseModel):
    """Persisted runtime summary built from the most recent successful flow runs."""

    generated_at_utc: datetime
    latest_source_load_timestamp_utc: datetime | None = None
    latest_raw_load_ids: list[str] = Field(default_factory=list)
    raw_row_counts: list[RelationRowCountResponse] = Field(default_factory=list)
    published_row_counts: list[RelationRowCountResponse] = Field(default_factory=list)
    dbt_executed_node_count: int | None = None
    warehouse_path: str | None = None


class DeploymentResponse(BaseModel):
    """Deployment metadata exposed by the orchestration control plane."""

    id: str
    flow_name: str
    deployment_name: str
    full_name: str
    entrypoint: str | None = None
    parameters: dict[str, Any] = Field(default_factory=dict)
    tags: list[str] = Field(default_factory=list)
    status: str | None = None


class FlowRunResponse(BaseModel):
    """Recent flow-run metadata exposed by the orchestration control plane."""

    id: str
    name: str
    flow_name: str | None = None
    deployment_name: str | None = None
    state_name: str | None = None
    state_type: str | None = None
    expected_start_time: datetime | None = None
    start_time: datetime | None = None
    end_time: datetime | None = None
    total_run_time_seconds: float | None = None
    parameters: dict[str, Any] = Field(default_factory=dict)
    tags: list[str] = Field(default_factory=list)


class TriggerTransformRunRequest(BaseModel):
    """Request body for launching the transform deployment."""

    ingest_before_transform: bool = True


class TriggerRunResponse(BaseModel):
    """Acknowledgement returned when the control plane triggers a deployment."""

    deployment_name: str
    flow_run_id: str
    flow_run_name: str
    state_name: str | None = None
