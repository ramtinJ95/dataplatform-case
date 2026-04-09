from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from pathlib import Path


@dataclass(frozen=True, slots=True)
class RelationRowCount:
    """Row count observed for a named warehouse relation."""

    relation_name: str
    row_count: int


@dataclass(frozen=True, slots=True)
class IngestFlowResult:
    """Typed result returned by the raw ingestion Prefect flow."""

    pipeline_name: str
    dataset_name: str
    destination_database_path: Path
    source_load_timestamp_utc: datetime
    load_ids: tuple[str, ...]
    raw_row_counts: tuple[RelationRowCount, ...]


@dataclass(frozen=True, slots=True)
class DbtBuildResult:
    """Typed result returned by the dbt transform Prefect flow."""

    command: tuple[str, ...]
    project_dir: Path
    profiles_dir: Path
    executed_node_count: int
    published_row_counts: tuple[RelationRowCount, ...]


@dataclass(frozen=True, slots=True)
class TransformFlowResult:
    """Typed result for the transformation flow, including any upstream ingestion run."""

    ingest_result: IngestFlowResult | None
    dbt_build_result: DbtBuildResult

