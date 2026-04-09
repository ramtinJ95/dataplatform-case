from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

WAREHOUSE_PATH_ENV_VAR = "DBT_DUCKDB_PATH"


@dataclass(frozen=True, slots=True)
class ProjectPaths:
    """Canonical repository paths used across the artifact."""

    repo_root: Path
    dbt_dir: Path
    local_dir: Path
    default_warehouse_path: Path


def build_project_paths() -> ProjectPaths:
    """Build the canonical set of repository paths."""

    repo_root = Path(__file__).resolve().parent.parent
    local_dir = repo_root / ".local"
    return ProjectPaths(
        repo_root=repo_root,
        dbt_dir=repo_root / "dbt",
        local_dir=local_dir,
        default_warehouse_path=local_dir / "warehouse.duckdb",
    )


def build_warehouse_path() -> Path:
    """Return the DuckDB warehouse path shared by ingestion and dbt."""

    project_paths = build_project_paths()
    configured_path = os.getenv(WAREHOUSE_PATH_ENV_VAR)
    if not configured_path:
        return project_paths.default_warehouse_path

    warehouse_path = Path(configured_path).expanduser()
    if not warehouse_path.is_absolute():
        warehouse_path = project_paths.repo_root / warehouse_path
    return warehouse_path
