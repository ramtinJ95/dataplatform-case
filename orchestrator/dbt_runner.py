from __future__ import annotations

import os
from collections.abc import Iterator, Sized
from contextlib import contextmanager
from pathlib import Path

import duckdb
from dbt.cli.main import dbtRunner

from orchestrator.config import WAREHOUSE_PATH
from shared import (
    WAREHOUSE_PATH_ENV_VAR,
    DbtBuildResult,
    RelationRowCount,
    build_project_paths,
    load_published_relation_names,
)


def run_dbt_build() -> DbtBuildResult:
    """Execute `dbt build` against the repo-local dbt project and DuckDB warehouse."""

    project_paths = build_project_paths()
    command = (
        "build",
        "--project-dir",
        str(project_paths.dbt_dir),
        "--profiles-dir",
        str(project_paths.dbt_dir),
    )
    with _dbt_duckdb_path_env(WAREHOUSE_PATH):
        result = dbtRunner().invoke(list(command))
    if not result.success:
        raise RuntimeError(f"dbt build failed: {result.exception!r}")

    published_relation_names = load_published_relation_names()
    if not published_relation_names:
        raise RuntimeError("dbt manifest does not define any published assets")

    published_row_counts = inspect_relation_row_counts(
        database_path=WAREHOUSE_PATH,
        relation_names=published_relation_names,
    )
    executed_node_count = _count_executed_nodes(result.result)
    return DbtBuildResult(
        command=command,
        project_dir=project_paths.dbt_dir,
        profiles_dir=project_paths.dbt_dir,
        executed_node_count=executed_node_count,
        published_row_counts=published_row_counts,
    )


def inspect_relation_row_counts(
    database_path: Path,
    relation_names: tuple[str, ...],
) -> tuple[RelationRowCount, ...]:
    """Read row counts for the named warehouse relations from DuckDB."""

    connection = duckdb.connect(str(database_path))
    try:
        row_counts = tuple(
            RelationRowCount(
                relation_name=relation_name,
                row_count=_fetch_relation_row_count(connection, relation_name),
            )
            for relation_name in relation_names
        )
    finally:
        connection.close()
    return row_counts


@contextmanager
def _dbt_duckdb_path_env(warehouse_path: Path) -> Iterator[None]:
    """Temporarily pin dbt to the same DuckDB path used by ingestion."""

    previous_value = os.environ.get(WAREHOUSE_PATH_ENV_VAR)
    os.environ[WAREHOUSE_PATH_ENV_VAR] = str(warehouse_path)
    try:
        yield
    finally:
        if previous_value is None:
            os.environ.pop(WAREHOUSE_PATH_ENV_VAR, None)
        else:
            os.environ[WAREHOUSE_PATH_ENV_VAR] = previous_value


def _count_executed_nodes(result_object: object) -> int:
    """Return the number of nodes reported by a dbt invocation result payload."""

    if isinstance(result_object, Sized):
        return len(result_object)
    return 0


def _fetch_relation_row_count(connection: duckdb.DuckDBPyConnection, relation_name: str) -> int:
    """Return the row count for a fully qualified DuckDB relation name."""

    query = f"select count(*) as row_count from {relation_name}"
    row = connection.sql(query).fetchone()
    if row is None:
        raise RuntimeError(f"Relation {relation_name} did not return a row count")
    return int(row[0])
