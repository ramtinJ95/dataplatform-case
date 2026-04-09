from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import duckdb

from orchestrator.config import WAREHOUSE_PATH
from shared import IngestFlowResult, RelationRowCount, TransformFlowResult

ARTIFACT_RUNTIME_SCHEMA = "ops"
SUMMARY_TABLE = f"{ARTIFACT_RUNTIME_SCHEMA}.artifact_runtime_summary"
LOAD_IDS_TABLE = f"{ARTIFACT_RUNTIME_SCHEMA}.artifact_runtime_load_ids"
RELATION_COUNTS_TABLE = f"{ARTIFACT_RUNTIME_SCHEMA}.artifact_runtime_relation_counts"


@dataclass(frozen=True, slots=True)
class ArtifactRuntimeSummary:
    """Small persisted summary used by the control plane and reviewer demo stack."""

    generated_at_utc: datetime
    latest_source_load_timestamp_utc: datetime | None = None
    latest_raw_load_ids: tuple[str, ...] = ()
    raw_row_counts: tuple[RelationRowCount, ...] = ()
    published_row_counts: tuple[RelationRowCount, ...] = ()
    dbt_executed_node_count: int | None = None
    warehouse_path: str | None = None


def load_artifact_runtime_summary(read_only: bool = True) -> ArtifactRuntimeSummary | None:
    """Load the persisted artifact runtime summary from DuckDB if it exists."""

    if not WAREHOUSE_PATH.exists():
        return None

    connection = _open_runtime_connection(read_only=read_only)
    try:
        _configure_connection(connection)
        if not _runtime_tables_exist(connection):
            return None

        summary_row = connection.execute(
            f"""
            select
                generated_at_utc,
                latest_source_load_timestamp_utc,
                dbt_executed_node_count,
                warehouse_path
            from {SUMMARY_TABLE}
            limit 1
            """
        ).fetchone()
        if summary_row is None:
            return None

        return ArtifactRuntimeSummary(
            generated_at_utc=_required_datetime(summary_row[0], "generated_at_utc"),
            latest_source_load_timestamp_utc=_optional_datetime(summary_row[1]),
            latest_raw_load_ids=_load_latest_raw_load_ids(connection),
            raw_row_counts=_load_relation_row_counts(connection, relation_group="raw"),
            published_row_counts=_load_relation_row_counts(connection, relation_group="published"),
            dbt_executed_node_count=_optional_int(summary_row[2]),
            warehouse_path=_optional_string(summary_row[3]),
        )
    finally:
        connection.close()


def write_ingest_runtime_summary(result: IngestFlowResult) -> Path:
    """Persist the latest ingestion summary into DuckDB for control-plane lookups."""

    existing = load_artifact_runtime_summary(read_only=False)
    summary = ArtifactRuntimeSummary(
        generated_at_utc=datetime.now(UTC),
        latest_source_load_timestamp_utc=result.source_load_timestamp_utc,
        latest_raw_load_ids=result.load_ids,
        raw_row_counts=result.raw_row_counts,
        published_row_counts=() if existing is None else existing.published_row_counts,
        dbt_executed_node_count=None if existing is None else existing.dbt_executed_node_count,
        warehouse_path=str(result.destination_database_path),
    )
    _write_artifact_runtime_summary(summary)
    return WAREHOUSE_PATH


def write_transform_runtime_summary(result: TransformFlowResult) -> Path:
    """Persist the latest transform summary into DuckDB for control-plane lookups."""

    existing = load_artifact_runtime_summary(read_only=False)
    latest_source_load_timestamp_utc = (
        None if result.ingest_result is None else result.ingest_result.source_load_timestamp_utc
    )
    latest_raw_load_ids = () if result.ingest_result is None else result.ingest_result.load_ids
    raw_row_counts = () if result.ingest_result is None else result.ingest_result.raw_row_counts
    warehouse_path = (
        None if result.ingest_result is None else str(result.ingest_result.destination_database_path)
    )

    if existing is not None and result.ingest_result is None:
        latest_source_load_timestamp_utc = existing.latest_source_load_timestamp_utc
        latest_raw_load_ids = existing.latest_raw_load_ids
        raw_row_counts = existing.raw_row_counts
        warehouse_path = existing.warehouse_path

    summary = ArtifactRuntimeSummary(
        generated_at_utc=datetime.now(UTC),
        latest_source_load_timestamp_utc=latest_source_load_timestamp_utc,
        latest_raw_load_ids=latest_raw_load_ids,
        raw_row_counts=raw_row_counts,
        published_row_counts=result.dbt_build_result.published_row_counts,
        dbt_executed_node_count=result.dbt_build_result.executed_node_count,
        warehouse_path=warehouse_path or str(WAREHOUSE_PATH),
    )
    _write_artifact_runtime_summary(summary)
    return WAREHOUSE_PATH


def _write_artifact_runtime_summary(summary: ArtifactRuntimeSummary) -> None:
    """Write the latest runtime summary tables into the warehouse."""

    WAREHOUSE_PATH.parent.mkdir(parents=True, exist_ok=True)
    connection = _open_runtime_connection(read_only=False)
    try:
        _configure_connection(connection)
        _ensure_runtime_tables(connection)
        connection.execute("begin")
        try:
            connection.execute(f"delete from {SUMMARY_TABLE}")
            connection.execute(f"delete from {LOAD_IDS_TABLE}")
            connection.execute(f"delete from {RELATION_COUNTS_TABLE}")
            connection.execute(
                f"""
                insert into {SUMMARY_TABLE} (
                    generated_at_utc,
                    latest_source_load_timestamp_utc,
                    dbt_executed_node_count,
                    warehouse_path
                )
                values (?, ?, ?, ?)
                """,
                [
                    summary.generated_at_utc,
                    summary.latest_source_load_timestamp_utc,
                    summary.dbt_executed_node_count,
                    summary.warehouse_path,
                ],
            )

            load_id_rows = [
                (load_order, load_id)
                for load_order, load_id in enumerate(summary.latest_raw_load_ids, start=1)
            ]
            if load_id_rows:
                connection.executemany(
                    f"insert into {LOAD_IDS_TABLE} (load_order, load_id) values (?, ?)",
                    load_id_rows,
                )

            relation_count_rows = [
                ("raw", row_count.relation_name, row_count.row_count)
                for row_count in summary.raw_row_counts
            ] + [
                ("published", row_count.relation_name, row_count.row_count)
                for row_count in summary.published_row_counts
            ]
            if relation_count_rows:
                connection.executemany(
                    f"""
                    insert into {RELATION_COUNTS_TABLE} (
                        relation_group,
                        relation_name,
                        row_count
                    )
                    values (?, ?, ?)
                    """,
                    relation_count_rows,
                )
            connection.execute("commit")
        except Exception:
            connection.execute("rollback")
            raise
    finally:
        connection.close()


def _open_runtime_connection(read_only: bool) -> duckdb.DuckDBPyConnection:
    try:
        return duckdb.connect(str(WAREHOUSE_PATH), read_only=read_only)
    except duckdb.ConnectionException:
        if read_only:
            return duckdb.connect(str(WAREHOUSE_PATH), read_only=False)
        raise


def _configure_connection(connection: duckdb.DuckDBPyConnection) -> None:
    connection.execute("set TimeZone = 'UTC'")


def _ensure_runtime_tables(connection: duckdb.DuckDBPyConnection) -> None:
    connection.execute(f"create schema if not exists {ARTIFACT_RUNTIME_SCHEMA}")
    connection.execute(
        f"""
        create table if not exists {SUMMARY_TABLE} (
            generated_at_utc timestamp with time zone not null,
            latest_source_load_timestamp_utc timestamp with time zone,
            dbt_executed_node_count bigint,
            warehouse_path varchar
        )
        """
    )
    connection.execute(
        f"""
        create table if not exists {LOAD_IDS_TABLE} (
            load_order integer not null,
            load_id varchar not null
        )
        """
    )
    connection.execute(
        f"""
        create table if not exists {RELATION_COUNTS_TABLE} (
            relation_group varchar not null,
            relation_name varchar not null,
            row_count bigint not null
        )
        """
    )


def _runtime_tables_exist(connection: duckdb.DuckDBPyConnection) -> bool:
    existing_tables = {
        str(table_name)
        for (table_name,) in connection.execute(
            """
            select table_name
            from information_schema.tables
            where table_schema = ?
            """,
            [ARTIFACT_RUNTIME_SCHEMA],
        ).fetchall()
    }
    return {
        "artifact_runtime_summary",
        "artifact_runtime_load_ids",
        "artifact_runtime_relation_counts",
    }.issubset(existing_tables)


def _load_latest_raw_load_ids(connection: duckdb.DuckDBPyConnection) -> tuple[str, ...]:
    rows = connection.execute(
        f"""
        select load_id
        from {LOAD_IDS_TABLE}
        order by load_order
        """
    ).fetchall()
    return tuple(str(load_id) for (load_id,) in rows)


def _load_relation_row_counts(
    connection: duckdb.DuckDBPyConnection,
    relation_group: str,
) -> tuple[RelationRowCount, ...]:
    rows = connection.execute(
        f"""
        select relation_name, row_count
        from {RELATION_COUNTS_TABLE}
        where relation_group = ?
        order by relation_name
        """,
        [relation_group],
    ).fetchall()
    return tuple(
        RelationRowCount(
            relation_name=_required_string(relation_name, "relation_name"),
            row_count=_required_int(row_count, "row_count"),
        )
        for relation_name, row_count in rows
    )


def _required_datetime(value: object, field_name: str) -> datetime:
    if isinstance(value, datetime):
        return value
    if isinstance(value, str):
        return datetime.fromisoformat(value)
    raise TypeError(f"Artifact runtime summary field {field_name!r} must be a datetime")


def _optional_datetime(value: object) -> datetime | None:
    if value is None:
        return None
    return _required_datetime(value, "timestamp")


def _required_string(value: object, field_name: str) -> str:
    if not isinstance(value, str):
        raise TypeError(f"Artifact runtime summary field {field_name!r} must be a string")
    return value


def _optional_string(value: object) -> str | None:
    if value is None:
        return None
    return _required_string(value, "string")


def _required_int(value: object, field_name: str) -> int:
    coerced_value = _optional_int(value)
    if coerced_value is None:
        raise TypeError(f"Artifact runtime summary field {field_name!r} is required")
    return coerced_value


def _optional_int(value: object) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool):
        raise TypeError("Artifact runtime summary integer value cannot be a boolean")
    if isinstance(value, int):
        return value
    if isinstance(value, float) and value.is_integer():
        return int(value)
    if isinstance(value, str):
        return int(value)
    raise TypeError("Artifact runtime summary integer value must be int-compatible")
