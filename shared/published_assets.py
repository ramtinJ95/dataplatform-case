from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .project_paths import build_project_paths

_MANIFEST_PATH = build_project_paths().dbt_dir / "target" / "manifest.json"


@dataclass(frozen=True, slots=True)
class PublishedAssetDefinition:
    """Published mart metadata derived from dbt artifacts."""

    relation_name: str
    asset_kind: str
    grain: str
    description: str


def load_published_asset_definitions(
    manifest_path: Path | None = None,
) -> tuple[PublishedAssetDefinition, ...]:
    """Load published asset metadata from the dbt manifest artifact."""

    manifest = _load_manifest(manifest_path or _MANIFEST_PATH)
    if manifest is None:
        return ()

    raw_nodes = manifest.get("nodes")
    if not isinstance(raw_nodes, Mapping):
        return ()

    published_assets: list[PublishedAssetDefinition] = []
    for raw_node in raw_nodes.values():
        published_asset = _build_published_asset_definition(raw_node)
        if published_asset is not None:
            published_assets.append(published_asset)

    return tuple(sorted(published_assets, key=lambda asset: asset.relation_name))


def load_published_relation_names(manifest_path: Path | None = None) -> tuple[str, ...]:
    """Return the relation names for all published assets in the manifest."""

    return tuple(
        published_asset.relation_name
        for published_asset in load_published_asset_definitions(manifest_path=manifest_path)
    )


def _load_manifest(manifest_path: Path) -> dict[str, Any] | None:
    if not manifest_path.exists():
        return None

    raw_manifest = json.loads(manifest_path.read_text())
    if not isinstance(raw_manifest, dict):
        raise TypeError("dbt manifest must be a JSON object")
    return {str(key): value for key, value in raw_manifest.items()}


def _build_published_asset_definition(node: object) -> PublishedAssetDefinition | None:
    if not isinstance(node, Mapping):
        return None

    node_mapping = {str(key): value for key, value in node.items()}
    if node_mapping.get("resource_type") != "model":
        return None

    meta = _node_meta(node_mapping)
    if not _is_published_asset(meta):
        return None

    name = _required_string(node_mapping, "name")
    schema = _required_string(node_mapping, "schema")
    alias = _optional_string(node_mapping.get("alias")) or name
    description = _required_string(node_mapping, "description")

    return PublishedAssetDefinition(
        relation_name=f"{schema}.{alias}",
        asset_kind=_required_string(meta, "asset_kind"),
        grain=_required_string(meta, "grain"),
        description=description,
    )


def _node_meta(node_mapping: Mapping[str, object]) -> dict[str, object]:
    merged_meta: dict[str, object] = {}

    config = node_mapping.get("config")
    if isinstance(config, Mapping):
        config_mapping = {str(key): value for key, value in config.items()}
        config_meta = config_mapping.get("meta")
        if isinstance(config_meta, Mapping):
            merged_meta.update({str(key): value for key, value in config_meta.items()})

    node_meta = node_mapping.get("meta")
    if isinstance(node_meta, Mapping):
        merged_meta.update({str(key): value for key, value in node_meta.items()})

    return merged_meta


def _is_published_asset(meta: Mapping[str, object]) -> bool:
    value = meta.get("published_asset")
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        return value.lower() == "true"
    return False


def _required_string(data: Mapping[str, object], key: str) -> str:
    value = _optional_string(data.get(key))
    if value is None:
        raise ValueError(f"dbt published asset metadata field {key!r} is required")
    return value


def _optional_string(value: object) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise TypeError("dbt published asset metadata values must be strings")
    return value
