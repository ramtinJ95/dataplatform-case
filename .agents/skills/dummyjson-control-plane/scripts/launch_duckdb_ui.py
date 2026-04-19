#!/usr/bin/env python3
from __future__ import annotations

import argparse
import os
import shutil
import subprocess
import sys
from pathlib import Path

DEFAULT_WAREHOUSE_VOLUME = "dataplatform-case_warehouse_data"
DEFAULT_UI_PORT = 4213
DEFAULT_WAREHOUSE_ALIAS = "warehouse"


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Copy the warehouse from the Docker volume and launch the host DuckDB UI.",
    )
    parser.add_argument(
        "--warehouse-volume",
        default=os.getenv("DUCKDB_WAREHOUSE_VOLUME", DEFAULT_WAREHOUSE_VOLUME),
        help="Docker named volume that stores warehouse.duckdb.",
    )
    parser.add_argument(
        "--warehouse-alias",
        default=os.getenv("DUCKDB_WAREHOUSE_ALIAS", DEFAULT_WAREHOUSE_ALIAS),
        help="Database alias to use when attaching the warehouse.",
    )
    parser.add_argument(
        "--ui-port",
        type=int,
        default=int(os.getenv("DUCKDB_UI_PORT", str(DEFAULT_UI_PORT))),
        help="Local port for the DuckDB UI server.",
    )
    parser.add_argument(
        "--copy-only",
        action="store_true",
        help="Only refresh the host-local warehouse copy and do not launch the UI.",
    )
    return parser


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()

    repo_root = Path(__file__).resolve().parents[4]
    local_dir = repo_root / ".local"
    local_dir.mkdir(exist_ok=True)

    warehouse_copy_path = local_dir / "warehouse.duckdb"
    ui_catalog_path = local_dir / "duckdb-ui-catalog.duckdb"

    copy_warehouse_from_volume(
        warehouse_volume=str(args.warehouse_volume),
        warehouse_copy_path=warehouse_copy_path,
    )

    if args.copy_only:
        print(warehouse_copy_path)
        return 0

    for path in (ui_catalog_path, Path(f"{ui_catalog_path}.wal")):
        if path.exists():
            path.unlink()

    duckdb_path = shutil.which("duckdb")
    if duckdb_path is None:
        fallback_duckdb_path = Path.home() / ".local" / "bin" / "duckdb"
        if fallback_duckdb_path.exists():
            duckdb_path = str(fallback_duckdb_path)
    if duckdb_path is None:
        raise SystemExit(
            "DuckDB CLI is not available on the host PATH. Install it first, for example with "
            "`curl https://install.duckdb.org | sh`."
        )

    env = os.environ.copy()
    env["ui_local_port"] = str(args.ui_port)
    command = [
        duckdb_path,
        str(ui_catalog_path),
        "-cmd",
        (
            f"ATTACH '{warehouse_copy_path}' AS "
            f'"{str(args.warehouse_alias).replace("\"", "\"\"")}" (READ_ONLY);'
        ),
        "-ui",
    ]
    subprocess.Popen(
        command,
        env=env,
        cwd=repo_root,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        start_new_session=True,
    )

    print(
        f"Copied warehouse to {warehouse_copy_path}\n"
        f"DuckDB UI launched on http://localhost:{args.ui_port}/\n"
        f"Attached warehouse alias: {args.warehouse_alias}"
    )
    return 0


def copy_warehouse_from_volume(*, warehouse_volume: str, warehouse_copy_path: Path) -> None:
    command = [
        "docker",
        "run",
        "--rm",
        "-v",
        f"{warehouse_volume}:/from:ro",
        "-v",
        f"{warehouse_copy_path.parent}:/to",
        "-e",
        f"HOST_UID={os.getuid()}",
        "-e",
        f"HOST_GID={os.getgid()}",
        "alpine",
        "sh",
        "-lc",
        (
            "cp -f /from/warehouse.duckdb /to/warehouse.duckdb && "
            "chown \"$HOST_UID:$HOST_GID\" /to /to/warehouse.duckdb"
        ),
    ]
    subprocess.run(command, check=True)


if __name__ == "__main__":
    raise SystemExit(main())
