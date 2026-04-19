#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from pathlib import Path
from dataclasses import dataclass
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

DEFAULT_BASE_URL = "http://127.0.0.1:8000"
TERMINAL_STATE_TYPES = {"COMPLETED", "FAILED", "CANCELLED", "CRASHED"}


@dataclass(frozen=True, slots=True)
class ControlPlaneError(Exception):
    """Raised when the local control plane request fails."""

    message: str

    def __str__(self) -> str:
        return self.message


def build_parser() -> argparse.ArgumentParser:
    """Build the CLI parser for the control-plane helper."""

    parser = argparse.ArgumentParser(
        description="Query the local DummyJSON artifact control plane.",
    )
    parser.add_argument(
        "--base-url",
        default=os.getenv("CONTROL_PLANE_URL", DEFAULT_BASE_URL),
        help="Control-plane base URL. Defaults to %(default)s or CONTROL_PLANE_URL.",
    )

    subparsers = parser.add_subparsers(dest="command", required=True)

    subparsers.add_parser("health")
    subparsers.add_parser("assets")
    subparsers.add_parser("artifact-summary")
    duckdb_ui_parser = subparsers.add_parser("duckdb-ui")
    duckdb_ui_parser.add_argument("--copy-only", action="store_true")
    subparsers.add_parser("deployments")

    runs_parser = subparsers.add_parser("runs")
    runs_parser.add_argument("--limit", type=int, default=20)

    run_parser = subparsers.add_parser("run")
    run_parser.add_argument("flow_run_id")

    wait_parser = subparsers.add_parser("wait-run")
    wait_parser.add_argument("flow_run_id")
    wait_parser.add_argument("--timeout", type=float, default=300.0)
    wait_parser.add_argument("--interval", type=float, default=2.0)

    ingest_parser = subparsers.add_parser("trigger-ingest")
    ingest_parser.add_argument("--wait", action="store_true")
    ingest_parser.add_argument("--timeout", type=float, default=300.0)
    ingest_parser.add_argument("--interval", type=float, default=2.0)

    transform_parser = subparsers.add_parser("trigger-transform")
    transform_parser.add_argument("--skip-ingest", action="store_true")
    transform_parser.add_argument("--wait", action="store_true")
    transform_parser.add_argument("--timeout", type=float, default=300.0)
    transform_parser.add_argument("--interval", type=float, default=2.0)

    return parser


def main() -> int:
    """Run the helper CLI and print the JSON response."""

    parser = build_parser()
    args = parser.parse_args()

    try:
        response = dispatch_command(args)
    except ControlPlaneError as exc:
        print(str(exc), file=sys.stderr)
        return 1

    print(json.dumps(response, indent=2))
    return 0


def dispatch_command(args: argparse.Namespace) -> Any:
    """Dispatch a parsed command to the matching control-plane endpoint."""

    base_url = str(args.base_url)
    command = str(args.command)

    if command == "health":
        return request_json(base_url, "GET", "/health")
    if command == "assets":
        return request_json(base_url, "GET", "/assets")
    if command == "artifact-summary":
        return request_json(base_url, "GET", "/artifact-summary")
    if command == "duckdb-ui":
        return launch_duckdb_ui(copy_only=bool(args.copy_only))
    if command == "deployments":
        return request_json(base_url, "GET", "/orchestration/deployments")
    if command == "runs":
        return request_json(
            base_url,
            "GET",
            "/orchestration/runs",
            query={"limit": int(args.limit)},
        )
    if command == "run":
        return request_json(base_url, "GET", f"/orchestration/runs/{args.flow_run_id}")
    if command == "wait-run":
        return wait_for_run(
            base_url,
            flow_run_id=str(args.flow_run_id),
            timeout=float(args.timeout),
            interval=float(args.interval),
        )
    if command == "trigger-ingest":
        trigger_response = request_json(base_url, "POST", "/orchestration/runs/ingest")
        if not args.wait:
            return trigger_response
        return {
            "trigger": trigger_response,
            "final_run": wait_for_run(
                base_url,
                flow_run_id=str(trigger_response["flow_run_id"]),
                timeout=float(args.timeout),
                interval=float(args.interval),
            ),
        }
    if command == "trigger-transform":
        trigger_response = request_json(
            base_url,
            "POST",
            "/orchestration/runs/transform",
            payload={"ingest_before_transform": not bool(args.skip_ingest)},
        )
        if not args.wait:
            return trigger_response
        return {
            "trigger": trigger_response,
            "final_run": wait_for_run(
                base_url,
                flow_run_id=str(trigger_response["flow_run_id"]),
                timeout=float(args.timeout),
                interval=float(args.interval),
            ),
        }

    raise ControlPlaneError(f"Unknown command: {command}")


def wait_for_run(
    base_url: str,
    *,
    flow_run_id: str,
    timeout: float,
    interval: float,
) -> Any:
    """Poll a flow run until it reaches a terminal Prefect state."""

    deadline = time.monotonic() + timeout
    while True:
        flow_run = request_json(base_url, "GET", f"/orchestration/runs/{flow_run_id}")
        state_type = str(flow_run.get("state_type") or "").upper()
        if state_type in TERMINAL_STATE_TYPES:
            return flow_run

        if time.monotonic() >= deadline:
            raise ControlPlaneError(
                f"Timed out waiting for flow run {flow_run_id} to finish.",
            )

        time.sleep(interval)


def request_json(
    base_url: str,
    method: str,
    path: str,
    *,
    payload: dict[str, Any] | None = None,
    query: dict[str, Any] | None = None,
    timeout: float = 10.0,
) -> Any:
    """Send an HTTP request to the control plane and parse the JSON response."""

    data: bytes | None = None
    headers = {"Accept": "application/json"}
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"

    request = Request(
        build_url(base_url, path, query=query),
        data=data,
        headers=headers,
        method=method,
    )

    try:
        with urlopen(request, timeout=timeout) as response:
            raw_body = response.read().decode("utf-8")
            return json.loads(raw_body) if raw_body else None
    except HTTPError as exc:
        raise ControlPlaneError(format_http_error(base_url, path, exc)) from exc
    except URLError as exc:
        raise ControlPlaneError(
            "Control plane is unavailable at "
            f"{base_url}. Start the reviewer stack with `docker compose up --build`. "
            f"Original error: {exc.reason}"
        ) from exc


def build_url(base_url: str, path: str, *, query: dict[str, Any] | None = None) -> str:
    """Build a full request URL from a base URL, path, and query parameters."""

    url = f"{base_url.rstrip('/')}{path}"
    if query:
        url = f"{url}?{urlencode(query)}"
    return url


def format_http_error(base_url: str, path: str, error: HTTPError) -> str:
    """Return a readable error message for a failed HTTP response."""

    response_text = error.read().decode("utf-8", errors="replace")
    detail = response_text
    if response_text:
        try:
            detail = json.dumps(json.loads(response_text), indent=2)
        except json.JSONDecodeError:
            detail = response_text

    if error.code == 404 and path == "/artifact-summary":
        return (
            "No artifact runtime summary exists yet. Trigger a successful transform run first, "
            "for example with `./.agents/skills/dummyjson-control-plane/scripts/control_plane.py "
            "trigger-transform --wait`."
        )

    return f"HTTP {error.code} from {build_url(base_url, path)}\n{detail}"


def launch_duckdb_ui(*, copy_only: bool) -> Any:
    """Refresh the host-local warehouse copy and launch the host DuckDB UI."""

    script_path = (
        Path(__file__).resolve().parent / "launch_duckdb_ui.py"
    )
    command = [sys.executable, str(script_path)]
    if copy_only:
        command.append("--copy-only")

    completed = subprocess.run(
        command,
        check=True,
        capture_output=True,
        text=True,
    )
    if copy_only:
        return {
            "status": "copied",
            "warehouse_copy_path": completed.stdout.strip(),
        }

    output_lines = [line for line in completed.stdout.strip().splitlines() if line]
    response: dict[str, str] = {"status": "ready"}
    for line in output_lines:
        if line.startswith("Copied warehouse to "):
            response["warehouse_copy_path"] = line.removeprefix("Copied warehouse to ")
        elif line.startswith("DuckDB UI launched on "):
            response["browser_url"] = line.removeprefix("DuckDB UI launched on ")
        elif line.startswith("Attached warehouse alias: "):
            response["warehouse_database_name"] = line.removeprefix(
                "Attached warehouse alias: "
            )
    return response


if __name__ == "__main__":
    raise SystemExit(main())
