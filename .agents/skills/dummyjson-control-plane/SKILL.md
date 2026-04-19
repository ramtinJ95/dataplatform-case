---
name: dummyjson-control-plane
description: Query the local DummyJSON artifact control plane and trigger Prefect-backed ingest or transform runs. Use when the user wants published assets, artifact summary counts, deployment status, recent runs, or to launch a host-native DuckDB UI against the Docker-managed warehouse.
compatibility: Requires the Docker reviewer stack to be running locally and a shell with Python 3 available.
---

# DummyJSON Control Plane

Use this skill when the task is about the local reviewer API or the host-native DuckDB UI launcher rather than changing pipeline code.

Prefer the control plane over reading `.local` files or talking to Prefect directly when the API already exposes the needed information. For DuckDB UI access, use the launcher command below, which copies the warehouse out of the Docker volume and opens the UI on the host.

## Preconditions

- The reviewer stack should be running:

```bash
docker compose up --build
```

- The default control-plane base URL is `http://127.0.0.1:8000`
- Override it with `CONTROL_PLANE_URL=...` if the API is exposed somewhere else

## Command helper

From the repository root, use:

```bash
./.agents/skills/dummyjson-control-plane/scripts/control_plane.py <command>
```

The helper prints JSON responses so you can quote exact API output back to the user.

## Commands

```bash
./.agents/skills/dummyjson-control-plane/scripts/control_plane.py health
./.agents/skills/dummyjson-control-plane/scripts/control_plane.py assets
./.agents/skills/dummyjson-control-plane/scripts/control_plane.py artifact-summary
./.agents/skills/dummyjson-control-plane/scripts/control_plane.py duckdb-ui
./.agents/skills/dummyjson-control-plane/scripts/control_plane.py duckdb-ui --copy-only
./.agents/skills/dummyjson-control-plane/scripts/control_plane.py deployments
./.agents/skills/dummyjson-control-plane/scripts/control_plane.py runs --limit 20
./.agents/skills/dummyjson-control-plane/scripts/control_plane.py run <flow_run_id>
./.agents/skills/dummyjson-control-plane/scripts/control_plane.py wait-run <flow_run_id>
./.agents/skills/dummyjson-control-plane/scripts/control_plane.py trigger-ingest --wait
./.agents/skills/dummyjson-control-plane/scripts/control_plane.py trigger-transform --wait
./.agents/skills/dummyjson-control-plane/scripts/control_plane.py trigger-transform --skip-ingest --wait
```

## Recommended workflow

1. Check health first.
2. If the control plane is unavailable, tell the user to start the Docker stack.
3. For a reviewer walkthrough, prefer:
   - `deployments`
   - `trigger-transform --wait`
   - `artifact-summary`
   - `duckdb-ui`
4. Use `runs` or `run <flow_run_id>` when the user asks about orchestration history.

## Notes

- `artifact-summary` returns `404` until a successful flow run writes the runtime summary file.
- `duckdb-ui` copies the warehouse from the Docker named volume into `./.local/warehouse.duckdb`, launches the host DuckDB UI on `http://localhost:4213/`, and attaches the copied warehouse as `warehouse`.
- `duckdb-ui --copy-only` refreshes only the host-local warehouse copy.
- Prefer `trigger-transform --wait` for the main end-to-end demo path.
- Use `trigger-ingest --wait` only when the user specifically wants the raw-ingestion step on its own.
- Do not invent counts or run state; return the helper output exactly.
