# DummyJSON reviewer artifact

This repository is a small end-to-end ELT demo with one straightforward path:

`DummyJSON API -> dlt -> DuckDB raw tables -> dbt marts -> Prefect deployments -> FastAPI control plane`

It answers one question:

> Which products show stronger demand than their review signal suggests, and which categories contain more of those products?

## Stack

The artifact intentionally keeps a small surface area:

- **dlt** ingests DummyJSON into DuckDB raw tables
- **dbt** builds staging, intermediate, and mart models
- **Prefect** exposes the ingest and transform flows as deployments
- **FastAPI** exposes a reviewer-facing control plane

Docker runs three services:

- `prefect-server` — Prefect API and UI
- `prefect-runner` — serves the two Prefect deployments
- `control-plane` — reviewer API

Registered deployments:

- `ingest_raw_data_flow/manual_ingest`
- `transform_dbt_flow/end_to_end_transform`

The transform deployment defaults to `ingest_before_transform = true`.

## Start the demo

```bash
docker compose up --build
```

Once healthy:

- Prefect UI/API: `http://localhost:4200`
- Control plane docs: `http://localhost:8000/docs`

The repo also includes a local agent skill:

- `dummyjson-control-plane`

Use it to inspect the reviewer API and orchestration state, for example:

- use `dummyjson-control-plane` to check stack health
- use `dummyjson-control-plane` to trigger the end-to-end transform demo
- use `dummyjson-control-plane` to inspect deployments, recent runs, assets, and the artifact summary
- use `dummyjson-control-plane` to copy the warehouse locally and launch DuckDB UI on the host

If you want a completely clean local rerun:

```bash
docker compose down -v
docker compose up --build
```

If you want to browse the warehouse with DuckDB UI from the host:

```bash
./.agents/skills/dummyjson-control-plane/scripts/control_plane.py duckdb-ui
```

This copies the Docker-managed warehouse into `./.local/warehouse.duckdb`, launches the host DuckDB UI on `http://localhost:4213/`, and attaches the copied warehouse as `warehouse`.

## Fastest reviewer path

1. Check service health:

```bash
curl http://localhost:8000/health
```

2. Confirm the two deployments are registered:

```bash
curl http://localhost:8000/orchestration/deployments
```

3. Trigger the full end-to-end flow:

```bash
curl -X POST http://localhost:8000/orchestration/runs/transform \
  -H "Content-Type: application/json" \
  -d '{"ingest_before_transform": true}'
```

4. Inspect recent runs:

```bash
curl http://localhost:8000/orchestration/runs
```

5. Inspect the final artifact summary and published assets:

```bash
curl http://localhost:8000/artifact-summary
curl http://localhost:8000/assets
```

`/artifact-summary` returns `404` until the first successful flow run writes artifact metadata into DuckDB.

## What the pipeline produces

Raw warehouse layer:

- `raw.raw_dummyjson__products`
- `raw.raw_dummyjson__product_reviews`
- `raw.raw_dummyjson__carts`
- `raw.raw_dummyjson__cart_lines`

Published marts:

- `marts.dim_dummyjson_product`
- `marts.fct_dummyjson_cart`
- `marts.fct_dummyjson_cart_line`
- `marts.agg_dummyjson_product_review_demand_gap`
- `marts.agg_dummyjson_category_review_demand_gap`
