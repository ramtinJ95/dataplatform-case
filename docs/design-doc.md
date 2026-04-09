## 1. Executive Summary

**Recommendation in one sentence**  
Build Legora's platform as a **warehouse-first, lakehouse-ready**
platform: keep **Snowflake** as the primary governed analytics layer,
use **dlt** for ingestion, **dbt** for business semantics, **Prefect**
for orchestration and run control, and expose a thin API so the platform
is operable by AI agents.

**Why this design**  
The reason I land here is pretty simple. Reading the brief, it does not
look to me like Legora is missing tools. Legora already has Snowflake,
dbt, dlt, Hex, and GitHub Actions. The real problem is that these pieces
do not yet behave like one actual platform. So the design below focuses
first on the things that, in my opinion, matter most right now:
orchestration, modeling discipline, observability, and safer deployment.
That is where the current stack is falling short, and that is also where
the first dedicated data platform hire can create the most leverage
without turning this into a big re-platforming exercise.

**Main trade-off**  
I am optimizing for clarity, reliability, and startup-operable scope.
That means I am deliberately **not** introducing a separate lakehouse
platform, a heavy metadata stack, or streaming as a default in phase 1.
At the same time, I do not think a pure warehouse-only answer is
sufficiently future-proof for Legora's document-heavy, AI-native
context. If product and legal document data becomes a first-class
platform concern, the platform should be able to choose the right
storage and compute patterns for the workload rather than forcing every
use case into the warehouse by default.

**Phase 1 recommendation**  
In the first three to six months, I would centralize orchestration under
Prefect (or whichever orchestrator is ultimately chosen), standardize
ingestion into Snowflake raw schemas, restructure dbt into
`staging -> intermediate -> marts`, add explicit ownership and quality
checks on published models, introduce staging and PR-based promotion,
and expose a small AI control plane for discovery, status, and safe run
triggering.

## 2. Section 1 — Platform Architecture

### 2.1 Architecture Overview

The platform should have one very clear governed core. In this design,
Snowflake is that core from an analytics and governance perspective. dlt
lands source data into source-shaped raw tables. dbt owns the path from
raw data to published business models. Prefect orchestrates ingestion,
dbt runs, backfills, and alerts. Hex consumes curated marts and
certified metrics. Then on top of that sits a thin control plane API so
that both humans and AI agents can inspect metadata, quality, and run
status through stable interfaces instead of reaching directly into every
underlying system.

If product and legal document data needs to become part of the platform
later, I would land raw files in object storage first and then surface
manifests and derived metadata back into the governed plane. I would not
start by building a second platform immediately. To me that is exactly
how you end up with more architecture than actual platform.

```mermaid
flowchart LR
    A[PostgreSQL] --> I[dlt ingestion]
    B[PostHog] --> I
    C[Salesforce] --> I
    D[Intercom] --> I

    I --> S[Snowflake raw]
    S --> T[dbt: staging -> int -> marts]
    T --> H[Hex / dashboards]

    P[Prefect] -. orchestrates .-> I
    P -. orchestrates .-> T

    T --> API[Asset / quality / run-control API]
    P --> API

    E[Docs / legal files later] --> O[Object storage]
    O -. manifests / metadata .-> S
```

### 2.2 Storage shape: warehouse-only vs lakehouse-first vs hybrid

A warehouse-only answer is attractive because it matches the actual
problem Legora has today. The source systems in the brief are primarily
structured operational and SaaS systems: PostgreSQL, Salesforce,
Intercom, and PostHog. For those, Snowflake plus dbt is the most direct
path to value. It gives one governed surface for raw ingestion,
transformation, access control, testing, and Hex consumption, and it
lets the first platform owner spend time stabilizing pipelines and
models instead of building a second storage stack.

The weakness of a warehouse-only answer in this case is not that
Snowflake is a poor fit for analytics. It is that it would make
Snowflake the default raw system of record for every data shape the
company may eventually care about. Legora's product is document- and
AI-heavy. If raw legal files, extraction outputs, chunked corpora,
embeddings, and eval datasets become first-class platform assets, I
would not want to force them into warehouse-first storage semantics
simply because the analytics platform already runs on Snowflake.

This is where I think Snowflake should be used deliberately. Snowflake
should remain the governed analytics, consumption, and metadata plane.
It can absolutely hold the source-aligned raw tables from operational
systems, the transformed marts, and the derived metadata needed for
analytics and monitoring. But immutable file retention, replayable
processing inputs, and large portable corpora are better anchored in
object storage and then surfaced back into Snowflake as manifests,
derived tables, quality summaries, and curated consumption models.

There is also a workload-economics reason not to make Snowflake the
default query runtime for every future AI workflow. Snowflake warehouses
bill per second, but each start or resume carries a 60-second minimum
charge, and suspending a warehouse drops its local cache. That is a
good fit for scheduled pipelines, governed analyst workflows, and
curated BI. It is a worse fit for agentic loops that issue many short
bursts of exploratory queries, pause, and then issue more. In that
pattern, the team ends up choosing between resume churn and cold caches
on one side, or keeping warehouses warm and paying idle compute on the
other. A lakehouse does not automatically solve this—object storage and
open tables bring their own file-layout, metadata, and maintenance
costs—but they do give Legora an alternative economic model when
needed: cheap durable storage plus dedicated compute or serving layers
that can be scaled, cached, and cost-governed around high-volume
agentic workloads more directly.

A lakehouse-first answer solves that future more directly, but it is the
wrong default for this brief. If Legora were already running multiple
external compute engines against shared corpora, or if file-native ML
and retrieval datasets were already production-critical, then starting
with open tables would be defensible. In the current situation, it would
introduce a second control plane too early: storage policies, table
format management, catalogs, compaction, retention, metadata sync, and
a real risk of creating two truths before the first platform is even
operationally coherent.

My recommendation is therefore a **warehouse-first, lakehouse-ready
hybrid**. In phase 1, Snowflake is the primary system of record for
structured source ingestion and the governed consumption layer for
analytics. Object storage is introduced only when document and AI
workloads genuinely need immutable raw retention, multi-engine access,
or dedicated compute and serving patterns that do not fit Snowflake
warehouse economics cleanly. At that point, Snowflake still remains the
main discovery, governance, and consumption surface, with dbt, Prefect,
and the control plane exposing the derived tables, metadata, quality
status, and operational interfaces around those datasets. That fits the
brief, keeps the platform coherent, and leaves a clean expansion path if
product data outgrows a warehouse-only design later.

### 2.3 Where Iceberg fits, and where it does not

I would treat Iceberg/delta lake/ ducklake and similar open-table patterns as an optional
interoperability layer, not as the default storage format for the
platform. The right candidates are datasets that need to live beyond one
warehouse engine: train and eval sets, chunked document corpora,
embeddings or retrieval-oriented datasets rebuilt from files,
high-volume agent context datasets that may justify dedicated compute or
caching outside Snowflake warehouse economics, and other portable
product datasets that external engines need to query directly. In those
cases, open tables can reduce lock-in, make file-native processing more
natural, and let Legora place agent-serving compute closer to the
workload when needed.

The wrong candidates are the layers Legora needs to stabilize first:
source-aligned ingestion from PostgreSQL, Salesforce, Intercom, and
PostHog; dbt staging and intermediate models; and the business marts
consumed in Hex. Those should stay Snowflake-native. Introducing an
open-table format there would add operational complexity without solving
an immediate problem.

My rule would be to introduce Iceberg only when at least two of the
following are true: a second compute engine is production-relevant,
file-native or open-table access gives material benefits, and dataset
portability matters beyond Snowflake itself. That keeps the architecture
pragmatic instead of theoretical.

A related point matters here: **a lakehouse is not the serving layer**.
Product features and AI agents should usually consume retrieval systems,
application APIs, or the governed control plane, not raw open tables
directly. Storage, governance, and serving need to stay separate in the
architecture.

### 2.4 Why this hybrid is practical for Snowflake

This hybrid works because Snowflake remains the center of governance and
consumption, not because it has to be the home for every raw byte. In
phase 1, it should hold the source-aligned structured ingestion from the
systems in the brief, the dbt transformation graph, the freshness and
quality metadata used to operate the platform, and the curated assets
consumed in Hex. If document workflows become first-class later,
Snowflake can still hold manifests, extracted metadata, and curated
relational views over those workflows without becoming the long-term raw
store for every document artifact.

That split keeps the rest of the platform coherent. Prefect can
orchestrate both warehouse-native pipelines and file-oriented workflows.
dbt still defines the governed business layer. The control plane can
expose one searchable asset and run surface even if some upstream raw
data lives outside Snowflake, and most discovery and status calls should
be served from metadata artifacts rather than waking a warehouse for
every agent interaction. In other words, the operating model stays
unified even if the storage model becomes more than warehouse-only.

I would revisit this decision if external engines become
production-critical, if retrieval or eval corpora need broad
file-native access, or if Snowflake-native patterns no longer support
product workloads cleanly. Until then, Snowflake-first with selective
expansion is the most pragmatic fit for the brief.

### 2.5 Orchestration choice: Prefect vs Dagster

On paper, **Dagster** is the cleaner answer if the main goal is to make
the orchestrator itself the central asset graph and operational UI for a
mostly warehouse-centric platform. Its asset-first model, lineage view,
freshness model, and dbt alignment are all genuinely strong.

If Legora were already a larger data team and the platform were clearly
headed toward "the orchestrator is the main place everyone understands
data assets," Dagster would be very compelling. It is probably the
stronger answer in a pure analytics-platform comparison.

I am still choosing **Prefect** here, and not because it is simpler or
because I happen to know it better. I am choosing it because I think it
fits the shape of the problem better right now. Legora needs an
orchestrator that can handle dlt ingestion, dbt build and test steps,
API-driven backfills, and potentially more operational or
file-oriented workflows later, without forcing the whole platform to be
modeled first through one asset framework.

Prefect's biggest advantage is that it stays very good at mixed
workflows. It has lower operating overhead for a first platform owner,
it is easy to control programmatically, and it is a good fit for the AI
operability requirement in the brief because it is straightforward to
wrap behind a safe internal control plane.

The downside is Prefect is weaker than Dagster as an asset
catalog out of the box. If used lazily, it can become "just jobs."
That is why choosing Prefect only works if I compensate for what
Dagster would otherwise give more naturally. In this design, that
compensation is explicit: dbt artifacts for structured lineage, typed
asset metadata in the control plane, explicit ownership and grain
metadata on published assets, and machine-readable run history and
quality summaries.

I would revisit the Prefect decision later if the team explicitly wants
the orchestrator itself to become the main asset graph and operational
interface, or if the platform becomes much more warehouse-heavy than the
mixed shape I am assuming here.

### 2.6 Ingestion and storage design

For the current source set, I would use dlt and keep ingestion
source-aligned. PostgreSQL should start with incremental extraction for
key entities, using stable keys and update cursors. PostHog should be
handled as the behavioral event source, again landed raw first and given
business meaning later in dbt. Salesforce and Intercom can follow the
same pattern: API ingestion via dlt, raw copies kept close to source
shape, and business semantics pushed into curated models rather than
into the ingestion code.

The storage rule here is that `raw` should stay replay-friendly and stay
close to source shape, while stricter contracts live further
downstream. Backfills should rerun from raw instead of patching curated
tables manually.

If document-heavy data is added later, the core principle is that raw
files should be immutable and versioned in object storage. That makes
reprocessing, provenance, and retention much easier to reason about.

### 2.7 Data modeling standards

The modeling standard matters just as much as the tooling. I would keep
four explicit layers: `raw`, `staging`, `intermediate`, and `marts`.
Naming should stay conventional:
`raw_<source>__<entity>`, `stg_<source>__<entity>`,
`int_<domain>__<purpose>`, and then `dim_*`, `fct_*`, and `agg_*` for
published models.

For every published model I would require an owner, an explicit grain, a
freshness expectation, a description and intended audience, a
sensitivity tier, and tests for the assumptions that make the model safe
to use. To me that matters just as much as the SQL itself. Clear grain
and ownership reduce broken joins, conflicting definitions, and the need
for people to rediscover business logic in notebooks.

This is also where self-serve really starts. If analysts and agents are
going to use the platform safely, the platform has to publish assets
that are explicit enough to trust.

### 2.8 Quality, lineage, and governance

Operationally, the platform should make failures visible before a stale
dashboard does. I would expect centralized run status for all
pipelines, source freshness and load-completion checks, dbt tests on
curated models, basic volume or anomaly checks on Tier 1 assets, owned
alerts, and short runbooks for critical models and pipelines.

I would use simple tiering. Tier 1 covers executive, finance, and key
GTM metrics. Tier 2 covers core product analytics and operational
reporting. Tier 3 covers exploratory models and ad hoc analysis. Not
every dataset needs the same operational rigor, and pretending
otherwise usually just creates process theater.

Lineage should come primarily from dbt artifacts for model-to-model
relationships and from Prefect run metadata for runtime history.
Exposures should link important Hex notebooks and dashboards back to the
curated models they rely on.

Governance needs to be serious from day one. That means RBAC by
environment and domain, clean separation of dev, staging, and prod,
tagging or masking for sensitive fields, audited pipeline actions and
query tags, and no broad bucket access for applications or agents. If
document data is added later, I would extend that with tenant- and
matter-aware access boundaries.

Concretely in Snowflake, I would start with separate environment-scoped
databases or, at minimum, clearly isolated schemas for `dev`,
`staging`, and `prod`, plus distinct service roles for ingestion,
transformation, BI, and the control plane. dbt would write through
environment-specific roles, published marts would be granted through
curated reader roles, sensitive columns would use Snowflake tags and
masking policies, and production debugging would prefer zero-copy clones
over ad hoc direct writes. Agents would never hold broad warehouse
credentials; they would either get narrowly scoped read access or act
through approval-gated control-plane operations.

## 3. Section 2 — AI Operability

### 3.1 Design principle

AI agents should not talk directly to Snowflake, Prefect, or object
storage. They should go through a thin control plane that returns
stable, typed responses and exposes only approved actions. That gives
Legora safer permissions, more predictable outputs, easier auditing, and
far less tool-specific prompt logic.

The key abstraction here is the control-plane contract, not the
transport. I would implement it first as a thin HTTP/JSON service
backed by dbt metadata, Prefect run state, and warehouse metadata
tables, because that is the simplest thing to operate and version. If
Legora later standardizes on MCP for internal agent tooling, I would add
an MCP adapter on top of the same underlying service rather than expose
Snowflake and Prefect directly. A CLI could also sit on top of the same
API for human operators.

This boundary is also a cost boundary. Common agent requests such as
asset discovery, ownership, lineage, freshness, and run status should be
answered from metadata and summarized status tables, not by letting a
general-purpose agent generate live Snowflake queries in the middle of a
reasoning loop. That keeps most agent interactions deterministic, fast,
and cheap, and reserves warehouse compute for the narrower cases where
live governed data access is actually required.

### 3.2 Two agent perspectives

I would distinguish between analytics-facing agents and engineering or
platform-facing agents. Analytics-facing agents need to discover
certified datasets, inspect grain, ownership, freshness, and quality,
and understand which asset is safe to use. Engineering-facing agents
need to inspect run state, see likely blast radius, trigger safe
non-prod runs, and get structured run results back.

That distinction matters because it avoids mixing two very different
needs under one vague idea of "AI operability."

### 3.3 Minimal interfaces I would expose

The minimum interface set is small but enough to satisfy the brief.
`GET /v1/assets` should support search by domain, owner, tier, or
keyword. `GET /v1/assets/{asset_id}` should return description, grain,
ownership, and lineage pointers. `GET /v1/assets/{asset_id}/status`
should return freshness, test status, last successful run, and a next
recommended action. `POST /v1/actions/run` should trigger an allowlisted
non-prod run. `GET /v1/runs/{run_id}` should return structured run
state, timestamps, and affected assets.

I would populate this control plane from existing platform artifacts
rather than through a separate manually maintained catalog. Asset
definitions, owners, grain, tier, and lineage pointers should come from
dbt `manifest.json`, model YAML, exposures, and required `meta` fields
on published models. Run state and executable actions should come from
Prefect deployment and flow-run metadata. Freshness and quality status
should come from dbt test artifacts, source freshness results, and a
small warehouse metadata schema that records the latest successful loads
and summarized check outcomes. That keeps the API thin: it assembles and
serves metadata that the platform is already producing.

By design, most `GET /v1/assets*` and run-status calls should not
require resuming a Snowflake warehouse. They should be served from
artifacts, summarized metadata tables, or lightweight application
storage so a burst of agent requests does not turn into a burst of
warehouse resumes and cold starts.

### 3.4 Example payloads

```json
{
  "asset_id": "agg_pipeline_daily",
  "asset_type": "mart",
  "owner": "team:data",
  "grain": "one row per day per sales segment",
  "freshness_status": "healthy",
  "quality_status": "pass",
  "last_successful_run": "2026-04-08T07:10:00Z",
  "allowed_actions": [
    "view_lineage",
    "preview_rerun"
  ]
}
```

```json
{
  "run_id": "prefect-flow-run-123",
  "status": "succeeded",
  "environment": "staging",
  "started_at": "2026-04-08T07:05:00Z",
  "ended_at": "2026-04-08T07:12:00Z",
  "affected_assets": [
    "stg_salesforce__opportunity",
    "agg_pipeline_daily"
  ]
}
```

### 3.5 Guardrails

The guardrails are straightforward. Read-only by default. No arbitrary
SQL for general-purpose agents. No direct object-store access. Mutating
actions follow `preview -> approve -> execute`. Production actions are
approval-gated and every action is logged with requester, reason,
target, and result. I would also separate credentials for analytics
agents and platform agents.

## 4. Section 3 — CI/CD and Developer Experience

### 4.1 Environments

For dbt specifically, I would not collapse everything into one vague
idea of “non-prod.” A developer iteration, a pull request validation, a
scheduled run, and a manual backfill are not the same kind of work, so I
do not think they should share the same target or operating path.
Developers should build into isolated schemas so they can move quickly
without stepping on each other. CI should run in a dedicated target with
its own permissions and compute so pull requests are validated in a
controlled environment rather than against somebody’s personal schema.
Production should be the only place where published schemas are updated,
and manual reruns or backfills should go through a separate execution
path instead of piggybacking on the normal production flow.

The reason I like this setup is that it makes the blast radius of each
kind of work very obvious. It also removes a lot of the usual “it worked
locally” ambiguity that tends to show up when dbt projects grow beyond a
single person.

### 4.2 PR checks

On every PR I would still run the normal repository checks for Python,
formatting, and workflow validation, but for dbt I would make the core
validation slim and state-aware. In practice that means running SQL
formatting and linting first, then building only the modified models and
their downstream dependencies in the isolated CI target rather than
rebuilding the whole project by default. When possible, CI should use
the latest successful production manifest as the comparison baseline and
defer to already-built production relations. If that state artifact is
not available for some reason, CI should fall back to a full non-prod
build rather than fail outright.

I like this approach because it is a much better trade-off than full
project PR builds. It keeps CI fast enough that people will not resent
it, while still forcing model changes to prove themselves before merge.
More importantly, it treats dbt changes like actual software changes and
not like a set of local commands that happened to work once on a
developer laptop.

### 4.3 Deployment and promotion

For dbt, I would make merge to `main` the promotion point for ordinary
model changes and keep that path slim as well. CD should deploy only the
changed analytical models and the minimum dependency surface needed to
make those changes safe in production. After a successful production
build, the workflow should publish a fresh manifest artifact so the next
PR CI run and the next CD run have an up-to-date baseline for state
comparison.

I would also keep scheduled transformations out of this normal
deployment path. Hourly or daily dbt runs are operational workflows, not
deployments, and I think it is cleaner to treat them separately. The
same goes for manual reruns and historic backfills: they should have
their own guarded workflows with explicit inputs and a bounded blast
radius rather than piggybacking on the standard production deployment.
Put differently, PRs validate dbt changes, merges promote dbt changes,
scheduled workflows operate the platform, and manual workflows handle
exceptions.

Rollback should stay equally explicit. Code rollback happens through
Git. Data rollback happens through reruns, rebuilds, or controlled
backfill workflows, depending on the change. If reverse ETL is added
later, it should sync only from certified marts.

### 4.4 Self-serve developer experience

To reduce the analytics bottleneck, the platform needs better defaults,
not just more tools. I would add model and flow templates, a short
contribution guide, CODEOWNERS by domain, isolated dev schemas, sample
data for local validation, dbt docs and exposures for discoverability,
and clear request templates for new sources and marts.

Self-serve should include people and agents. Analysts should default to
certified marts and metrics. Engineers should contribute changes through
PRs instead of one-off local jobs. Internal agents should operate only
through the control plane. The platform team owns contracts,
orchestration, and deployment standards.
