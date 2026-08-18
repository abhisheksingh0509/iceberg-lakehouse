# Iceberg Lakehouse — Stack and Learning Path

**For:** a senior data engineer who knows Spark batch, dbt, and Dagster, works daily with
Iceberg at their employer, and is building a local single-node lakehouse to deepen that
knowledge and fill in the gaps between "it works at work" and "I understand why."
**Goal:** production-shaped understanding of the Iceberg + catalog + stateless-DuckDB
stack — enough to design it, debug it, and explain every trade-off.
**Shape:** self-paced; roughly six stages, each a half-day to a full day of focused work.
All on one laptop. No distributed compute anywhere.

Companion docs:

| Doc | What it is |
| --- | --- |
| `GETTING_STARTED.md` | **Start here to run something.** Four commands to a live pipeline. |
| `README.md` | This file. The stack decision, the concepts to internalise, the six-stage path, the vocabulary. Read once, then use the glossary as a lookup. |
| `PRIMER.md` | **The ramp.** Mental model → the five calls that matter → a 30-minute warm-up → traps. One section per toolkit, one per stage. When an API is unfamiliar and you don't know how to start. |
| `WALKTHROUGH.md` | Six guided stages, each with a **break-it-on-purpose** step and an interview question. |

**Reading order, first session:** `GETTING_STARTED.md` (get something running) → this file
§§1–3 (why this stack, what to internalise) → `WALKTHROUGH.md` stage 0.

**Reading order, every session after:** check which stage you're on → `PRIMER.md` if the
toolkit is new → the stage → the break-it step.

> **The one rule.** Build before you read. Every stage has a warm-up that takes 30 minutes
> and proves the plumbing before you write anything real. Never skip it. The warm-up is
> where you meet the stupid errors with 10 lines of code instead of 100.

---

## 1. The stack

| Layer | Pick | Why this one |
| --- | --- | --- |
| Ingest (EL) | **dlt** (REST source + Iceberg destination) | Pagination, retries, schema inference, and schema contracts built in. Replaces the hand-rolled `RestApiExtractor` from Phase 1. |
| Bronze format | **Iceberg** (via PyIceberg) | What your company runs. DuckDB reads it natively via the `iceberg` extension. No custom IO manager, no path suffix surprises. |
| Object store | **MinIO** | S3-compatible, single Docker container. Swap endpoint → real S3 at work with zero code change. |
| Catalog | **Lakekeeper** | Lightweight Rust REST catalog, implements the Iceberg REST Catalog spec. The piece that makes DuckDB stateless — no persistent `.duckdb` views needed. |
| Query engine | **DuckDB 1.5.3+** | `iceberg` extension reads from Lakekeeper. Connects fresh each run. Same SQL you already know from Phase 1. |
| Transform | **dbt-duckdb** | Same staging/mart model patterns as Phase 1. Sources now reference catalog table names, not file paths. No Delta plugin, no `threads: 1`. |
| Orchestration | **Dagster** | Same asset graph mental model as Phase 1. `dagster-dlt` for bronze, `dagster-dbt` for silver/gold. |
| BI | **Evidence** | Same Markdown + SQL pattern. No write-lock contention because there's no shared `.duckdb` file. |

**One line:** MinIO holds bytes, Lakekeeper knows where tables are, DuckDB and dlt ask it —
that separation is the whole architecture.

### Phase 1 friction — all resolved

| Phase 1 pain | Gone because |
| --- | --- |
| `threads: 1` mandatory | No Delta plugin, no schema-creation race |
| Persistent `lakehouse.duckdb` required | Lakekeeper is the source of truth for table locations; DuckDB is stateless |
| First run must be "Materialize all" | No dbt view chain to bootstrap; sources are catalog tables |
| `.delta` path suffix surprises | Catalog owns paths; you never reference file paths in dbt sources |
| Explicit `delta_table_path` per source | Sources reference table names, not paths |
| Evidence / dbt write-lock contention | No shared file to contest |

---

## 2. Why not keep Delta Lake?

The Phase 1 friction wasn't bad luck — it was structural. Delta's dbt-duckdb plugin
races on concurrent schema creation (hence `threads: 1`). dbt's `external`
materialization creates DuckDB views that vanish when the process exits (hence the
persistent file and first-full-run requirement). Iceberg doesn't fix these by being
"better than Delta" — it fixes them because a REST catalog replaces the roles those
workarounds were playing.

The other reason: your company uses Iceberg. Learning the same format you debug at work
is worth more than learning a format that's slightly nicer locally.

---

## 3. The five things to internalise

The batch mental model carries a specific set of assumptions about where data lives and
how you find it. Four of the five are about updating those assumptions. The fifth is
about dlt.

Each ends with a **You've got it when** — a concrete thing you can do, not a definition
you can recite. Come back to these at stages 2, 4, and 6.

### 1. Navigate by name, not by path

In Phase 1, you looked for data at `data/raw/f1/raw_races.delta/`. In this stack you
say `lake.f1.raw_races` and let the catalog resolve it. The catalog knows where the
files are; you don't need to. This isn't just convenience — it's what makes time
travel, schema evolution, and partition pruning possible without changing your SQL.

> **You've got it when** you catch yourself typing a path and ask "what's the catalog
> name instead?" — and you understand the path is Lakekeeper's concern, not yours.

### 2. Iceberg metadata is just JSON files you can read

Every Iceberg table has a `metadata/` directory next to its data files in MinIO. Open
one. It's a JSON document that lists: the current snapshot ID, every past snapshot, the
schema, and the partition spec. Each snapshot points to a manifest list (another file),
which points to manifests, which list data files with statistics. The whole "table
format" is that chain of files. There is no magic.

*Why this matters:* time travel is `AS OF snapshot_id`. Schema evolution is adding a
field to the metadata JSON. Understanding the chain means you can diagnose any Iceberg
error by walking it.

> **You've got it when** you can draw the chain — snapshot → manifest list → manifest →
> data file — from memory, and you can navigate to each file in MinIO's console to prove it.

### 3. dlt normalizes: the schema is what dlt wrote, not what the source sent

dlt flattens and renames JSON fields when it writes to Iceberg. `circuitId` becomes
`circuit_id`. `MRData.RaceTable.Races[].Circuit.Location.country` becomes something
like `circuit__location__country`. Your staging models must match what dlt wrote, not
what Jolpica sent. The right workflow: ingest first, inspect the schema, then write the
staging model.

*The trap:* writing a staging model before the first ingest, referencing source column
names from the Jolpica docs. Every column resolves to NULL. No error.

> **You've got it when** you automatically run `dlt pipeline f1_iceberg show` (or
> `DESCRIBE lake.f1.raw_races` in DuckDB) after a new ingest and before writing a single
> staging `SELECT`.

### 4. The catalog is why selective builds work cold

In Phase 1, `dbt build --select mart_driver_standings` on a fresh clone failed because
the upstream views (`stg_races` etc.) only existed in a process that had already run and
exited — the persistent `lakehouse.duckdb` held them. Here, upstream sources are
catalog-registered Iceberg tables. DuckDB connects to Lakekeeper fresh, the table is
there, the build works. The catalog replaced the persistent file.

> **You've got it when** you can explain this in one sentence to someone from Phase 1
> who asks why you don't need to "Materialize all" first.

### 5. Bronze is a faithful copy — the escape hatch is gone

Phase 1 had a `shape` parameter on `SourceSpec`: a Python function that ran before
landing, providing a sanctioned escape hatch for per-source logic. That hatch is where
transformation logic quietly migrated out of dbt and into untested Python. dlt's
`schema_contract` covers what it was actually for. There is no equivalent here. Logic
lives in dbt or it doesn't exist.

> **You've got it when** you feel the urge to "just clean this up a bit" in the pipeline
> and you move the logic to a staging model instead.

---

## 4. The six-stage path

| Stage | Title | Main skill | Toolkit |
| --- | --- | --- | --- |
| 0 | Infrastructure | MinIO + Lakekeeper + Postgres running; catalog verified via REST | docker compose, curl |
| 1 | First Iceberg table | dlt writes raw_races; catalog registers it; you can see it in MinIO | T1 (dlt) |
| 2 | DuckDB reads from catalog | Cold `SELECT * FROM lake.f1.raw_races` with no prior state | T4 (DuckDB + iceberg) |
| 3 | Staging models | `stg_races` from catalog source → Parquet; `dbt build --select stg_races` cold | T2 (Iceberg), T5 (dbt) |
| 4 | Mart models | `mart_driver_standings` joining staging; ingest + transform pipeline end-to-end | T5 (dbt) |
| 5 | Dagster | Full asset graph; `dagster-dlt` bronze + `dagster-dbt` silver/gold; partitions | Dagster |

Stages 0–2 are about infrastructure and understanding. Stages 3–5 are about building.
The break-it steps in each stage are where the internalised ideas above get tested.

---

## 5. Local setup

**Already present:** Docker, Python 3.12, uv.

**Still needed:**

```bash
cp .env.example .env
uv sync                         # installs all Python deps into .venv/
docker compose up -d            # MinIO + Lakekeeper + Postgres
```

Give Docker Desktop at least 4 GB. The stack is light (~2 GB resident) compared to
realtime-analytics, but DuckDB can memory-map large files and needs headroom.

### Ports

Ports are non-default to avoid colliding with other stacks on this machine.

| Service | Host port | What it's for |
| --- | --- | --- |
| MinIO S3 API | **9400** | DuckDB, dlt, PyIceberg write/read here |
| MinIO console | **9401** | Browse Iceberg data files visually while learning |
| Lakekeeper catalog API | **8480** | `ATTACH` in DuckDB, PyIceberg catalog client |
| Postgres (Lakekeeper state) | **5540** | `psql` in to see what a catalog actually stores |

If you hit `port is already allocated`, change only the **left** side of the mapping in
`docker-compose.yml`.

---

## 6. What is already scaffolded

The project structure exists and compiles. What is **not yet verified end-to-end:**

- dlt → MinIO → Lakekeeper flow (Stage 1 is where you verify this)
- DuckDB Iceberg catalog `ATTACH` (Stage 2 is where you verify this)
- dbt `--select stg_races` cold from the catalog (Stage 3)

`GETTING_STARTED.md` documents the state once these are proven. Until then, run
`WALKTHROUGH.md` stages in order.

---

## 7. Alternatives, to dismiss deliberately

- **Delta Lake** — covered in Phase 1. Production-grade, excellent Polars integration,
  good Spark support. The friction at small scale with dbt-duckdb is the reason you're
  here. Come back to it if you land somewhere that runs Delta.
- **DuckLake** — DuckDB's own open table format; the cleanest DuckDB integration possible.
  Skip it here: your company runs Iceberg, and DuckLake has no meaningful adoption outside
  DuckDB-centric shops.
- **Nessie** — an Iceberg-compatible catalog with Git-like data branching. Compelling, and
  Lakekeeper is a REST Catalog spec drop-in swap if you want it later. Adds operational
  complexity without teaching the core concepts faster.
- **SQLite catalog (PyIceberg)** — PyIceberg can use a SQLite file as a catalog. Simple,
  but DuckDB cannot ATTACH a SqlCatalog — it needs a REST endpoint. Dead end for
  interop, so skip it.
- **SQLMesh** — a transform layer that also owns scheduling and interval state, overlapping
  Dagster. Worth a spike after this project if you want to see how the roles split.
- **dlt with a different destination** — the BigQuery, Snowflake, and Redshift destinations
  are great for cloud work. The Iceberg-via-filesystem path is the one that teaches you
  the format itself; start here.

---

## 8. What "expert" means

Not "I ran the stages." These:

- You can explain why `dbt build --select mart_x` fails in Phase 1 and works here, tracing
  the exact chain: persistent view → stateless catalog → why the two behave differently.
- You can open any Iceberg table's `metadata/` directory in the MinIO console and name
  the current snapshot, the schema version, and the partition spec — without querying DuckDB.
- When a staging model returns all NULLs, your first question is "what did dlt name that
  column?" not "is my SQL right?"
- You can explain what the catalog stores (metadata pointers) vs what MinIO stores (data
  bytes) and why separating them enables schema evolution without file rewrites.
- You can read a Lakekeeper API response and say which namespace, table, and snapshot you're
  looking at.
- You can trace an end-to-end ingest → transform cycle and say exactly which tool owns
  which concern: dlt owns extraction, PyIceberg owns registration, Lakekeeper owns location,
  DuckDB owns queries, dbt owns transformations.

---

## Appendix — vocabulary

Not a dictionary to read start-to-finish. A lookup for when a doc uses a word you half-know.
Definitions are in terms you already own where possible.

### Iceberg concepts

| Term | In one line |
| --- | --- |
| **Table format** | A spec for how data files, schemas, and snapshots are laid out on storage — not a storage system itself. Iceberg is a spec; MinIO is where the files live. |
| **Snapshot** | An immutable point-in-time view of a table. A write creates a new snapshot; the old ones stay. Time travel = querying a past snapshot. |
| **Manifest list** | A file that lists all manifests for one snapshot. The root of the metadata tree per snapshot. |
| **Manifest** | A file that lists data files, their partition values, and row-count / min-max statistics. Used for partition and predicate pruning. |
| **Data file** | A Parquet file holding the actual rows. Iceberg doesn't care if it's Parquet or ORC — but in practice it's always Parquet. |
| **Metadata JSON** | The root file for a table's metadata: current snapshot, schema history, partition spec, sort order. What you open in MinIO when investigating a table. |
| **Schema evolution** | Adding, removing, or renaming columns. In Iceberg this is a metadata-only operation — no data files are rewritten. |
| **Partition evolution** | Changing the partition spec. New data follows the new spec; old data keeps the old. Iceberg handles both transparently. |
| **Hidden partitioning** | Iceberg partitions by a transformed value (e.g. `year(date)`) without needing a separate column in the schema. No more `dt=2024-01` directories. |
| **Time travel** | `SELECT ... AS OF snapshot_id` or `... AS OF TIMESTAMP '...'`. Free, because old snapshots are kept. |
| **Snapshot expiry** | Explicitly removing old snapshots (and their orphaned data files) to reclaim storage. Done via PyIceberg maintenance jobs, not automatically. |
| **Compaction** | Merging many small data files into fewer large ones. Improves query performance; done via PyIceberg or Spark, not DuckDB. |
| **V1 / V2 / V3** | Iceberg spec versions. V2 added row-level deletes (position + equality). V3 (DuckDB 1.5.3+) added MERGE INTO. |

### Catalog concepts

| Term | In one line |
| --- | --- |
| **Catalog** | A registry of table locations and schemas. The answer to "where is `f1.raw_races` and what are its columns?" |
| **REST Catalog** | A catalog that speaks the Iceberg REST Catalog spec over HTTP. Lakekeeper is one. DuckDB's `iceberg` extension speaks this protocol. |
| **Warehouse** | A named root path in a catalog — `iceberg-lakehouse` points to `s3://lakehouse/`. Think of it as a database cluster. |
| **Namespace** | A grouping within a warehouse. `f1` is the namespace; `raw_races` is the table. Equivalent to a schema in SQL. |
| **Catalog ATTACH** | DuckDB's way of connecting to an external catalog: `ATTACH '' AS lake (TYPE ICEBERG, ENDPOINT '...', WAREHOUSE '...')`. After this, `SELECT * FROM lake.f1.raw_races` works. |

### dlt concepts

| Term | In one line |
| --- | --- |
| **Source** | A dlt concept for "where data comes from" — in this project, the Jolpica REST API. |
| **Resource** | One table within a source — `raw_races`, `raw_drivers`, etc. |
| **Destination** | Where dlt writes — in this project, the filesystem destination with `table_format="iceberg"`. |
| **Normalization** | dlt's step that flattens nested JSON, renames to snake_case, and infers types. Happens automatically. The output schema is the canonical one for downstream dbt models. |
| **`write_disposition`** | How dlt handles re-runs: `append` (add rows), `replace` (overwrite), `merge` (upsert on primary key). |
| **Schema contract** | dlt's guardrail: `evolve`, `freeze`, or `discard` when the source schema changes. Replaces the `shape` escape hatch from Phase 1. |
| **Load state** | dlt's internal bookkeeping for what was already loaded. Stored alongside the data. The cursor for incremental loads. |

### DuckDB + iceberg concepts

| Term | In one line |
| --- | --- |
| **`iceberg` extension** | DuckDB's built-in Iceberg reader. `LOAD iceberg;` enables `iceberg_scan()` and the catalog ATTACH syntax. |
| **`httpfs` extension** | DuckDB's S3/HTTP reader. Required when Iceberg data files live in MinIO (S3-compatible). Loaded automatically when the iceberg extension detects a remote path. |
| **`ATTACH`** | A DuckDB statement that connects to an external catalog or database. After `ATTACH ... AS lake`, DuckDB treats `lake.*.*` as queryable tables. Stateless — re-runs on every connection. |
| **Stateless DuckDB** | In Phase 1, `lakehouse.duckdb` persisted dbt views across runs. Here, DuckDB connects to Lakekeeper on every run and reads fresh table metadata. There is no state to persist. |
