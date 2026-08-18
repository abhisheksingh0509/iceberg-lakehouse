# Iceberg Lakehouse — Architecture & Intent

## What this is
A single-node data lakehouse built on Iceberg. Successor to `../polars-dbt-duckdb-dagster/`
(Phase 1). Same F1 dataset from the Jolpica API. Purpose: learn Iceberg + align with
company stack, without the friction Phase 1's Delta-plugin workarounds introduced.

## Stack
| Layer | Tool | Why |
|---|---|---|
| Ingest | dlt (REST source) | Built-in pagination, retries, schema contracts. Replaces hand-rolled RestApiExtractor. |
| Bronze format | Iceberg (via dlt + PyIceberg) | Aligns with company stack. DuckDB reads natively. No custom IO manager. |
| Object store | MinIO | S3-compatible, single container. Swap endpoint → real S3, zero code change. |
| Catalog | Lakekeeper | Lightweight Rust REST catalog. Makes DuckDB stateless — no persistent .duckdb views needed. |
| Query engine | DuckDB 1.5.3+ | iceberg extension reads from Lakekeeper. Stateless — connects fresh each run. |
| Transform | dbt-duckdb | Same SQL patterns as Phase 1. Sources reference catalog table names, not file paths. |
| Orchestration | Dagster (dagster-dlt + dagster-dbt) | Same asset graph mental model as Phase 1. |
| BI | Evidence | Same Markdown+SQL pattern. No write-lock contention (no shared .duckdb file). |

## Phase 1 friction — all resolved
- `threads: 1`: gone — no Delta plugin race condition.
- Persistent `lakehouse.duckdb` mandatory: gone — Lakekeeper is the source of truth.
- "First run must be Materialize all": gone — no view chain to bootstrap.
- `.delta` path suffix surprises: gone — catalog owns paths.
- Explicit `delta_table_path` per source: gone — sources reference catalog table names.
- Evidence write-lock on duckdb file: gone — no shared file.

## Infrastructure
Three long-running Docker services. All compute runs as local processes.

```
docker compose up -d
```

| Service | Host port | Purpose |
|---|---|---|
| MinIO | 9400 (S3), 9401 (console) | Object storage |
| Postgres | 5540 | Lakekeeper's state (catalog metadata) |
| Lakekeeper | 8480 | Iceberg REST Catalog API |

Bootstrap services (exit 0 = success): `minio-init`, `migrate`, `bootstrap`.

## Key implementation notes

1. **DuckDB Iceberg catalog ATTACH uses an empty path.** The endpoint goes in the
   `ENDPOINT` option, not the path argument: `ATTACH '' AS lake (TYPE ICEBERG, ENDPOINT '...', WAREHOUSE '...')`.
   Configured via `attach:` in `dbt_project/profiles.yml`.

2. **dlt column names are snake_cased and normalized.** Nested JSON fields become
   `parent__child` (double underscore). After first ingest, run
   `dlt pipeline f1_iceberg show` or inspect the Iceberg table schema to see
   exact column names before writing staging models.

3. **dlt writes Iceberg via filesystem destination + `table_format="iceberg"`.** Configure
   MinIO credentials in `.dlt/config.toml` or via env vars (`AWS_ACCESS_KEY_ID`, etc.).
   See `.env.example`. PyIceberg picks up catalog config from the same env.

4. **Lakekeeper's Postgres holds metadata only.** Your Iceberg data files (Parquet +
   metadata JSON) live in MinIO at `s3://lakehouse/`. Postgres only stores the pointers.
   Inspecting Postgres is a good learning exercise to understand what a catalog actually is.

5. **`threads: 4` in profiles.yml is safe.** No Delta plugin, no schema-creation race.
   Increase if builds are slow.

6. **dbt sources reference the catalog, not file paths.** `sources.yml` uses
   `database: lake` (the ATTACH alias) and `schema: f1` (the Iceberg namespace).
   No `delta_table_path`, no `plugin: delta`.

## To add a new dataset
1. `ingestion/<name>/pipeline.py` — dlt source + pipeline
2. `dbt_project/models/<name>/staging/sources.yml` — source group named `<name>`
3. `dbt_project/models/<name>/staging/*.sql` + `marts/*.sql`
4. Add `<name>` block to `dbt_project.yml`
5. Add dlt + dbt assets to `dagster_project/definitions.py`

The stack is domain-agnostic. Adding a dataset is additive only.
