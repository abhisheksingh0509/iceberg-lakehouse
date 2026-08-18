# Getting Started

The scaffold is built. This page gets you from zero to a live pipeline.

```
README.md          why this stack, the concepts, the six-stage path    <- read once
                   + the vocabulary appendix                            <- keep as a lookup
GETTING_STARTED.md this file — run it                                   <- you are here
PRIMER.md          mental model + minimal API + warm-up + traps        <- when stuck
WALKTHROUGH.md     six guided stages with break-it-on-purpose steps    <- work through
```

**When you get stuck:** `PRIMER.md` for the relevant toolkit → `README.md` vocabulary
appendix → the stage's traps section.

---

## 1. Four commands to a live pipeline

```bash
cp .env.example .env                             # credentials (minioadmin / minioadmin by default)
docker compose up -d                             # MinIO + Lakekeeper + Postgres
uv sync                                          # install Python deps into .venv/
uv run python ingestion/f1/pipeline.py           # ingest F1 2023+2024 into Iceberg
```

Then verify the catalog has the tables:

```bash
curl -s http://localhost:8480/catalog/v1/iceberg-lakehouse/namespaces/f1/tables | python3 -m json.tool
```

You should see `raw_races`, `raw_drivers`, `raw_results`, `raw_sprint_results`.

Then run the transform:

```bash
uv run dbt build --project-dir dbt_project
```

That is the full path: Jolpica API → dlt → Iceberg (MinIO + Lakekeeper) → DuckDB → dbt → Parquet.

---

## 2. What is running

Three long-running services. Everything else (DuckDB, dlt, dbt, Dagster) runs as a
local process and connects to these over localhost.

| Service | URL / port | What it's for |
| --- | --- | --- |
| MinIO console | http://localhost:9401 | Browse Iceberg data and metadata files. **Open this during Stage 1 and Stage 2.** |
| MinIO S3 API | localhost:9400 | What DuckDB, dlt, and PyIceberg talk to |
| Lakekeeper catalog API | http://localhost:8480 | Iceberg REST Catalog. `curl http://localhost:8480/health` to verify. |
| Postgres (Lakekeeper state) | localhost:5540 | `psql -h localhost -p 5540 -U postgres postgres` to inspect catalog metadata |

Three bootstrappers (`minio-init`, `migrate`, `bootstrap`) start, do their work, and
exit 0. `docker compose ps` showing them as `Exited (0)` is correct, not a failure.

### Verify the catalog before ingesting

```bash
# Lakekeeper health
curl http://localhost:8480/health

# List warehouses (should return "iceberg-lakehouse")
curl http://localhost:8480/management/v1/warehouse

# After first ingest: list namespaces
curl http://localhost:8480/catalog/v1/iceberg-lakehouse/namespaces

# After first ingest: list tables in namespace f1
curl http://localhost:8480/catalog/v1/iceberg-lakehouse/namespaces/f1/tables
```

---

## 3. Connect DuckDB to the catalog

After the first ingest, test the catalog connection from DuckDB directly — this is the
key moment where Phase 1's friction disappears:

```sql
-- from a DuckDB shell: uv run duckdb
LOAD iceberg;
LOAD httpfs;
SET s3_endpoint='localhost:9400';
SET s3_access_key_id='minioadmin';
SET s3_secret_access_key='minioadmin';
SET s3_url_style='path';
SET s3_use_ssl=false;

ATTACH '' AS lake (
  TYPE ICEBERG,
  ENDPOINT 'http://localhost:8480',
  WAREHOUSE 'iceberg-lakehouse'
);

SELECT * FROM lake.f1.raw_races LIMIT 5;
```

No prior `dbt build`, no persistent file. If this works, Stage 2 is done.

---

## 4. Run Dagster

```bash
uv run dagster dev -h 0.0.0.0 -p 3000 -f dagster_project/definitions.py
```

Open http://localhost:3000. Materialize `f1_bronze_assets` first, then `f1_dbt_assets`.

**Note:** run `dbt parse --project-dir dbt_project` first to generate `target/manifest.json`
— Dagster's `dbt_assets` reads it at startup.

---

## 5. Useful commands

| Command | What |
| --- | --- |
| `make up` | `docker compose up -d` |
| `make down` | `docker compose down` |
| `make clean` | `docker compose down -v` — **deletes all data volumes** |
| `make health` | Check Lakekeeper and MinIO are responding |
| `make tables` | List Iceberg tables registered in the catalog |
| `make ingest` | Run the dlt F1 pipeline |
| `make transform` | `dbt build --project-dir dbt_project` |
| `make duckdb` | Open a DuckDB shell connected to the catalog |

Run `make help` to see all targets.

---

## 6. Layout

```
ingestion/
  f1/pipeline.py          dlt REST source → Iceberg destination. Start here for ingest.

dbt_project/
  profiles.yml            DuckDB + iceberg extension + Lakekeeper ATTACH
  models/f1/
    staging/
      sources.yml         sources reference catalog table names, not file paths
      stg_races.sql       example staging model — verify column names after first ingest
    marts/                mart models go here

dagster_project/
  definitions.py          dagster-dlt bronze + dagster-dbt silver/gold

infra/
  create-warehouse.json   Lakekeeper warehouse config (MinIO endpoint, bucket name)

docker-compose.yml        MinIO + Postgres + Lakekeeper + bootstrappers
.env.example              credentials template — cp to .env before running
```

---

## 7. Things left for you

The scaffold gives you the structure and the running infrastructure. These are yours to
build — they are where the learning is:

- **Stage 1:** wire up the dlt config.toml so the Iceberg destination registers tables in
  Lakekeeper (the pipeline skeleton has a TODO with the exact config shape).
- **Stage 2:** verify the cold SELECT from DuckDB works, then understand why it does.
- **Stage 3:** write `stg_drivers`, `stg_results`, `stg_sprint_results` after inspecting
  dlt's normalized column names.
- **Stage 4:** write `mart_driver_standings` joining staging tables; add sprint points.
- **Stage 5:** add season partitions to the Dagster asset graph.

---

## 8. Known-good state

This section will be filled in after Stage 5 is verified end-to-end. Until then, run
the walkthrough stages in order and update this section as each one is proven.

**Target state (to verify):**

- `docker compose ps` → 3 services healthy, 3 bootstrappers `Exited (0)`
- `curl http://localhost:8480/health` → `{"healthy":true}`
- dlt pipeline run → 4 tables in `lake.f1.*`
- `SELECT count(*) FROM lake.f1.raw_races` → 44 rows (22 races × 2 seasons)
- `dbt build --select stg_races` cold (no prior run) → succeeds
- `dbt build --select mart_driver_standings` cold → succeeds
- `dagster dev` → all assets materialize green
