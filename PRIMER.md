# PRIMER — the ramp for every stage

`WALKTHROUGH.md` tells you **what to build**. This file is the missing second thing:
**how to start when the API is unfamiliar.**

It is written for someone who knows dbt and Dagster from Phase 1, runs Iceberg at work
(so the concepts aren't foreign), and is new to dlt and to Lakekeeper as a standalone
catalog. The assumption: you know *what* these tools do in the abstract; what's missing
is how to call them in code.

---

## How to use this

Each toolkit section follows the same pattern. Do them in order, once, before the stage
that uses them. The pattern matters more than any individual fact:

1. **Mental model** — the new thing, in terms of something you already own from Phase 1
   or day-job work.
2. **Minimal API** — five to eight calls that cover 90% of the work. Not the full docs.
3. **Warm-up (~30 min)** — a throwaway script that proves the plumbing before you write
   anything real. *Never start a stage cold.* The warm-up is where you meet the stupid
   errors with 10 lines of code instead of 100.
4. **Traps** — the failures that produce a plausible wrong result and no error. These are
   what actually cost hours. When one bites you, write it down.

### The three rules

- **Warm-up first, always.** Debugging an unfamiliar API and an unfamiliar problem at
  the same time is 5× harder than doing them one after the other.
- **Inspect before you model.** Never write a staging `SELECT` before looking at what
  dlt actually wrote. The schema is what dlt produced, not what the source sent.
- **One variable at a time.** When something is wrong, change one thing, re-run, observe.

### When you are stuck

In this order:

1. **Is the catalog healthy?** `curl http://localhost:8480/health` — if it isn't,
   nothing else works and there's nothing to debug downstream.
2. **Is the table registered?** `curl http://localhost:8480/catalog/v1/iceberg-lakehouse/namespaces/f1/tables`
   — half of all "my query returns nothing" is a table that was never registered.
3. **What did dlt actually name the column?** `DESCRIBE lake.f1.raw_races` in DuckDB
   before writing any staging SQL. The dlt normalizer has its own naming rules.
4. **Is MinIO reachable from DuckDB?** `SET s3_endpoint='localhost:9400'` before any
   Iceberg scan. Missing this gives `Connection refused` that looks like a catalog error.
5. **Read the metadata file.** Navigate to `lakehouse/f1/raw_races/metadata/` in the
   MinIO console. The current snapshot and schema are in that JSON. It's the ground truth.

---

# Part 1 — The five toolkits

Five technologies cover all six stages. Learn each once, here.

| Toolkit | Used in | The one idea |
| --- | --- | --- |
| T1 · dlt | S1 | A declarative pipeline: source + resource + destination, normalization automatic |
| T2 · Iceberg table format | S1, S2 | A table is a chain of JSON files pointing to Parquet; no magic |
| T3 · Lakekeeper (REST catalog) | S0, S2 | A name-to-location registry you query over HTTP |
| T4 · DuckDB + iceberg extension | S2, S3, S4 | Same SQL, but DuckDB asks the catalog instead of reading a file path |
| T5 · dbt-duckdb with catalog sources | S3, S4 | Same dbt, but `sources.yml` references catalog names, not paths or plugins |

---

## T1 — dlt (REST source + Iceberg destination)

### Mental model

**dlt is the production version of the `RestApiExtractor` you hand-rolled in Phase 1.**

Phase 1's extractor: you wrote `_fetch_paginated`, handled retries, passed records to
Polars, wrote to Delta via `PolarsDeltaIOManager`. dlt does all of that — the REST
source handles pagination, retries, and schema inference; the destination handles writing.
You write a declarative config describing what to fetch and where to write it.

The key thing dlt adds that Phase 1 didn't have: **normalization**. dlt flattens nested
JSON, renames fields to snake_case, infers types, and writes a clean schema to the
destination. `circuitId` → `circuit_id`. `MRData.RaceTable.Races[].Circuit` → flattened
columns with double-underscore separators. This normalization is automatic and
non-configurable. **The output schema is what you work with downstream, not the source schema.**

### Minimal API

```python
import dlt
from dlt.sources.rest_api import rest_api_source

# Define a source (one or more resources = one or more tables)
source = rest_api_source({
    "client": {
        "base_url": "https://api.jolpi.ca/ergast/f1/2024",
        "paginator": {
            "type": "offset",
            "limit": 100,
            "offset_param": "offset",
            "limit_param": "limit",
            "total_path": "MRData.total",
        },
    },
    "resources": [
        {
            "name": "raw_races",
            "endpoint": {
                "path": "races.json",
                "data_selector": "MRData.RaceTable.Races",
            },
            "primary_key": ["season", "round"],
            "write_disposition": "replace",   # overwrite on re-run
        },
    ],
})

# Create a pipeline (pipeline name + destination + dataset = where data lands)
pipeline = dlt.pipeline(
    pipeline_name="f1_iceberg",
    destination="filesystem",
    dataset_name="f1",
)

# Run it
load_info = pipeline.run(source, table_format="iceberg")
print(load_info)
```

**The three things that matter:**

1. `data_selector` — the dotted path to the array of records in the response JSON.
   Get this wrong and dlt loads an empty table with no error.
2. `write_disposition` — `replace` overwrites, `append` adds, `merge` upserts on
   `primary_key`. For raw tables where you want a clean re-run, `replace`.
3. `table_format="iceberg"` on `pipeline.run()` — this is what tells the filesystem
   destination to write Iceberg format via PyIceberg instead of plain Parquet.

### Warm-up (30 min)

Before touching `ingestion/f1/pipeline.py`, write a throwaway script in the project root:

```python
# scratch_dlt.py
import dlt
from dlt.sources.rest_api import rest_api_source

source = rest_api_source({
    "client": {"base_url": "https://api.jolpi.ca/ergast/f1/2024"},
    "resources": [{
        "name": "circuits",
        "endpoint": {"path": "circuits.json", "data_selector": "MRData.CircuitTable.Circuits"},
    }],
})

pipeline = dlt.pipeline(pipeline_name="scratch", destination="duckdb", dataset_name="scratch")
info = pipeline.run(source)
print(info)
```

Using `destination="duckdb"` writes to a local `.duckdb` file — no MinIO needed for the
warm-up. Then:

```python
import duckdb
conn = duckdb.connect("scratch.duckdb")
print(conn.execute("DESCRIBE scratch.circuits").fetchall())
print(conn.execute("SELECT * FROM scratch.circuits LIMIT 3").fetchdf())
```

Look at the column names. `circuitId` is now `circuit_id`. `Location.country` is now
`location__country`. **Write those names down.** These are the names your staging models
must use. That's the entire lesson of this warm-up.

### Traps

| Trap | Symptom | Reality |
| --- | --- | --- |
| Wrong `data_selector` | Empty table, no error | dlt found a valid path but it was empty — try `"MRData"` first to see the full structure |
| Source column names in dbt | All NULLs, no error | dlt renamed the columns; `DESCRIBE` the table first |
| Missing `.dlt/config.toml` | Table writes locally but not to Lakekeeper | PyIceberg needs catalog config to register; without it, Iceberg files land in MinIO but the catalog doesn't know about them |
| `write_disposition="append"` with `replace` intent | Rows double on re-run | Use `replace` for raw tables; `append` accumulates |
| Paginator `total_path` wrong | Only first page loads | Check the Jolpica response structure; total rows is at `MRData.total` |

### Command reference

```bash
# Run the pipeline
uv run python ingestion/f1/pipeline.py

# Inspect what dlt loaded (schema, row counts, load IDs)
uv run dlt pipeline f1_iceberg show

# See the full normalized schema
uv run dlt pipeline f1_iceberg info

# List past loads
uv run dlt pipeline f1_iceberg list-sources
```

---

## T2 — Iceberg table format

### Mental model

**An Iceberg table is a chain of JSON files pointing to Parquet files. There is no magic.**

Open the MinIO console at http://localhost:9401 after your first ingest. Navigate to
`lakehouse/f1/raw_races/`. You'll see two directories:

- `data/` — Parquet files holding the actual rows
- `metadata/` — JSON files describing the table

The metadata chain:
```
metadata/v1.metadata.json         <- root: current snapshot ID, schema, partition spec
  └── snap-XXXX.avro              <- manifest list: one entry per manifest
        └── manifest-YYYY.avro   <- list of data files with statistics
              └── data/ZZZZ.parquet  <- the rows
```

A write creates a **new snapshot** (new metadata JSON with a new current snapshot ID)
and new data files. The old snapshot remains. That's time travel — it's just old files
that haven't been deleted yet.

Schema evolution = writing a new metadata JSON with an updated schema field. No data
files are touched. That's why it's cheap.

**The vocabulary.** From `README.md`'s appendix — re-read those definitions now, not
when you're stuck in a stage.

### The five files that matter

| File | Where | What's in it |
| --- | --- | --- |
| `vN.metadata.json` | `metadata/` | Current snapshot ID, list of all snapshots, schema, partition spec |
| `snap-XXXX-YYYY.avro` | `metadata/` | Manifest list — one row per manifest file |
| `ZZZZ-m0.avro` | `metadata/` | Manifest — one row per data file, with row counts and min/max |
| `PPPP.parquet` | `data/` | The actual rows |
| Catalog entry | Lakekeeper (Postgres) | Which metadata JSON is the current one for this table name |

### Warm-up (20 min) — after Stage 1

After your first `dlt` run, navigate the metadata files manually:

```bash
# List the metadata directory via the MinIO mc client
docker exec ilh-minio mc ls local/lakehouse/f1/raw_races/metadata/

# Read the root metadata (it's JSON — cat it)
docker exec ilh-minio mc cat local/lakehouse/f1/raw_races/metadata/v1.metadata.json | python3 -m json.tool | head -60
```

Find these fields in the JSON:
- `current-snapshot-id` — the ID of the current snapshot
- `schemas` — the table schema (with `field-id`s)
- `partition-specs` — how the table is partitioned (empty = unpartitioned)
- `snapshots` — list of all snapshots (should have one after first load)

**Then do a second ingest** (run the pipeline again). Reload the metadata JSON. You
should see two snapshots now, with the `current-snapshot-id` pointing to the newer one.
You have just watched schema-less time travel being created in real time.

### Traps

| Trap | Symptom | Reality |
| --- | --- | --- |
| DuckDB reads the wrong snapshot | Stale data after re-ingest | DuckDB reads the latest snapshot by default; if catalog isn't updated, it still reads the old metadata |
| Metadata explosion | `metadata/` has hundreds of files | Every write creates a new snapshot; without expiry, old ones accumulate. Use `expire_snapshots()` in PyIceberg |
| Small file proliferation | Scans slow over time | Many small dlt loads = many small Parquet files. Compaction (via PyIceberg) merges them |

---

## T3 — Lakekeeper (REST catalog)

### Mental model

**Lakekeeper is Postgres for table locations.**

A catalog answers one question: *"Given the table name `f1.raw_races`, what is the
current metadata file path?"* Lakekeeper stores that mapping in Postgres, exposes it
over HTTP (the Iceberg REST Catalog spec), and handles concurrent writes safely.

Everything else — the data files, the metadata files, the schemas — lives in MinIO.
Lakekeeper holds only the pointer to the current metadata file. That's it. That's why
the Postgres container is tiny and the MinIO container is where the real data is.

### Minimal API (curl)

```bash
# Health
curl http://localhost:8480/health

# List warehouses
curl http://localhost:8480/management/v1/warehouse

# List namespaces in a warehouse
curl http://localhost:8480/catalog/v1/iceberg-lakehouse/namespaces

# List tables in a namespace
curl http://localhost:8480/catalog/v1/iceberg-lakehouse/namespaces/f1/tables

# Get metadata for a specific table (shows location of current metadata file)
curl http://localhost:8480/catalog/v1/iceberg-lakehouse/namespaces/f1/tables/raw_races
```

### Warm-up (15 min) — Stage 0

Before running any ingestion:

```bash
# Verify Lakekeeper started and the warehouse was bootstrapped
curl -s http://localhost:8480/health | python3 -m json.tool
curl -s http://localhost:8480/management/v1/warehouse | python3 -m json.tool
```

The warehouse response should show `iceberg-lakehouse` pointing to `s3://lakehouse/`.
If it doesn't, the bootstrap container didn't run successfully — check `docker compose logs ilh-bootstrap`.

After first ingest:
```bash
# The namespace and tables should now exist
curl -s http://localhost:8480/catalog/v1/iceberg-lakehouse/namespaces/f1/tables | python3 -m json.tool
```

Then **look at what Lakekeeper stores in Postgres:**

```bash
psql -h localhost -p 5540 -U postgres postgres -c "\dt"
psql -h localhost -p 5540 -U postgres postgres -c "SELECT * FROM iceberg_tables LIMIT 5;"
```

You're looking at the rows that make `lake.f1.raw_races` resolve. This is what a catalog
is: a database of name → location mappings.

### Traps

| Trap | Symptom | Reality |
| --- | --- | --- |
| Warehouse not bootstrapped | `404 Not Found` on namespace/table calls | `bootstrap` container exited non-zero; check `docker compose logs ilh-bootstrap` |
| Lakekeeper started before Postgres was ready | `lakekeeper` restarts in a loop | `migrate` must succeed before `lakekeeper serve` — check `docker compose ps` ordering |
| Wrong endpoint in DuckDB ATTACH | `ATTACH` succeeds but `SELECT` returns nothing | Port mismatch: Lakekeeper is on 8480, not 8181 |
| PyIceberg catalog config missing | Tables write to MinIO but not in catalog | `load_catalog("rest", ...)` or `.dlt/config.toml` must point to Lakekeeper |

---

## T4 — DuckDB + iceberg extension

### Mental model

**It's the same DuckDB SQL you wrote in Phase 1, but DuckDB asks the catalog instead
of reading a file path.**

In Phase 1, dbt sources used `delta_table_path` to tell DuckDB exactly where to find
files. Here, DuckDB uses `ATTACH` to connect to Lakekeeper, then `SELECT * FROM
lake.f1.raw_races` asks Lakekeeper for the current metadata file path, reads the
manifest chain, and scans the Parquet files.

From your SQL's perspective, `lake.f1.raw_races` is just a table. The catalog
resolution is invisible.

### Minimal API

```sql
-- Load extensions (DuckDB auto-installs these on first use if connected to the internet)
LOAD iceberg;
LOAD httpfs;

-- Configure S3/MinIO credentials
SET s3_endpoint='localhost:9400';
SET s3_access_key_id='minioadmin';
SET s3_secret_access_key='minioadmin';
SET s3_url_style='path';
SET s3_use_ssl=false;
SET s3_region='us-east-1';

-- Attach the Lakekeeper REST catalog
-- The empty string path is intentional: the endpoint goes in the ENDPOINT option
ATTACH '' AS lake (
    TYPE ICEBERG,
    ENDPOINT 'http://localhost:8480',
    WAREHOUSE 'iceberg-lakehouse'
);

-- Now use it like any schema
SHOW ALL TABLES;
DESCRIBE lake.f1.raw_races;
SELECT * FROM lake.f1.raw_races LIMIT 5;

-- Time travel (if you have multiple snapshots)
SELECT * FROM lake.f1.raw_races FOR SYSTEM_TIME AS OF '2026-08-01';
```

In `dbt_project/profiles.yml`, the ATTACH is configured via the `attach:` block so dbt
runs it automatically at connection start. You don't repeat it in every model.

### Warm-up (20 min) — after Stage 1

Open a DuckDB shell and run the five commands above. Make sure:

1. `SHOW ALL TABLES` lists the tables from your catalog (not an empty result).
2. `DESCRIBE lake.f1.raw_races` shows the dlt-normalized column names.
3. `SELECT count(*) FROM lake.f1.raw_races` returns a non-zero row count.

**Then run `dbt build --select stg_races`** from the `dbt_project/` directory **without
any prior `dbt run`**. It should work. If it does, you've just proven that selective
builds work cold — the key improvement over Phase 1.

### Traps

| Trap | Symptom | Reality |
| --- | --- | --- |
| Missing `s3_url_style='path'` | S3 `NoSuchBucket` error | MinIO uses path-style addressing; DuckDB defaults to virtual-hosted-style |
| `s3_use_ssl=false` not set | `SSL routines::wrong version number` | MinIO on localhost has no TLS |
| ATTACH with wrong endpoint port | ATTACH succeeds, `SHOW ALL TABLES` returns nothing | The ATTACH itself doesn't validate connectivity; the first query does |
| `s3_endpoint` after ATTACH | S3 settings not applied to catalog reads | Set S3 credentials **before** ATTACH, not after — ATTACH captures the current config |
| Empty path in ATTACH | Confusion about why `ATTACH ''` works | The path argument is unused for `TYPE ICEBERG`; the catalog URL goes in `ENDPOINT`. An empty string is intentional. |

---

## T5 — dbt-duckdb with catalog sources

### Mental model

**It's the same dbt-duckdb you know from Phase 1, with two things changed: sources
reference catalog table names instead of file paths, and there's no Delta plugin.**

In Phase 1, `sources.yml` needed:
```yaml
- name: raw_races
  meta:
    plugin: delta
    delta_table_path: "data/raw/f1/raw_races.delta"
```

Here:
```yaml
sources:
  - name: f1
    database: lake          # the ATTACH alias from profiles.yml
    schema: f1              # the Iceberg namespace
    tables:
      - name: raw_races     # just the table name — catalog resolves the path
```

When dbt executes `{{ source('f1', 'raw_races') }}`, it generates `lake.f1.raw_races`.
DuckDB resolves that through the catalog. No path, no plugin, no `threads: 1`.

Everything else — `external` materialization, `dataset_location()` macro, `TRY_CAST`,
struct access — works identically to Phase 1.

### Minimal API

**profiles.yml** (already written — understand what each part does):

```yaml
attach:
  - path: ""
    alias: lake
    options:
      TYPE: ICEBERG
      ENDPOINT: "'http://localhost:8480'"
      WAREHOUSE: "'iceberg-lakehouse'"
```

This runs `ATTACH '' AS lake (TYPE ICEBERG, ENDPOINT 'http://localhost:8480', WAREHOUSE 'iceberg-lakehouse')` at connection start.

**sources.yml** (already written):
```yaml
sources:
  - name: f1
    database: lake
    schema: f1
    tables:
      - name: raw_races
      - name: raw_drivers
      - name: raw_results
      - name: raw_sprint_results
```

**A staging model** (stg_races.sql — but verify column names first):
```sql
{{
  config(
    materialized='external',
    location=dataset_location('staging'),
  )
}}

-- Run `DESCRIBE lake.f1.raw_races` before writing this SELECT.
-- dlt normalizes column names — source names won't match.

select
    season::integer       as season,
    round::integer        as round,
    race_name,
    ...
from {{ source('f1', 'raw_races') }}
```

### Warm-up (15 min) — Stage 3

```bash
cd dbt_project
uv run dbt debug    # verifies profile connects and catalog attaches
uv run dbt parse    # generates target/manifest.json (needed by Dagster)
uv run dbt build --select stg_races    # first model, cold
```

Watch the output carefully. If you see `Catalog Error: Table with name raw_races does
not exist`, either the ATTACH failed or the namespace doesn't exist yet (did Stage 1 run?).

### Traps

| Trap | Symptom | Reality |
| --- | --- | --- |
| Source column names from Jolpica API docs | All NULLs, no error | dlt normalized: check `DESCRIBE lake.f1.raw_races` |
| `threads: 1` copied from Phase 1 | Builds are slow for no reason | Not needed here; safe to use 4 |
| `external_location` instead of `dataset_location` | `macro 'dbt_macro__external_location' takes not more than 1 argument` | This was Phase 1's macro name collision — Phase 1's CLAUDE.md §12. Name is `dataset_location` here. |
| Running `dbt build` before `dbt parse` | Dagster `KeyError: manifest.json` | `dbt parse` generates `target/manifest.json` which Dagster reads at startup |
| `database: lake` missing in sources.yml | `lake.f1.raw_races` resolves as `f1.raw_races` (DuckDB's default catalog) | The `database` field in sources.yml is the ATTACH alias |

---

# Part 2 — The six stages

---

## S0 — Infrastructure · 1–2 hours · toolkit T3

### Goal

Three services healthy. Warehouse bootstrapped. You can list namespaces via curl and
inspect the Lakekeeper state in Postgres.

### The commands

```bash
cp .env.example .env
docker compose up -d
docker compose ps     # bootstrappers should show Exited (0)
curl http://localhost:8480/health
curl http://localhost:8480/management/v1/warehouse | python3 -m json.tool
```

### What to observe

- `docker compose ps` shows `ilh-minio`, `ilh-postgres`, `ilh-lakekeeper` as healthy.
- `ilh-minio-init`, `ilh-migrate`, `ilh-bootstrap` show `Exited (0)`.
- The warehouse response contains `iceberg-lakehouse` pointing to `s3://lakehouse/`.

### Break it on purpose

Stop Lakekeeper: `docker compose stop lakekeeper`. Now query DuckDB:
```sql
ATTACH '' AS lake (TYPE ICEBERG, ENDPOINT 'http://localhost:8480', WAREHOUSE 'iceberg-lakehouse');
SELECT * FROM lake.f1.raw_races;
```

Note the error: ATTACH might succeed (it doesn't validate connectivity), but the SELECT
fails. **This is the key architectural point: the catalog is not optional.** Without it,
there are no tables. Restart with `docker compose start lakekeeper`.

### Interview question

*What does a catalog store, and why is it separate from the data files?*

Answer: only the pointer (current metadata file path). Separating catalog from storage
means you can swap storage (MinIO → S3) without changing catalog state, and swap catalog
(Lakekeeper → Nessie) without moving data files.

---

## S1 — First Iceberg table · 2–3 hours · toolkit T1, T2

### Goal

Run the dlt pipeline. Verify the table is in MinIO (data files + metadata) and in the
Lakekeeper catalog (registered). The warm-up from T2 should succeed.

### The commands

```bash
uv run python ingestion/f1/pipeline.py
curl http://localhost:8480/catalog/v1/iceberg-lakehouse/namespaces/f1/tables
docker exec ilh-minio mc ls local/lakehouse/f1/raw_races/metadata/
```

### What to observe

- Catalog lists `raw_races`, `raw_drivers`, `raw_results`, `raw_sprint_results`.
- MinIO shows `data/` and `metadata/` directories under `f1/raw_races/`.
- `metadata/v1.metadata.json` exists and is valid JSON.

### Break it on purpose

Open `ingestion/f1/pipeline.py` and change the `data_selector` for `raw_races` to
`"MRData.wrong.path"`. Re-run. Notice: no error, but zero rows. Now run:

```python
dlt pipeline f1_iceberg show
```

dlt will show a successful load with 0 rows. **This is the silent-wrongness class that
dlt introduces: a wrong path loads an empty table.** Fix the selector and re-run.

### Interview question

*How does dlt's normalization affect your downstream models?*

Answer: dlt renames fields to snake_case and flattens nesting with double-underscores.
Staging models must match what dlt wrote, not the source schema. Always `DESCRIBE` after
ingest before writing a SELECT.

---

## S2 — DuckDB reads from catalog · 1–2 hours · toolkit T4

### Goal

`SELECT count(*) FROM lake.f1.raw_races` works cold — no prior dbt run, no persistent
`.duckdb` file, fresh DuckDB session.

### The commands

```bash
uv run duckdb    # or: python -c "import duckdb; conn = duckdb.connect()"
```

Then in DuckDB:
```sql
LOAD iceberg; LOAD httpfs;
SET s3_endpoint='localhost:9400';
SET s3_access_key_id='minioadmin'; SET s3_secret_access_key='minioadmin';
SET s3_url_style='path'; SET s3_use_ssl=false;

ATTACH '' AS lake (TYPE ICEBERG, ENDPOINT 'http://localhost:8480', WAREHOUSE 'iceberg-lakehouse');

SELECT count(*) FROM lake.f1.raw_races;
DESCRIBE lake.f1.raw_races;
```

### What to observe

- Row count is non-zero (should be 22 rows × 2 seasons = 44 for races, after both seasons).
- Column names are dlt-normalized (snake_case, double-underscore for nested fields).
- The session has no prior state — you opened a fresh DuckDB, no `.duckdb` file.

### Break it on purpose

**This is the moment that makes Phase 1's pain concrete.** Open Phase 1's dbt project
in another terminal and run:

```bash
cd ../polars-dbt-duckdb-dagster/dbt_project
dbt build --select mart_driver_standings
```

Without the persistent `lakehouse.duckdb` containing upstream views, this will fail
(or fail if the file is stale). Now run the same command from this project. It works.
The difference is the catalog.

### Interview question

*Why does `dbt build --select mart_x` work cold in this stack but not in Phase 1?*

Answer: Phase 1's upstream sources were DuckDB views that vanished when the process
exited — the persistent `.duckdb` was required to hold them across invocations. Here,
upstream sources are catalog-registered Iceberg tables. DuckDB finds them fresh through
Lakekeeper each run.

---

## S3 — Staging models · 2–3 hours · toolkit T5

### Goal

All four staging models (`stg_races`, `stg_drivers`, `stg_results`, `stg_sprint_results`)
build successfully from the catalog. `dbt build --select staging` works cold.

### The workflow

1. `DESCRIBE lake.f1.raw_races` in DuckDB. Write down the column names.
2. Update `stg_races.sql` to match (the scaffold has placeholders).
3. `dbt build --select stg_races`. Fix column names until it passes.
4. Repeat for drivers, results, sprint_results.

### Break it on purpose

In `stg_races.sql`, reference a column using the Jolpica API name (`"circuitId"` instead
of `"circuit__circuit_id"` or whatever dlt produced). Run `dbt build`. Observe: builds
successfully, but the column is all NULLs in the output Parquet. No error. **This is the
most important trap in the entire stack.**

Check `data/staging/f1/stg_races.parquet` with DuckDB:
```sql
SELECT * FROM '../data/staging/f1/stg_races.parquet' LIMIT 5;
```

Columns with wrong source names will be NULL. Fix them.

### Interview question

*Why do incorrect column names produce NULLs instead of errors in DuckDB?*

Answer: DuckDB resolves column names at query time against the Iceberg schema. An
unknown column name resolves to NULL in a SELECT (not an error) when the column simply
doesn't exist in the source. The schema match is permissive.

---

## S4 — Mart models · 2–3 hours · toolkit T5

### Goal

`mart_driver_standings` and `mart_country_race_summary` build and contain correct data.
Total points for each driver matches the known 2024 championship standings.

### The workflow

1. Write `mart_driver_standings.sql` joining `stg_results` and `stg_sprint_results`.
2. Build: `dbt build --select mart_driver_standings`.
3. Verify: check Max Verstappen's 2024 total against the known result (429 points).

### Break it on purpose

Run the mart **without** including sprint results. Compare the driver standings to the
known standings. Sprint race winners will have lower totals than expected — wrong numbers,
no error. This is the same class of silent wrongness as a missing join condition.

### Interview question

*How do you test the correctness of a batch pipeline's output?*

Answer: fix a known fact (e.g., the 2024 F1 championship result), compute it from your
pipeline, and compare. Real-world batch validation: join two sources with known totals
and assert they agree. The pipeline is correct if — and only if — the output matches a
ground truth you can verify independently.

---

## S5 — Dagster · 2–4 hours

### Goal

All assets materialize successfully from the Dagster UI. The asset graph shows correct
upstream → downstream ordering. Season partitions work.

### The commands

```bash
# Generate manifest.json first (Dagster reads it at startup)
uv run dbt parse --project-dir dbt_project

# Start Dagster
uv run dagster dev -h 0.0.0.0 -p 3000 -f dagster_project/definitions.py
```

Open http://localhost:3000. Materialize `f1_bronze_assets`, then `f1_dbt_assets`.

### What to observe

- `f1_bronze_assets` runs the dlt pipeline and shows load metadata in the run log.
- `f1_dbt_assets` runs `dbt build` and shows model results.
- Re-materializing `f1_bronze_assets` only re-runs the dlt pipeline, not dbt.

### Break it on purpose

Materialize `f1_dbt_assets` **without** first materializing `f1_bronze_assets`. Depending
on whether data already exists in the catalog, it will either work (if you ingested
manually before) or fail. **This tests whether Dagster's asset graph enforces the
dependency or just documents it.** With `dagster-dlt` properly wired, the asset graph
should prevent this — but verify it rather than assuming.

### Interview question

*What's the difference between Dagster's asset graph and a dbt DAG?*

Answer: Dagster's asset graph spans multiple tools — dlt assets (Python), dbt assets
(SQL), and any other compute. The dbt DAG covers only dbt models. The asset graph
unifies them into one lineage view with shared execution and retry semantics. In Phase 1,
`LakehouseDbtTranslator` bridged the two; here, `dagster-dlt` and `dagster-dbt` handle
it natively.

---

# Appendix — the silent-wrongness list

Failures in this stack that produce **wrong data and no error**. Add to this list every
time one bites you. These are what separate people who have run the system from people
who have only built it.

- **Wrong `data_selector` in dlt** — loads an empty table. Looks like success. `dlt pipeline show` says 0 rows.
- **Source column names in dbt SELECT** — all NULLs in the output Parquet. No error.
- **`write_disposition="append"` when re-running** — rows double. The count looks plausible.
- **Missing sprint results in the standings mart** — drivers who won sprints have lower points than the real standings. Plausibly wrong.
- **`LEFT JOIN` in a mart with a NULL key** — the `SUM` aggregates NULLs as zero contribution. Revenue looks slightly low.
- **DuckDB ATTACH pointing to wrong Lakekeeper port** — ATTACH succeeds, every table read fails with a confusing error that doesn't mention the port.
- **Metadata not updated after ingest** — DuckDB reads from a stale snapshot because Lakekeeper wasn't told about the new metadata file. Rows match an older load.
