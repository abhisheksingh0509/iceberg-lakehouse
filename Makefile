.DEFAULT_GOAL := help

.PHONY: help up down clean health tables ingest transform duckdb dagster

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-14s\033[0m %s\n", $$1, $$2}'

# ── Infrastructure ────────────────────────────────────────────────────────────

up: ## Start MinIO + Lakekeeper + Postgres
	docker compose up -d

down: ## Stop containers (data volumes preserved)
	docker compose down

clean: ## Stop containers AND delete all data volumes
	docker compose down -v
	@echo "All data volumes deleted. Re-run 'make up' to start fresh."

# ── Health checks ─────────────────────────────────────────────────────────────

health: ## Check Lakekeeper and MinIO are healthy
	@echo "--- Lakekeeper ---"
	@curl -sf http://localhost:8480/health && echo " OK" || echo " FAILED"
	@echo "--- MinIO ---"
	@docker exec ilh-minio mc ready local 2>/dev/null && echo "MinIO OK" || echo "MinIO FAILED"

tables: ## List Iceberg tables registered in the catalog
	@curl -sf http://localhost:8480/catalog/v1/iceberg-lakehouse/namespaces/f1/tables \
	  | python3 -m json.tool 2>/dev/null || echo "No tables yet (run 'make ingest' first)"

catalog: ## Show catalog warehouse info
	@curl -sf http://localhost:8480/management/v1/warehouse | python3 -m json.tool

# ── Pipeline ──────────────────────────────────────────────────────────────────

ingest: ## Run the dlt F1 pipeline (all seasons)
	uv run python ingestion/f1/pipeline.py

transform: ## Run dbt build (all models)
	uv run dbt build --project-dir dbt_project

transform-staging: ## Run dbt staging models only
	uv run dbt build --project-dir dbt_project --select staging

parse: ## Generate dbt manifest.json (required before starting Dagster)
	uv run dbt parse --project-dir dbt_project

# ── Query ─────────────────────────────────────────────────────────────────────

duckdb: ## Open a DuckDB shell connected to the Lakekeeper catalog
	@uv run python -c " \
	import duckdb; \
	conn = duckdb.connect(); \
	conn.execute(\"LOAD iceberg; LOAD httpfs;\"); \
	conn.execute(\"SET s3_endpoint='localhost:9400';\"); \
	conn.execute(\"SET s3_access_key_id='minioadmin';\"); \
	conn.execute(\"SET s3_secret_access_key='minioadmin';\"); \
	conn.execute(\"SET s3_url_style='path';\"); \
	conn.execute(\"SET s3_use_ssl=false;\"); \
	conn.execute(\"ATTACH '' AS lake (TYPE ICEBERG, ENDPOINT 'http://localhost:8480', WAREHOUSE 'iceberg-lakehouse');\"); \
	print('Connected. Tables:'); \
	print(conn.execute('SHOW ALL TABLES').fetchdf()); \
	"
	@echo "Run: uv run duckdb then paste the ATTACH command from GETTING_STARTED.md §3"

# ── Orchestration ─────────────────────────────────────────────────────────────

dagster: ## Start Dagster dev server (requires dbt manifest — run 'make parse' first)
	uv run dagster dev -h 0.0.0.0 -p 3000 -f dagster_project/definitions.py

# ── Inspection ────────────────────────────────────────────────────────────────

miniomc: ## Open MinIO mc shell for browsing data files
	docker exec -it ilh-minio mc

psql: ## Connect to Lakekeeper's Postgres (inspect catalog metadata)
	psql -h localhost -p 5540 -U postgres postgres

minio-ls: ## List top-level contents of the lakehouse bucket
	docker exec ilh-minio mc ls local/lakehouse/
