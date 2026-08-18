from pathlib import Path

from dagster import Definitions
from dagster_dbt import DbtCliResource, dbt_assets
from dagster_dlt import DagsterDltResource, dlt_assets

from ingestion.f1.pipeline import f1_source

DBT_PROJECT_DIR = Path(__file__).parent.parent / "dbt_project"


# Bronze: one asset per season, written by dlt into Iceberg via Lakekeeper.
# TODO: add StaticPartitionsDefinition(["2023", "2024"]) once Dagster-dlt
# partition support is confirmed for the filesystem+iceberg destination.
@dlt_assets(dlt_source=f1_source(season="2024"), name="f1_bronze")
def f1_bronze_assets(context, dlt: DagsterDltResource):
    yield from dlt.run(context=context)


# Silver + Gold: dbt models. Reads from the Lakekeeper catalog (lake.f1.*),
# writes Parquet to data/staging/f1/ and data/marts/f1/.
@dbt_assets(manifest=DBT_PROJECT_DIR / "target" / "manifest.json")
def f1_dbt_assets(context, dbt: DbtCliResource):
    yield from dbt.cli(["build"], context=context).stream()


defs = Definitions(
    assets=[f1_bronze_assets, f1_dbt_assets],
    resources={
        "dbt": DbtCliResource(project_dir=str(DBT_PROJECT_DIR)),
        "dlt": DagsterDltResource(),
    },
)
