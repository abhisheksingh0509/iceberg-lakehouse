"""
F1 ingestion pipeline via dlt.

Pulls from the Jolpica REST API (Ergast-compatible mirror) and writes Iceberg
tables into Lakekeeper / MinIO.

Run:
    python ingestion/f1/pipeline.py

Credentials are picked up from .env / environment (see .env.example).

dlt writes Iceberg tables via its filesystem destination with table_format="iceberg".
PyIceberg handles catalog registration with Lakekeeper automatically when the
REST catalog is configured in .dlt/config.toml (see inline TODO).
"""

import os

import dlt
from dlt.sources.rest_api import rest_api_source

JOLPICA_BASE = "https://api.jolpi.ca/ergast/f1"
SEASONS = ["2023", "2024"]


def f1_source(season: str):
    """All F1 tables for one season from the Jolpica REST API."""
    return rest_api_source(
        {
            "client": {
                "base_url": f"{JOLPICA_BASE}/{season}",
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
                    "write_disposition": "replace",
                },
                {
                    "name": "raw_drivers",
                    "endpoint": {
                        "path": "drivers.json",
                        "data_selector": "MRData.DriverTable.Drivers",
                    },
                    "primary_key": ["driverId"],
                    "write_disposition": "replace",
                },
                {
                    "name": "raw_results",
                    "endpoint": {
                        "path": "results.json",
                        "data_selector": "MRData.RaceTable.Races",
                    },
                    "write_disposition": "replace",
                },
                {
                    "name": "raw_sprint_results",
                    "endpoint": {
                        "path": "sprint.json",
                        "data_selector": "MRData.RaceTable.Races",
                    },
                    "write_disposition": "replace",
                },
            ],
        },
        name=f"f1_{season}",
    )


if __name__ == "__main__":
    # TODO: Configure the Lakekeeper REST catalog in .dlt/config.toml so
    # dlt registers tables there automatically. The filesystem destination
    # with table_format="iceberg" calls PyIceberg, which reads the catalog
    # config from environment / config file. Example config.toml section:
    #
    #   [destination.filesystem.credentials]
    #   aws_access_key_id = "minioadmin"
    #   aws_secret_access_key = "minioadmin"
    #   endpoint_url = "http://localhost:9400"
    #
    #   [destination.filesystem]
    #   bucket_url = "s3://lakehouse/f1"

    pipeline = dlt.pipeline(
        pipeline_name="f1_iceberg",
        destination="filesystem",
        dataset_name="f1",
    )

    for season in SEASONS:
        print(f"Loading season {season}...")
        load_info = pipeline.run(
            f1_source(season=season),
            table_format="iceberg",
        )
        print(load_info)
