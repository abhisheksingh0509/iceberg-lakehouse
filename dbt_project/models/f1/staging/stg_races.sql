{{
  config(
    materialized='external',
    location=dataset_location('staging'),
  )
}}

-- NOTE: Column names below reflect dlt's normalization (snake_case, lowercased).
-- Run `dlt pipeline f1_iceberg show` or inspect the table after first ingest
-- to verify exact names, then adjust these selects.

select
    "season"::integer                       as season,
    "round"::integer                        as round,
    "race_name"                             as race_name,
    "date"::date                            as race_date,
    "circuit__circuit_id"                   as circuit_id,
    "circuit__circuit_name"                 as circuit_name,
    "circuit__location__country"            as country,
    "circuit__location__locality"           as locality
from {{ source('f1', 'raw_races') }}
