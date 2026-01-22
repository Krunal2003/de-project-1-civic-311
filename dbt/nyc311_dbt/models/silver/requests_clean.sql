{{ config(
    materialized='incremental',
    unique_key='unique_key',
    partition_by={"field": "ingested_at", "data_type": "timestamp"},
    cluster_by=["borough", "complaint_type"]
) }}

WITH src AS (
  SELECT
    SAFE_CAST(unique_key AS INT64) AS unique_key,
    SAFE_CAST(ingested_at AS TIMESTAMP) AS ingested_at,
    SAFE_CAST(created_date AS TIMESTAMP) AS created_ts,
    SAFE_CAST(closed_date  AS TIMESTAMP) AS closed_ts,

    UPPER(TRIM(SAFE_CAST(borough AS STRING))) AS borough,
    TRIM(SAFE_CAST(city AS STRING)) AS city,
    TRIM(SAFE_CAST(incident_zip AS STRING)) AS incident_zip,

    TRIM(SAFE_CAST(agency AS STRING)) AS agency,
    TRIM(SAFE_CAST(agency_name AS STRING)) AS agency_name,

    TRIM(SAFE_CAST(complaint_type AS STRING)) AS complaint_type,
    TRIM(SAFE_CAST(descriptor AS STRING)) AS descriptor,

    TRIM(SAFE_CAST(status AS STRING)) AS status,

    SAFE_CAST(latitude AS FLOAT64)  AS latitude,
    SAFE_CAST(longitude AS FLOAT64) AS longitude,

    location
  FROM {{ source('nyc311', 'requests_raw_ext') }}

  {% if is_incremental() %}
    -- only pull new ingestions
    WHERE SAFE_CAST(ingested_at AS TIMESTAMP)
          > (SELECT MAX(ingested_at) FROM {{ this }})
  {% endif %}
),

filtered AS (
  SELECT *
  FROM src
  WHERE unique_key IS NOT NULL
    AND ingested_at IS NOT NULL
)

SELECT *
FROM filtered
QUALIFY ROW_NUMBER() OVER (
  PARTITION BY unique_key
  ORDER BY created_ts DESC
) = 1
