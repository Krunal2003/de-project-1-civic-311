WITH agg AS (
  SELECT
    MAX(ingested_at) AS max_ingested_at
  FROM {{ ref('requests_clean') }}
)
SELECT 1
FROM agg
WHERE TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), max_ingested_at, HOUR) > 60
