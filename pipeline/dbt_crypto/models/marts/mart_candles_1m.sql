{{
    config(
        materialized='table',
        partition_by={
            "field": "minute",
            "data_type": "timestamp",
            "granularity": "day"
        },
        cluster_by=['product_id']
    )
}}

SELECT
  product_id,
  TIMESTAMP_TRUNC(event_time, MINUTE) AS minute,
  ARRAY_AGG(price ORDER BY event_time ASC LIMIT 1)[OFFSET(0)] AS open_price,
  MAX(price) AS high_price,
  MIN(price) AS low_price,
  ARRAY_AGG(price ORDER BY event_time DESC LIMIT 1)[OFFSET(0)] AS close_price,
  SUM(size) AS volume,
  COUNT(*) AS trade_count
FROM {{ ref('stg_trades') }}
GROUP BY 1, 2
