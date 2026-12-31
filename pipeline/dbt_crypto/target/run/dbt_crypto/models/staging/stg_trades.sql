

  create or replace view `project-07361b20-6c8d-4869-804`.`analytics`.`stg_trades`
  OPTIONS()
  as WITH ranked AS (
  SELECT
    trade_id,
    product_id,
    CAST(price AS FLOAT64) AS price,
    CAST(size AS FLOAT64) AS size,
    side,
    event_time,
    ROW_NUMBER() OVER (PARTITION BY trade_id ORDER BY event_time DESC) AS rn
  FROM `project-07361b20-6c8d-4869-804`.`raw`.`trades`
  WHERE trade_id IS NOT NULL
    AND price > 0
)
SELECT
  trade_id,
  product_id,
  price,
  size,
  side,
  event_time
FROM ranked
WHERE rn = 1;

