
  
    

    create or replace table `project-07361b20-6c8d-4869-804`.`analytics`.`mart_candles_1m`
      
    partition by timestamp_trunc(minute, day)
    cluster by product_id

    
    OPTIONS()
    as (
      

SELECT
  product_id,
  TIMESTAMP_TRUNC(event_time, MINUTE) AS minute,
  ARRAY_AGG(price ORDER BY event_time ASC LIMIT 1)[OFFSET(0)] AS open_price,
  MAX(price) AS high_price,
  MIN(price) AS low_price,
  ARRAY_AGG(price ORDER BY event_time DESC LIMIT 1)[OFFSET(0)] AS close_price,
  SUM(size) AS volume,
  COUNT(*) AS trade_count
FROM `project-07361b20-6c8d-4869-804`.`analytics`.`stg_trades`
GROUP BY 1, 2
    );
  