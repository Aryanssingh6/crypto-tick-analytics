SELECT COUNT(*) AS row_count
FROM {{ ref('fact_candles_1m') }}
HAVING COUNT(*) = 0
