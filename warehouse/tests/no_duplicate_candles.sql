SELECT
    symbol,
    source,
    window_start,
    COUNT(*) AS duplicate_count

FROM {{ ref('fact_candles_1m') }}

GROUP BY symbol, source, window_start

HAVING COUNT(*) > 1
