WITH candles AS (

    SELECT *
    FROM {{ ref('stg_crypto_candles') }}

),

metrics AS (

    SELECT
        *,

        AVG(close_price) OVER (
            PARTITION BY symbol, source
            ORDER BY window_start
            RANGE BETWEEN INTERVAL '4 minutes'
            PRECEDING AND CURRENT ROW
        ) AS moving_avg_5m,

        SUM(volume) OVER (
            PARTITION BY symbol, source
            ORDER BY window_start
            RANGE BETWEEN INTERVAL '4 minutes'
            PRECEDING AND CURRENT ROW
        ) AS rolling_volume_5m,

        LAG(close_price) OVER (
            PARTITION BY symbol, source
            ORDER BY window_start
        ) AS previous_close

    FROM candles

)

SELECT
    *,

    ROUND(
        (
            (close_price - previous_close)
            / NULLIF(previous_close, 0) * 100
        )::NUMERIC,
        4
    ) AS return_pct

FROM metrics
