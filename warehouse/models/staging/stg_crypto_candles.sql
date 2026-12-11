WITH source_data AS (

    SELECT *
    FROM {{ source('crypto_raw', 'crypto_candles_1m') }}

),

cleaned AS (

    SELECT
        UPPER(TRIM(symbol)) AS symbol,
        LOWER(TRIM(source)) AS source,

        window_start,
        window_end,

        open_price,
        high_price,
        low_price,
        close_price,

        volume,
        trade_count,
        quote_volume,
        vwap,
        volatility,

        event_date,
        loaded_at,

        close_price - open_price AS price_change,

        ROUND(
            (
                (close_price - open_price)
                / NULLIF(open_price, 0) * 100
            )::NUMERIC,
            4
        ) AS price_change_pct

    FROM source_data

    WHERE open_price > 0
      AND close_price > 0
      AND volume > 0
      AND trade_count > 0

)

SELECT *
FROM cleaned
