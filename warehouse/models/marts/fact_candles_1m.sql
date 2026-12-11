-- depends_on: {{ ref('stg_crypto_candles') }}
{{
    config(
        materialized='incremental',
        unique_key=['symbol', 'source', 'window_start'],
        incremental_strategy='delete+insert',
        on_schema_change='sync_all_columns',
        indexes=[
            {
                'columns': ['symbol', 'source', 'window_start'],
                'unique': true
            },
            {
                'columns': ['window_start']
            }
        ]
    )
}}

WITH metrics AS (

    SELECT *
    FROM {{ ref('int_crypto_metrics') }}

)

SELECT
    m.symbol,
    m.source,
    m.window_start,
    m.window_end,

    m.open_price,
    m.high_price,
    m.low_price,
    m.close_price,

    m.volume,
    m.trade_count,
    m.quote_volume,
    m.vwap,
    m.volatility,

    m.price_change,
    m.price_change_pct,
    m.moving_avg_5m,
    m.rolling_volume_5m,
    m.previous_close,
    m.return_pct,

    m.event_date,
    m.loaded_at

FROM metrics m

INNER JOIN {{ ref('dim_symbol') }} s
    ON m.symbol = s.symbol

INNER JOIN {{ ref('dim_time') }} t
    ON m.window_start = t.window_start

{% if is_incremental() %}

WHERE EXISTS (

    SELECT 1
    FROM {{ ref('stg_crypto_candles') }} changed

    WHERE changed.loaded_at >= (
        SELECT COALESCE(
            MAX(loaded_at),
            '1970-01-01'::TIMESTAMPTZ
        )
        FROM {{ this }}
    )

    AND changed.symbol = m.symbol
    AND changed.source = m.source

    AND m.window_start >= changed.window_start

)

{% endif %}
