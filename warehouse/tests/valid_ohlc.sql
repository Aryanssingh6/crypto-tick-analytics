SELECT *
FROM {{ ref('fact_candles_1m') }}

WHERE high_price < low_price
   OR open_price < low_price
   OR open_price > high_price
   OR close_price < low_price
   OR close_price > high_price
   OR low_price <= 0
   OR volume <= 0
   OR trade_count <= 0
   OR volatility < 0
