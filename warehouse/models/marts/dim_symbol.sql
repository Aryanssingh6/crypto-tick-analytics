SELECT
    symbol,
    REPLACE(symbol, 'USDT', '') AS base_asset,
    'USDT' AS quote_asset,

    CASE symbol
        WHEN 'BTCUSDT' THEN 'Bitcoin'
        WHEN 'ETHUSDT' THEN 'Ethereum'
        WHEN 'SOLUSDT' THEN 'Solana'
        WHEN 'BNBUSDT' THEN 'BNB'
        WHEN 'XRPUSDT' THEN 'XRP'
        ELSE 'Unknown'
    END AS asset_name

FROM (
    SELECT DISTINCT symbol
    FROM {{ ref('stg_crypto_candles') }}
) AS symbols
