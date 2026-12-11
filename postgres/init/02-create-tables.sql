CREATE SCHEMA IF NOT EXISTS raw;

CREATE TABLE IF NOT EXISTS raw.crypto_candles_1m (
    symbol VARCHAR(20) NOT NULL,
    source VARCHAR(20) NOT NULL,
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,

    open_price DOUBLE PRECISION NOT NULL,
    high_price DOUBLE PRECISION NOT NULL,
    low_price DOUBLE PRECISION NOT NULL,
    close_price DOUBLE PRECISION NOT NULL,

    volume DOUBLE PRECISION NOT NULL,
    trade_count BIGINT NOT NULL,
    quote_volume DOUBLE PRECISION NOT NULL,
    vwap DOUBLE PRECISION NOT NULL,
    volatility DOUBLE PRECISION NOT NULL,

    event_date DATE NOT NULL,
    loaded_at TIMESTAMPTZ DEFAULT NOW(),

    PRIMARY KEY (symbol, source, window_start),

    CHECK (high_price >= low_price),
    CHECK (open_price BETWEEN low_price AND high_price),
    CHECK (close_price BETWEEN low_price AND high_price),
    CHECK (low_price > 0),
    CHECK (volume > 0),
    CHECK (trade_count > 0),
    CHECK (volatility >= 0),
    CHECK (window_end > window_start),
    CHECK (source IN ('binance', 'simulator'))
);

CREATE INDEX IF NOT EXISTS idx_candles_window
ON raw.crypto_candles_1m (window_start DESC);

CREATE INDEX IF NOT EXISTS idx_candles_symbol_date
ON raw.crypto_candles_1m (symbol, event_date);

