import os
from pathlib import Path

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values

ROOT = Path(__file__).resolve().parents[1]

GOLD_PATH = Path(
    os.getenv("GOLD_PATH", str(ROOT / "data/gold"))
)

COLUMNS = [
    "symbol",
    "source",
    "window_start",
    "window_end",
    "open_price",
    "high_price",
    "low_price",
    "close_price",
    "volume",
    "trade_count",
    "quote_volume",
    "vwap",
    "volatility",
    "event_date"
]


def main():

    if not list(GOLD_PATH.rglob("*.parquet")):
        raise RuntimeError("No Gold Parquet files found")

    df = pd.read_parquet(GOLD_PATH)

    if df.empty:
        raise RuntimeError("Gold dataset is empty")

    df = df[COLUMNS]

    df["window_start"] = pd.to_datetime(
        df["window_start"], utc=True
    )

    df["window_end"] = pd.to_datetime(
        df["window_end"], utc=True
    )

    df["event_date"] = pd.to_datetime(
        df["event_date"]
    ).dt.date

    rows = list(df.itertuples(index=False, name=None))

    query = """
        INSERT INTO raw.crypto_candles_1m AS target (
            symbol, source, window_start, window_end,
            open_price, high_price, low_price, close_price,
            volume, trade_count, quote_volume,
            vwap, volatility, event_date
        )
        VALUES %s

        ON CONFLICT (symbol, source, window_start)
        DO UPDATE SET
            window_end = EXCLUDED.window_end,
            open_price = EXCLUDED.open_price,
            high_price = EXCLUDED.high_price,
            low_price = EXCLUDED.low_price,
            close_price = EXCLUDED.close_price,
            volume = EXCLUDED.volume,
            trade_count = EXCLUDED.trade_count,
            quote_volume = EXCLUDED.quote_volume,
            vwap = EXCLUDED.vwap,
            volatility = EXCLUDED.volatility,
            event_date = EXCLUDED.event_date,
            loaded_at = NOW()

        WHERE (
            target.window_end,
            target.open_price,
            target.high_price,
            target.low_price,
            target.close_price,
            target.volume,
            target.trade_count,
            target.quote_volume,
            target.vwap,
            target.volatility,
            target.event_date
        ) IS DISTINCT FROM (
            EXCLUDED.window_end,
            EXCLUDED.open_price,
            EXCLUDED.high_price,
            EXCLUDED.low_price,
            EXCLUDED.close_price,
            EXCLUDED.volume,
            EXCLUDED.trade_count,
            EXCLUDED.quote_volume,
            EXCLUDED.vwap,
            EXCLUDED.volatility,
            EXCLUDED.event_date
        )
    """

    conn = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        connect_timeout=10
    )

    try:
        with conn:
            with conn.cursor() as cursor:
                execute_values(
                    cursor,
                    query,
                    rows,
                    page_size=500
                )

        print(f"Successfully processed {len(rows)} candles")

    finally:
        conn.close()


if __name__ == "__main__":
    main()
