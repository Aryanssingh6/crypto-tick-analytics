import os
from itertools import islice

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import SparkSession

GOLD_PATH = os.getenv(
    "GOLD_PATH", "/opt/project/data/gold"
)

BATCH_SIZE = 500

spark = (
    SparkSession.builder
    .appName("CryptoPostgresLoader")
    .master("local[2]")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

UPSERT_SQL = """
INSERT INTO raw.crypto_candles_1m (
    symbol,
    source,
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
    event_date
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
    loaded_at = NOW();
"""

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


def get_connection():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        database=os.getenv(
            "POSTGRES_DB", "crypto_warehouse"
        ),
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        connect_timeout=10,
        options="-c timezone=UTC"
    )


def main():
    connection = None

    try:
        print("Reading Gold Parquet files", flush=True)

        df = spark.read.parquet(GOLD_PATH)

        df.select(
            "symbol",
            "window_start",
            "open_price",
            "close_price",
            "vwap",
            "trade_count"
        ).show(10, truncate=False)

        df = df.select(*COLUMNS)

        connection = get_connection()

        print(
            "PostgreSQL connected successfully",
            flush=True
        )

        total_loaded = 0

        rows = df.toLocalIterator()

        with connection.cursor() as cursor:
            while True:
                batch = list(
                    islice(rows, BATCH_SIZE)
                )

                if not batch:
                    break

                values = [
                    tuple(row[c] for c in COLUMNS)
                    for row in batch
                ]

                execute_values(
                    cursor,
                    UPSERT_SQL,
                    values,
                    page_size=BATCH_SIZE
                )

                connection.commit()

                total_loaded += len(values)

                print(
                    f"Batch committed: {len(values)} rows",
                    flush=True
                )

        print(
            f"Total rows upserted: {total_loaded}",
            flush=True
        )

        print(
            "PostgreSQL loading completed",
            flush=True
        )

    except Exception as error:
        if connection is not None:
            connection.rollback()

        print(f"Loading failed: {error}", flush=True)
        raise

    finally:
        if connection is not None:
            connection.close()

        spark.stop()


if __name__ == "__main__":
    main()
