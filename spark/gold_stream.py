import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

SILVER_PATH = os.getenv(
    "SILVER_PATH",
    "/opt/project/data/silver"
)

GOLD_PATH = os.getenv(
    "GOLD_PATH",
    "/opt/project/data/gold"
)

CHECKPOINT_PATH = os.getenv(
    "CHECKPOINT_PATH",
    "/opt/project/data/checkpoints"
)

WINDOW_DURATION = os.getenv(
    "WINDOW_DURATION", "1 minute"
)

WATERMARK = os.getenv(
    "WATERMARK_DURATION", "2 minutes"
)

spark = (
    SparkSession.builder
    .appName("CryptoGoldAnalytics")
    .master("local[2]")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# Infer schema from existing Silver files
silver_schema = (
    spark.read.parquet(SILVER_PATH).schema
)

# Read Silver as streaming source
silver_df = (
    spark.readStream
    .schema(silver_schema)
    .parquet(SILVER_PATH)
)

# Aggregate trades into one-minute candles
candles = (
    silver_df
    .withWatermark("event_time", WATERMARK)
    .groupBy(
        F.window("event_time", WINDOW_DURATION),
        F.col("symbol"),
        F.col("source")
    )
    .agg(
        F.min_by(
            F.col("price"),
            F.struct("event_time", "trade_id")
        ).alias("open_price"),

        F.max("price").alias("high_price"),

        F.min("price").alias("low_price"),

        F.max_by(
            F.col("price"),
            F.struct("event_time", "trade_id")
        ).alias("close_price"),

        F.sum("quantity").alias("volume"),

        F.count("*").alias("trade_count"),

        F.sum(
            F.col("price") * F.col("quantity")
        ).alias("quote_volume"),

        F.stddev_pop("price").alias("volatility")
    )
    .withColumn(
        "vwap",
        F.col("quote_volume") / F.col("volume")
    )
)

# Flatten window columns
gold_df = candles.select(
    "symbol",
    "source",
    F.col("window.start").alias("window_start"),
    F.col("window.end").alias("window_end"),
    "open_price",
    "high_price",
    "low_price",
    "close_price",
    "volume",
    "trade_count",
    "quote_volume",
    "vwap",
    "volatility"
).withColumn(
    "event_date",
    F.to_date("window_start")
)

gold_df.printSchema()

query = (
    gold_df.writeStream
    .queryName("gold_crypto_analytics")
    .format("parquet")
    .outputMode("append")
    .option("path", GOLD_PATH)
    .option(
        "checkpointLocation",
        f"{CHECKPOINT_PATH}/gold"
    )
    .option("compression", "snappy")
    .partitionBy("event_date")
    .trigger(processingTime="15 seconds")
    .start()
)

print("Gold streaming started successfully", flush=True)
print(f"Output path: {GOLD_PATH}", flush=True)

try:
    query.awaitTermination()
except KeyboardInterrupt:
    query.stop()
finally:
    spark.stop()
