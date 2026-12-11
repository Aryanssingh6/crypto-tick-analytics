import os
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    DoubleType,
    BooleanType,
    TimestampType,
    IntegerType,
    DateType
)

BRONZE = os.getenv(
    "BRONZE_PATH", "/opt/project/data/bronze"
)

SILVER = os.getenv(
    "SILVER_PATH", "/opt/project/data/silver"
)

GOLD = os.getenv(
    "GOLD_PATH", "/opt/project/data/gold"
)

CHECKPOINT = os.getenv(
    "CHECKPOINT_PATH", "/opt/project/data/checkpoints"
)

SYMBOLS = os.getenv(
    "CRYPTO_SYMBOLS",
    "BTCUSDT,ETHUSDT,SOLUSDT,BNBUSDT,XRPUSDT"
).split(",")

WATERMARK = os.getenv(
    "WATERMARK_DURATION", "2 minutes"
)

WINDOW = os.getenv(
    "WINDOW_DURATION", "1 minute"
)

spark = (
    SparkSession.builder
    .appName("CryptoUnifiedStreaming")
    .master("local[2]")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.sql.adaptive.enabled", "false")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

queries = []

# ==========================================
# BRONZE LAYER
# ==========================================

kafka_df = (
    spark.readStream
    .format("kafka")
    .option(
        "kafka.bootstrap.servers",
        os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
    )
    .option(
        "subscribe",
        os.getenv("KAFKA_TOPIC", "raw_ticks")
    )
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", 1000)
    .option("failOnDataLoss", "true")
    .load()
)

bronze_df = kafka_df.select(
    F.col("key").cast("string").alias("symbol"),
    F.col("value").cast("string").alias("raw_json"),
    "topic",
    "partition",
    "offset",
    F.col("timestamp").alias("kafka_timestamp"),
    F.current_timestamp().alias("processed_at")
).withColumn(
    "ingestion_date",
    F.to_date("kafka_timestamp")
)

bronze_schema = StructType([
    StructField("symbol", StringType()),
    StructField("raw_json", StringType()),
    StructField("topic", StringType()),
    StructField("partition", IntegerType()),
    StructField("offset", LongType()),
    StructField("kafka_timestamp", TimestampType()),
    StructField("processed_at", TimestampType()),
    StructField("ingestion_date", DateType())
])

tick_schema = StructType([
    StructField("trade_id", LongType()),
    StructField("symbol", StringType()),
    StructField("price", DoubleType()),
    StructField("quantity", DoubleType()),
    StructField("event_time", TimestampType()),
    StructField("ingestion_time", TimestampType()),
    StructField("is_buyer_maker", BooleanType()),
    StructField("source", StringType())
])


def start_writer(df, name, path, partition, interval):

    query = (
        df.writeStream
        .queryName(name)
        .format("parquet")
        .outputMode("append")
        .option("path", path)
        .option(
            "checkpointLocation",
            f"{CHECKPOINT}/{name}"
        )
        .option("compression", "snappy")
        .partitionBy(partition)
        .trigger(processingTime=interval)
        .start()
    )

    queries.append(query)

    print(f"STARTED: {name}", flush=True)

    return query


try:

    start_writer(
        bronze_df,
        "bronze",
        BRONZE,
        "ingestion_date",
        "15 seconds"
    )

    # ======================================
    # SILVER LAYER
    # ======================================

    bronze_input = (
        spark.readStream
        .schema(bronze_schema)
        .option("maxFilesPerTrigger", 20)
        .parquet(BRONZE)
    )

    parsed = bronze_input.withColumn(
        "tick",
        F.from_json("raw_json", tick_schema)
    ).select(
        "tick.*",
        F.col("symbol").alias("kafka_symbol"),
        "topic",
        "partition",
        "offset",
        "kafka_timestamp"
    )

    silver_df = parsed.filter(
        F.col("trade_id").isNotNull()
        & (F.col("trade_id") >= 0)
        & F.col("symbol").isin(SYMBOLS)
        & (F.col("symbol") == F.col("kafka_symbol"))
        & F.col("price").isNotNull()
        & ~F.isnan("price")
        & (F.col("price") > 0)
        & (F.col("price") < float("inf"))
        & F.col("quantity").isNotNull()
        & ~F.isnan("quantity")
        & (F.col("quantity") > 0)
        & (F.col("quantity") < float("inf"))
        & F.col("event_time").isNotNull()
        & F.col("ingestion_time").isNotNull()
        & F.col("is_buyer_maker").isNotNull()
        & F.col("source").isin("simulator", "binance")
    )

    silver_df = (
        silver_df
        .withWatermark("event_time", WATERMARK)
        .dropDuplicatesWithinWatermark(
            ["source", "symbol", "trade_id"]
        )
        .drop("kafka_symbol")
        .withColumn(
            "event_date", F.to_date("event_time")
        )
        .withColumn(
            "silver_processed_at",
            F.current_timestamp()
        )
    )

    start_writer(
        silver_df,
        "silver",
        SILVER,
        "event_date",
        "20 seconds"
    )

    # ======================================
    # GOLD LAYER
    # ======================================

    silver_schema = spark.read.parquet(SILVER).schema

    silver_input = (
        spark.readStream
        .schema(silver_schema)
        .parquet(SILVER)
    )

    aggregated = (
        silver_input
        .withWatermark("event_time", WATERMARK)
        .groupBy(
            F.window("event_time", WINDOW),
            "symbol",
            "source"
        )
        .agg(
            F.min_by(
                "price",
                F.struct("event_time", "trade_id")
            ).alias("open_price"),

            F.max("price").alias("high_price"),

            F.min("price").alias("low_price"),

            F.max_by(
                "price",
                F.struct("event_time", "trade_id")
            ).alias("close_price"),

            F.sum("quantity").alias("volume"),

            F.count("*").alias("trade_count"),

            F.sum(
                F.col("price") * F.col("quantity")
            ).alias("quote_volume"),

            F.stddev_pop("price").alias("volatility")
        )
    )

    gold_df = aggregated.withColumn(
        "vwap",
        F.col("quote_volume") / F.col("volume")
    ).select(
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

    start_writer(
        gold_df,
        "gold",
        GOLD,
        "event_date",
        "30 seconds"
    )

    print(
        "ALL THREE STREAMING QUERIES STARTED",
        flush=True
    )

    # ======================================
    # CONTINUOUS MONITORING
    # ======================================

    while True:

        for query in queries:

            if not query.isActive:
                raise RuntimeError(
                    f"{query.name} stopped: "
                    f"{query.exception()}"
                )

            progress = query.lastProgress

            if progress:
                print(
                    f"{query.name.upper()} | "
                    f"Batch={progress['batchId']} | "
                    f"InputRows={progress['numInputRows']}",
                    flush=True
                )

        time.sleep(30)

except KeyboardInterrupt:

    print("Stopping streaming pipeline...")

finally:

    for query in reversed(queries):
        if query.isActive:
            query.stop()

    spark.stop()

