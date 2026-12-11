import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    current_timestamp,
    to_date,
    isnan
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    IntegerType,
    DoubleType,
    BooleanType,
    TimestampType,
    DateType
)

BRONZE_PATH = os.getenv(
    "BRONZE_PATH", "/opt/project/data/bronze"
)

SILVER_PATH = os.getenv(
    "SILVER_PATH", "/opt/project/data/silver"
)

CHECKPOINT_PATH = os.getenv(
    "CHECKPOINT_PATH", "/opt/project/data/checkpoints"
)

WATERMARK = os.getenv(
    "WATERMARK_DURATION", "2 minutes"
)

SYMBOLS = os.getenv(
    "CRYPTO_SYMBOLS",
    "BTCUSDT,ETHUSDT,SOLUSDT,BNBUSDT,XRPUSDT"
).split(",")

spark = (
    SparkSession.builder
    .appName("CryptoSilverStreaming")
    .master("local[2]")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# Bronze schema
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

# Expected JSON schema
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

# Read Bronze Parquet files
bronze_df = (
    spark.readStream
    .schema(bronze_schema)
    .option("maxFilesPerTrigger", 20)
    .parquet(BRONZE_PATH)
)

# Parse JSON
parsed_df = bronze_df.withColumn(
    "tick",
    from_json(col("raw_json"), tick_schema)
)

ticks = parsed_df.select(
    "tick.*",
    col("symbol").alias("kafka_symbol"),
    "topic",
    "partition",
    "offset",
    "kafka_timestamp"
)

# Data validation
clean_df = ticks.filter(
    col("trade_id").isNotNull()
    & (col("trade_id") >= 0)
    & col("symbol").isin(SYMBOLS)
    & (col("symbol") == col("kafka_symbol"))
    & col("price").isNotNull()
    & (~isnan(col("price")))
    & (col("price") > 0)
    & (col("price") < float("inf"))
    & col("quantity").isNotNull()
    & (~isnan(col("quantity")))
    & (col("quantity") > 0)
    & (col("quantity") < float("inf"))
    & col("event_time").isNotNull()
    & col("ingestion_time").isNotNull()
    & col("is_buyer_maker").isNotNull()
    & col("source").isin("simulator", "binance")
)

# Remove duplicate trades
silver_df = (
    clean_df
    .withWatermark("event_time", WATERMARK)
    .dropDuplicatesWithinWatermark(
        ["source", "symbol", "trade_id"]
    )
    .drop("kafka_symbol")
    .withColumn("event_date", to_date(col("event_time")))
    .withColumn("silver_processed_at", current_timestamp())
)

silver_df.printSchema()

# Write cleaned data
query = (
    silver_df.writeStream
    .queryName("silver_cleaning")
    .format("parquet")
    .outputMode("append")
    .option("path", SILVER_PATH)
    .option(
        "checkpointLocation",
        f"{CHECKPOINT_PATH}/silver"
    )
    .option("compression", "snappy")
    .partitionBy("event_date")
    .trigger(processingTime="15 seconds")
    .start()
)

print("Silver streaming started successfully", flush=True)
print(f"Output path: {SILVER_PATH}", flush=True)

try:
    query.awaitTermination()
except KeyboardInterrupt:
    query.stop()
finally:
    spark.stop()
