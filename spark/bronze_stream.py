import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    current_timestamp,
    to_date
)

KAFKA_SERVER = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka:29092"
)

KAFKA_TOPIC = os.getenv(
    "KAFKA_TOPIC",
    "raw_ticks"
)

BRONZE_PATH = os.getenv(
    "BRONZE_PATH",
    "/opt/project/data/bronze"
)

CHECKPOINT_PATH = os.getenv(
    "CHECKPOINT_PATH",
    "/opt/project/data/checkpoints"
)

spark = (
    SparkSession.builder
    .appName("CryptoBronzeStreaming")
    .master("local[2]")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

print("Bronze Spark session started", flush=True)

# Read raw Kafka messages
kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_SERVER)
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", "1000")
    .option("failOnDataLoss", "true")
    .load()
)

# Preserve raw payload and Kafka metadata
bronze_df = kafka_df.select(
    col("key").cast("string").alias("symbol"),
    col("value").cast("string").alias("raw_json"),
    col("topic"),
    col("partition"),
    col("offset"),
    col("timestamp").alias("kafka_timestamp"),
    current_timestamp().alias("processed_at")
)

# Partition data by Kafka message date
bronze_df = bronze_df.withColumn(
    "ingestion_date",
    to_date(col("kafka_timestamp"))
)

bronze_df.printSchema()

# Store data in Parquet format
query = (
    bronze_df.writeStream
    .queryName("bronze_ingestion")
    .format("parquet")
    .outputMode("append")
    .option("path", BRONZE_PATH)
    .option(
        "checkpointLocation",
        f"{CHECKPOINT_PATH}/bronze"
    )
    .option("compression", "snappy")
    .partitionBy("ingestion_date")
    .trigger(processingTime="15 seconds")
    .start()
)

print("Bronze streaming started successfully", flush=True)
print(f"Output path: {BRONZE_PATH}", flush=True)

try:
    query.awaitTermination()
except KeyboardInterrupt:
    query.stop()
finally:
    spark.stop()
