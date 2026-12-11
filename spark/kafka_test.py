from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = (
    SparkSession.builder
    .appName("CryptoKafkaTest")
    .master("local[2]")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

print("Spark session created successfully", flush=True)

df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", "raw_ticks")
    .option("startingOffsets", "latest")
    .option("maxOffsetsPerTrigger", "1000")
    .load()
)

ticks = df.select(
    col("key").cast("string").alias("symbol"),
    col("value").cast("string").alias("raw_json"),
    col("partition"),
    col("offset"),
    col("timestamp")
)

query = (
    ticks.writeStream
    .format("console")
    .outputMode("append")
    .option("truncate", "false")
    .option("numRows", "5")
    .option(
        "checkpointLocation",
        "/opt/project/data/checkpoints/kafka_test"
    )
    .trigger(processingTime="10 seconds")
    .start()
)

print("Kafka streaming query started", flush=True)

query.awaitTermination()
