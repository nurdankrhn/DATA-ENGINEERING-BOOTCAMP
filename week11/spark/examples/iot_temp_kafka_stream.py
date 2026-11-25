"""Week 11: Kafka -> Spark Structured Streaming -> Kafka IoT pipeline."""

import os
from pyspark.sql import SparkSession, functions as F

KAFKA_BROKER = "kafka:9092"
SOURCE_TOPIC = "iot-temp-raw"
TARGET_TOPIC = "iot-temp-enriched"
CHECKPOINT = "s3a://warehouse/checkpoints/iot-temp-enriched"


def main():
    secret_key = os.environ.get("RUSTFS_SECRET_KEY")
    if not secret_key:
        raise RuntimeError("RUSTFS_SECRET_KEY environment variable is required")

    spark = (
        SparkSession.builder
        .appName("iot-temp-kafka-enrichment")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.hadoop.fs.s3a.endpoint", "http://rustfs:9000")
        .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-1")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .config("spark.hadoop.fs.s3a.access.key", "dataops")
        .config("spark.hadoop.fs.s3a.secret.key", secret_key)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # The Kafka producer sends one CSV record per Kafka value, without the header.
    # from_csv() requires a DDL schema string (not a StructType instance).
    # Backticks protect the slash-containing column names.
    csv_schema = """
        id STRING,
        `room_id/id` STRING,
        noted_date STRING,
        temp STRING,
        `out/in` STRING
    """

    kafka_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKER)
        .option("subscribe", SOURCE_TOPIC)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 5000)
        .load()
    )

    decoded = kafka_stream.select(
        F.col("key").cast("string").alias("key"),
        F.col("value").cast("string").alias("raw_value"),
        "topic", "partition", "offset", "timestamp",
    )

    parsed = decoded.withColumn(
        "csv_record", F.from_csv(F.col("raw_value"), csv_schema)
    )

    enriched = (
        parsed.select("key", "topic", "partition", "offset", "timestamp", "csv_record.*")
        .withColumnRenamed("room_id/id", "room_id_id")
        .withColumnRenamed("out/in", "out_in")
        .withColumn("noted_date", F.to_timestamp("noted_date", "dd-MM-yyyy HH:mm"))
        .withColumn("event_year", F.year("noted_date"))
        .withColumn("event_month", F.month("noted_date"))
        .withColumn("event_day", F.dayofweek("noted_date"))
    )

    # The order of these fields matches the homework's expected Kafka CSV value.
    payload_fields = [
        F.col("key").alias("key"),
        F.col("topic"),
        F.col("partition"),
        F.col("offset"),
        F.date_format("timestamp", "yyyy-MM-dd HH:mm:ss.SSS").alias("timestamp"),
        F.col("id"),
        F.col("room_id_id"),
        F.date_format("noted_date", "yyyy-MM-dd HH:mm:ss").alias("noted_date"),
        F.col("temp"),
        F.col("out_in"),
        F.col("event_year"),
        F.col("event_month"),
        F.col("event_day"),
    ]

    kafka_output = enriched.select(
        F.col("key"),
        F.to_csv(F.struct(*payload_fields)).alias("value"),
    )

    query = (
        kafka_output.writeStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKER)
        .option("topic", TARGET_TOPIC)
        .option("checkpointLocation", CHECKPOINT)
        .trigger(processingTime="5 seconds")
        .start()
    )
    print(f"Streaming started: {SOURCE_TOPIC} -> {TARGET_TOPIC}")
    query.awaitTermination()


if __name__ == "__main__":
    main()
