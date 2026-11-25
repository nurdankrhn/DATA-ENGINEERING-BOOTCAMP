# Week 11 – Kafka + Spark Structured Streaming Homework

## Objective

Consume IoT temperature CSV records from Kafka (`iot-temp-raw`), parse and enrich each record with event-time columns using Spark Structured Streaming, and publish CSV-formatted results to Kafka (`iot-temp-enriched`).

**Environment:** Spark 4.1.3 / Scala 2.13, Kafka (Docker), RustFS (S3-compatible checkpoint storage).

## 1. Create Kafka topics

Commands run from the Kafka container (opened using `docker exec -it kafka bash`):

```bash
/opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 \
  --create \
  --topic iot-temp-raw \
  --partitions 5 \
  --replication-factor 1

/opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 \
  --create \
  --topic iot-temp-enriched \
  --partitions 5 \
  --replication-factor 1
```

To verify:

```bash
/opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic iot-temp-raw
/opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic iot-temp-enriched
```

Both topics were configured with **5 partitions** and **replication factor 1**.

![Kafka topics](screenShots/02-kafka-topics.png)

## 2. Produce raw IoT records

The original `IOT-temp.csv` dataset contains **97,606 IoT temperature records**. No smaller sample was prepared; the producer was configured to read the original CSV.

Producer command from the WSL `week11/homework` directory:

```bash
python dataframe_to_kafka.py \
  -i data/IOT-temp.csv \
  -t iot-temp-raw \
  -b localhost:9092 \
  -rst 0
```

The CSV producer sends one record per Kafka message. The Kafka value contains a comma-separated data row, without the header; its key is the row index.

**Execution note:** The producer was manually stopped with `Ctrl+C` during the test. Thus, the entire 97,606-row dataset was **not confirmed as published or processed**. The Kafka-to-Spark-to-Kafka pipeline was verified with the successfully transmitted records. The screenshot shows the producer in progress.

![Dataset](screenShots/03-iot-dataset.png)
![Kafka producer](screenShots/05-kafka-producer.png)

## 3. Spark Structured Streaming application

File: `iot_temp_kafka_stream.py`

The code reads Kafka `key` and `value` as strings while retaining source metadata (`topic`, `partition`, `offset`, `timestamp`). It uses `from_csv()` with a **DDL schema string**, renames slash-containing columns, parses `noted_date` using `dd-MM-yyyy HH:mm`, derives `event_year`, `event_month`, and `event_day` (`dayofweek()`: Sunday=1, Saturday=7), and publishes the ordered 13-field CSV as the Kafka value.

```python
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
```

**Checkpoint:** `s3a://warehouse/checkpoints/iot-temp-enriched`, stored in RustFS (`rustfs:9000`) to support recovery after application interruption. The screenshot below documents the checkpoint location in RustFS.

![Spark Structured Streaming checkpoint in RustFS](screenShots/07-chechpoint-in-rustfs.png)

## 4. Run the Spark application

The Spark container reads the script from its bind-mounted `/opt/examples` directory (`week11/spark/examples` on the host).

```bash
# From the week11 directory on the host:
cp homework/iot_temp_kafka_stream.py spark/examples/iot_temp_kafka_stream.py

docker exec -it spark bash
```

Inside the Spark container, the RustFS credential is provided through an environment variable rather than hard-coded into the application:

```bash
read -rsp "RustFS secret key: " RUSTFS_SECRET_KEY
echo
export RUSTFS_SECRET_KEY

HADOOP_VER=$(basename "$(find /opt/spark/jars -maxdepth 1 -name 'hadoop-client-api-*.jar' -print -quit)" | sed -E 's/^hadoop-client-api-(.*)\.jar$/\1/')

spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.3,org.apache.hadoop:hadoop-aws:${HADOOP_VER} \
  /opt/examples/iot_temp_kafka_stream.py
```

The Kafka connector artifact matches **Spark 4.1.3 and Scala 2.13**. The `hadoop-aws` artifact supports the S3A checkpoint filesystem. The broker `kafka:9092` is reachable from the Spark container on the shared Docker network.

![Spark streaming running – 1](screenShots/04-spark-streaming1.png)
![Spark streaming running – 2](screenShots/04-spark-streaming2.png)

## 5. Verify with Kafka Console Consumer

Run from the Kafka container in a separate terminal:

```bash
/opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 \
  --topic iot-temp-enriched \
  --from-beginning
```

The following are representative **actual messages visible in the console-consumer screenshot** (not synthetic expected values):

```text
1,iot-temp-raw,4,1502,2026-11-25 12:01:33.846,__export__.temp_log_196131_7bca51bc,Room Admin,2018-12-08 09:30:00,29,In,2018,12,7
7,iot-temp-raw,4,1503,2026-11-25 12:01:33.876,__export__.temp_log_196122_f8b80a9f,Room Admin,2018-12-08 09:28:00,29,In,2018,12,7
27,iot-temp-raw,4,1504,2026-11-25 12:01:34.033,__export__.temp_log_196076_93e253c7,Room Admin,2018-12-08 09:16:00,29,In,2018,12,7
```

Output field order:

`key,topic,partition,offset,timestamp,id,room_id_id,noted_date,temp,out_in,event_year,event_month,event_day`

The sample date `2018-12-08` was a Saturday, correctly producing `event_day=7`. Messages were received on the enriched topic with the expected CSV structure.

![Kafka enriched consumer output](screenShots/06-kafka-consumer.png)

### Verification scope

**Verified:** source-to-sink processing, Kafka metadata preservation, parsing and column-name sanitation, event-time extraction, and consumer output.

**Not asserted:** completion of every row from the 97,606-row source dataset, since the producer was manually stopped with `Ctrl+C`.
