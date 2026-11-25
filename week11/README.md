# Week 11 – Data Modeling & Spark Structured Streaming

This week focused on **data modeling** for operational and analytical systems, along with hands-on **Kafka + Spark Structured Streaming** integration.

## Topics Covered

### Data Modeling

- Review data models, entities, attributes, relationships, and business requirements (BRD).
- Explore database normalization (1NF, 2NF, 3NF) and relationship cardinality (1:1, 1:N, N:M).
- Compare transactional (OLTP) and analytical (DWH/OLAP) modeling.
- Study dimensional modeling, fact and dimension tables, grain, and Star/Snowflake schemas.
- Introduce Slowly Changing Dimensions (SCD Type 1/2/3), surrogate keys, and Cassandra's query-driven modeling.
- Model a **Sales Data Management System** from business requirements through conceptual, logical, and physical design.
- Create the OLTP tables and populate them with sample records. **DWH modeling and ETL were deferred to a later session.**

### Kafka & Spark Structured Streaming

- Read Kafka messages with Spark Structured Streaming and decode binary `key`/`value` columns.
- Parse CSV records, sanitize column names, and derive event-time attributes.
- Write the transformed stream to a second Kafka topic and verify it using a console consumer.
- Use a RustFS (S3-compatible) checkpoint location for streaming recovery.
- Review micro-batch execution and `foreachBatch` for writing to multiple sinks.

## Homework – Kafka to Kafka IoT Streaming Pipeline

Process the **IOT-temp.csv dataset (97,606 source records)** with this pipeline:

```text
IOT-temp.csv → Kafka (iot-temp-raw) → Spark Structured Streaming
             → Kafka (iot-temp-enriched) → Kafka Console Consumer
                                    ↘ RustFS (checkpoint)
```

The application extracts Kafka metadata, parses the original IoT fields, converts `noted_date` to a timestamp, and adds `event_year`, `event_month`, and `event_day`. Both Kafka topics use **5 partitions** and a **replication factor of 1**.

The end-to-end flow was verified using actual enriched messages. The producer was stopped manually during testing, so processing of all 97,606 source records was **not** verified.

**Full commands, application source, and consumer output:** [Homework solution](homework/streaming_kafka_homework_solution.md)

## Project Structure

```text
week11/
├── data_modeling/       # OLTP modeling work
├── spark_streaming/     # Streaming lesson materials
├── spark/examples/      # Scripts mounted into the Spark container
├── docker-compose.yaml  # Spark, Kafka, RustFS and supporting services
└── homework/
    ├── data/                               # IoT dataset
    ├── dataframe_to_kafka.py               # Kafka producer
    ├── iot_temp_kafka_stream.py            # Spark Structured Streaming app
    ├── streaming_kafka_homework_solution.md
    └── screenShots/                        # Execution evidence
```

## Screenshots

- [Docker environment](homework/screenShots/01-docker-environment.png)
- [Kafka topics](homework/screenShots/02-kafka-topics.png)
- [IoT dataset](homework/screenShots/03-iot-dataset.png)
- [Spark Streaming – startup](homework/screenShots/04-spark-streaming1.png)
- [Spark Streaming – processing](homework/screenShots/04-spark-streaming2.png)
- [Kafka producer](homework/screenShots/05-kafka-producer.png)
- [Enriched Kafka consumer output](homework/screenShots/06-kafka-consumer.png)
- [Checkpoint stored in RustFS](homework/screenShots/07-chechpoint-in-rustfs.png)
