''' Прочитать события из Kafka и записать их в таблицу Bronze. '''

import os

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

TABLE = "lakehouse.bronze.olist_events"
HEADER = """
    schema_version INT, event_id STRING, order_id STRING, event_type STRING,
    event_time TIMESTAMP, synthetic_time BOOLEAN, source_file STRING
"""


def create_bronze_table(spark: SparkSession) -> None:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.bronze")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {TABLE} (
            record_id STRING NOT NULL,
            event_id STRING,
            schema_version INT,
            order_id STRING,
            event_type STRING,
            event_time TIMESTAMP,
            synthetic_time BOOLEAN,
            source_file STRING,
            ingested_at TIMESTAMP NOT NULL,
            kafka_topic STRING NOT NULL,
            kafka_partition INT NOT NULL,
            kafka_offset BIGINT NOT NULL,
            kafka_key BINARY,
            raw_value BINARY -- for debugging, not used in production
        )
        USING iceberg
        TBLPROPERTIES ('format-version' = '2', 'write.format.default' = 'parquet')
    """)


def decode_envelope(messages: DataFrame) -> DataFrame:
    decoded = messages.withColumn("event", F.from_json(F.col("value").cast("string"), HEADER))
    known_event = (
        (F.col("event.schema_version") == 1)
        & F.col("event.event_id").rlike("^[0-9a-f]{64}$")
        & F.col("event.event_time").isNotNull()
    )
    kafka_id = F.concat_ws(":", F.col("topic"), F.col("partition"), F.col("offset"))
    record_id = F.when(known_event, F.col("event.event_id")).otherwise(kafka_id)
    return decoded.select(
        record_id.alias("record_id"),
        "event.*",
        F.col("timestamp").alias("ingested_at"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("key").alias("kafka_key"),
        F.col("value").alias("raw_value"),
    )


def write_batch(batch: DataFrame, batch_id: int) -> None:
    first_delivery = Window.partitionBy("record_id").orderBy(
        "kafka_partition", "kafka_offset",
    )
    unique = (
        batch.withColumn("_row_number", F.row_number().over(first_delivery))
        .where(F.col("_row_number") == 1)
        .drop("_row_number")
    )
    unique.createOrReplaceTempView("incoming_olist_events")
    try:
        batch.sparkSession.sql(f"""
            MERGE INTO {TABLE} AS bronze
            USING incoming_olist_events AS incoming
            ON bronze.record_id = incoming.record_id
            WHEN NOT MATCHED THEN INSERT *
        """)
    finally:
        batch.sparkSession.catalog.dropTempView("incoming_olist_events")


def main() -> None:
    spark = SparkSession.builder.appName("olist-kafka-to-bronze").getOrCreate()
    create_bronze_table(spark)
    messages = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP_SERVERS"])
        .option("subscribe", os.environ["KAFKA_TOPIC"])
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 50_000)
        .load()
    )
    query = (
        decode_envelope(messages).writeStream
        .queryName("olist_kafka_to_bronze")
        .option("checkpointLocation", os.environ["BRONZE_CHECKPOINT"])
        .trigger(processingTime="10 seconds")
        .foreachBatch(write_batch)
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
