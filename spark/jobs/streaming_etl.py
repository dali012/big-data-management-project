import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    date_format,
    from_json,
    to_timestamp,
    window,
)
from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
)


EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), True),
        StructField("timestamp", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("session_id", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("category", StringType(), True),
        StructField("device_type", StringType(), True),
        StructField("price", DoubleType(), True),
        StructField("referrer", StringType(), True),
    ]
)


def main() -> None:
    kafka_bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
    kafka_topic = os.getenv("KAFKA_TOPIC", "user_events")
    hdfs_uri = os.getenv("HDFS_URI", "hdfs://namenode:9000")

    spark = (
        SparkSession.builder.appName("realtime-intelligent-recommendation-streaming-etl")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap)
        .option("subscribe", kafka_topic)
        .option("startingOffsets", "latest")
        .load()
    )

    parsed_events = (
        raw_stream.selectExpr("CAST(value AS STRING) AS json_value")
        .select(from_json(col("json_value"), EVENT_SCHEMA).alias("event"))
        .select("event.*")
        .withColumn("event_time", to_timestamp(col("timestamp")))
        .filter(col("user_id").isNotNull())
        .filter(col("product_id").isNotNull())
        .filter(col("event_type").isNotNull())
        .withColumn("event_date", date_format(col("event_time"), "yyyy-MM-dd"))
    )

    curated_query = (
        parsed_events.writeStream.outputMode("append")
        .format("parquet")
        .option("path", f"{hdfs_uri}/data/curated/events")
        .option("checkpointLocation", f"{hdfs_uri}/checkpoints/streaming/curated_events")
        .partitionBy("event_date")
        .start()
    )

    realtime_counts = (
        parsed_events.withWatermark("event_time", "2 minutes")
        .groupBy(window(col("event_time"), "1 minute"), col("event_type"))
        .count()
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("event_type"),
            col("count"),
        )
    )

    metrics_query = (
        realtime_counts.writeStream.outputMode("append")
        .format("parquet")
        .option("path", f"{hdfs_uri}/data/analytics/realtime_event_counts")
        .option(
            "checkpointLocation",
            f"{hdfs_uri}/checkpoints/streaming/realtime_event_counts",
        )
        .start()
    )

    spark.streams.awaitAnyTermination()

    curated_query.stop()
    metrics_query.stop()


if __name__ == "__main__":
    main()
