import logging
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, LongType
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
TOPIC_PROCESSED = "processed_data"
TOPIC_METRICS = "metrics"
STARTING_OFFSETS = os.getenv("STARTING_OFFSETS", "latest")

POSTGRES_URL = os.getenv("DB_URL", "jdbc:postgresql://localhost:5431/airsense_db")
POSTGRES_PROPERTIES = {
    "user": os.getenv("DB_USER", "dataops"),
    "password": os.getenv("DB_PASSWORD", "dataops_password"),
    "driver": "org.postgresql.Driver",
}

CHECKPOINT_BASE = "/tmp/spark-checkpoints/consumer-storage"

processed_schema = StructType([
    StructField("location_id", LongType(), True),
    StructField("location_name", StringType(), True),
    StructField("sensor_id", LongType(), True),
    StructField("parameter_name", StringType(), True),
    StructField("parameter_display", StringType(), True),
    StructField("units", StringType(), True),
    StructField("value", DoubleType(), True),
    StructField("valid_min", DoubleType(), True),
    StructField("valid_max", DoubleType(), True),
    StructField("validation_status", StringType(), True),
    StructField("datetime_utc", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("status", StringType(), True),
])

metrics_schema = StructType([
    StructField("window_start", StringType(), True),
    StructField("window_end", StringType(), True),
    StructField("location_id", LongType(), True),
    StructField("location_name", StringType(), True),
    StructField("sensor_id", LongType(), True),
    StructField("parameter_name", StringType(), True),
    StructField("parameter_display", StringType(), True),
    StructField("units", StringType(), True),
    StructField("avg_value", DoubleType(), True),
    StructField("max_value", DoubleType(), True),
    StructField("min_value", DoubleType(), True),
    StructField("nb_measures", LongType(), True),
])


def parse_messages(raw_df, schema):
    return (
        raw_df
        .select(from_json(col("json_str"), schema).alias("d"))
        .select("d.*")
    )


def write_batch(batch_df, batch_id):
    if batch_df.isEmpty():
        return

    for topic, schema, table, ts_cols, dedup_cols in [
        (TOPIC_PROCESSED, processed_schema, "airsense_processed_data",
         ["timestamp", "datetime_utc"], ["sensor_id", "datetime_utc"]),
        (TOPIC_METRICS, metrics_schema, "airsense_metrics",
         ["window_start", "window_end"], ["sensor_id", "window_start"]),
    ]:
        rows = parse_messages(batch_df.filter(col("topic") == topic), schema)

        if rows.isEmpty():
            continue

        # ✅ DÉDUPLICATION dans le batch
        rows = rows.dropDuplicates(dedup_cols)

        # Conversion des chaînes en TIMESTAMP
        for ts_col in ts_cols:
            rows = rows.withColumn(ts_col, to_timestamp(col(ts_col)))

        n = rows.count()
        rows.write.mode("append").jdbc(POSTGRES_URL, table, properties=POSTGRES_PROPERTIES)
        logging.info(f"Batch {batch_id} : {n} lignes → {table}")


def main():
    spark = SparkSession.builder \
        .appName("Consumer-Storage") \
        .config("spark.jars.packages",
                "org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0,"
                "org.postgresql:postgresql:42.6.0") \
        .config("spark.sql.adaptive.enabled", "false") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    df_raw = spark.readStream.format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BROKER) \
        .option("subscribe", f"{TOPIC_PROCESSED},{TOPIC_METRICS}") \
        .option("startingOffsets", STARTING_OFFSETS) \
        .option("failOnDataLoss", "false") \
        .load() \
        .selectExpr("topic", "CAST(value AS STRING) AS json_str")

    query = df_raw.writeStream \
        .foreachBatch(write_batch) \
        .outputMode("append") \
        .option("checkpointLocation", f"{CHECKPOINT_BASE}/main") \
        .start()

    logging.info("Consumer storage démarré.")
    query.awaitTermination()


if __name__ == "__main__":
    main()