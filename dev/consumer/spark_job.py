import logging
from pyspark.sql import SparkSession
import os
from pyspark.sql.functions import (
    from_json, col, to_timestamp, when, lit, to_json, struct,
    explode, udf, window, avg, max as spark_max, min as spark_min, count
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, LongType, ArrayType
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")

KAFKA_BROKER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
TOPIC_RAW = "air_data"
TOPIC_PROCESSED = "processed_data"
TOPIC_METRICS = "metrics"
CHECKPOINT_BASE = "/tmp/spark-checkpoints/consumer1"

schema = StructType([
    StructField("location", StructType([
        StructField("id", LongType(), True),
        StructField("name", StringType(), True),
    ]), True),
    StructField("sensors", ArrayType(StructType([
        StructField("id", LongType(), True),
        StructField("name", StringType(), True),
        StructField("parameter", StructType([
            StructField("name", StringType(), True),
            StructField("displayName", StringType(), True),
            StructField("units", StringType(), True),
        ]), True),
        StructField("summary", StructType([
            StructField("min", DoubleType(), True),
            StructField("max", DoubleType(), True),
        ]), True),
    ])), True),
    StructField("latest", StringType(), True),
])


def process_batch(batch_df, batch_id, spark):
    if batch_df.rdd.isEmpty():
        return

    df_base = batch_df.select(
        col("location.id").alias("location_id"),
        col("location.name").alias("location_name"),
        col("sensors").alias("sensors_list"),
        col("latest").alias("latest_json"),
    )

    df_sensor_map = df_base.select(explode(col("sensors_list")).alias("s")) \
        .select(
            col("s.id").alias("sensor_id"),
            col("s.parameter.name").alias("parameter_name"),
            col("s.parameter.displayName").alias("parameter_display"),
            col("s.parameter.units").alias("units"),
            col("s.summary.min").alias("valid_min"),
            col("s.summary.max").alias("valid_max"),
        ).dropDuplicates(["sensor_id"])

    def parse_latest(json_str):
        import json
        if not json_str:
            return []
        try:
            data = json.loads(json_str)
            if not isinstance(data, list):
                return []
            return [
                (item.get("sensorsId"), item.get("value"),
                 (item.get("datetime") or {}).get("utc"))
                for item in data
            ]
        except Exception as e:
            logging.error(f"Erreur parsing latest: {e}")
            return []

    latest_schema = ArrayType(StructType([
        StructField("sensor_id", LongType(), True),
        StructField("value", DoubleType(), True),
        StructField("datetime_utc", StringType(), True),
    ]))
    parse_udf = udf(parse_latest, latest_schema)

    df_exploded = df_base.select(
        "location_id", "location_name",
        explode(parse_udf(col("latest_json"))).alias("m")
    ).select(
        "location_id", "location_name",
        col("m.sensor_id").alias("sensor_id"),
        col("m.value").alias("value"),
        col("m.datetime_utc").alias("datetime_utc"),
    )

    df_enriched = df_exploded.join(df_sensor_map, on="sensor_id", how="left")

    df_validated = df_enriched \
        .withColumn("timestamp", to_timestamp(col("datetime_utc"))) \
        .filter(col("value").isNotNull() & col("timestamp").isNotNull() & (col("value") >= 0)) \
        .withColumn(
            "validation_status",
            when(col("valid_min").isNull() | col("valid_max").isNull(), lit("NO_BOUNDS"))
            .when((col("value") < col("valid_min")) | (col("value") > col("valid_max")), lit("INVALID_RANGE"))
            .otherwise(lit("VALID"))
        ) \
        .withColumn(
            "status",
            when(col("validation_status") == "INVALID_RANGE", lit("INVALID_RANGE"))
            .when(col("value") >= col("valid_max"), lit("ANOMALY_HIGH"))
            .when(col("value") >= col("valid_max") * 0.9, lit("WARNING"))
            .otherwise(lit("NORMAL"))
        ) \
        .dropDuplicates(["sensor_id", "datetime_utc"])

    df_processed = df_validated.select(
        to_json(struct(
            "location_id", "location_name", "sensor_id",
            "parameter_name", "parameter_display", "units",
            "value", "valid_min", "valid_max",
            "validation_status", "datetime_utc", "timestamp", "status"
        )).alias("value")
    )

    df_processed.write.format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BROKER) \
        .option("topic", TOPIC_PROCESSED).save()

    logging.info(f"Batch {batch_id} : {df_validated.count()} mesures → {TOPIC_PROCESSED}")

    df_metrics = df_validated \
        .withWatermark("timestamp", "10 minutes") \
        .groupBy(
            window(col("timestamp"), "5 minutes"),
            "location_id", "location_name", "sensor_id",
            "parameter_name", "parameter_display", "units"
        ) \
        .agg(
            avg("value").alias("avg_value"),
            spark_max("value").alias("max_value"),
            spark_min("value").alias("min_value"),
            count("*").alias("nb_measures")
        ) \
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            "location_id", "location_name", "sensor_id",
            "parameter_name", "parameter_display", "units",
            "avg_value", "max_value", "min_value", "nb_measures"
        )

    df_metrics_json = df_metrics.select(
        to_json(struct(
            "window_start", "window_end",
            "location_id", "location_name", "sensor_id",
            "parameter_name", "parameter_display", "units",
            "avg_value", "max_value", "min_value", "nb_measures"
        )).alias("value")
    )

    if not df_metrics.rdd.isEmpty():
        df_metrics_json.write.format("kafka") \
            .option("kafka.bootstrap.servers", KAFKA_BROKER) \
            .option("topic", TOPIC_METRICS).save()
        logging.info(f"Batch {batch_id} : métriques → {TOPIC_METRICS}")


def main():
    spark = SparkSession.builder \
        .appName("AirSense-SparkJob") \
        .config("spark.jars.packages",
                "org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0") \
        .config("spark.sql.adaptive.enabled", "false") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    df_raw = spark.readStream.format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BROKER) \
        .option("subscribe", TOPIC_RAW) \
        .option("startingOffsets", "latest") \
        .option("failOnDataLoss", "false") \
        .load()

    df_parsed = df_raw.selectExpr("CAST(value AS STRING) as json_str") \
        .select(from_json(col("json_str"), schema).alias("d")) \
        .select("d.*")

    # ✅ TRIGGER : traite ce qui est disponible puis s'arrête
    query = df_parsed.writeStream \
        .foreachBatch(lambda df, bid: process_batch(df, bid, spark)) \
        .option("checkpointLocation", f"{CHECKPOINT_BASE}/main") \
        .trigger(availableNow=True) \
        .start()

    query.awaitTermination()
    logging.info("Spark job terminé (trigger availableNow).")
    spark.stop()
    return 0


if __name__ == "__main__":
    import sys
    sys.exit(main())