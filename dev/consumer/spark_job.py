
import logging
import os
import json
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, to_timestamp, when, lit, to_json, struct,
    explode, udf, window, avg,
    max as spark_max, min as spark_min, count
)
from pyspark.sql.types import (
    StructType, StructField, StringType,
    DoubleType, LongType, ArrayType
)

# ============================================================
# CONFIGURATION
# ============================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)

logger = logging.getLogger("AirSense-Spark")

KAFKA_BROKER = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka:29092"
)

TOPIC_RAW = "air_data"
TOPIC_PROCESSED = "processed_data"
TOPIC_METRICS = "metrics"

CHECKPOINT_BASE = os.getenv(
    "SPARK_CHECKPOINT_DIR",
    "/opt/airflow/spark-checkpoints/consumer1"
)

# ============================================================
# SCHEMA DES DONNEES OPENAQ
# ============================================================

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

    # latest est supposé être une chaîne JSON
    StructField("latest", StringType(), True),
])


# ============================================================
# PARSING DES MESURES LATEST
# ============================================================

latest_schema = ArrayType(StructType([
    StructField("sensor_id", LongType(), True),
    StructField("value", DoubleType(), True),
    StructField("datetime_utc", StringType(), True),
]))


def parse_latest(json_str):
    if not json_str:
        return []

    try:
        data = json.loads(json_str)

        if not isinstance(data, list):
            return []

        results = []

        for item in data:
            if not isinstance(item, dict):
                continue

            datetime_data = item.get("datetime") or {}

            if not isinstance(datetime_data, dict):
                datetime_data = {}

            results.append((
                item.get("sensorsId"),
                item.get("value"),
                datetime_data.get("utc")
            ))

        return results

    except Exception:
        logger.exception("Erreur lors du parsing de latest")
        return []


parse_latest_udf = udf(parse_latest, latest_schema)


# ============================================================
# TRAITEMENT D'UN BATCH
# ============================================================

def process_batch(batch_df, batch_id, spark):

    logger.info(f"Début du traitement du batch {batch_id}")

    if batch_df.isEmpty():
        logger.info(f"Batch {batch_id} vide")
        return

    # --------------------------------------------------------
    # 1. EXTRACTION DES INFORMATIONS
    # --------------------------------------------------------

    df_base = batch_df.select(
        col("location.id").alias("location_id"),
        col("location.name").alias("location_name"),
        col("sensors").alias("sensors_list"),
        col("latest").alias("latest_json")
    )

    # --------------------------------------------------------
    # 2. EXTRACTION DES INFORMATIONS DES CAPTEURS
    # --------------------------------------------------------

    df_sensor_map = (
        df_base
        .select(
            "sensors_list"
        )
        .select(
            explode(col("sensors_list")).alias("s")
        )
        .select(
            col("s.id").alias("sensor_id"),
            col("s.parameter.name").alias("parameter_name"),
            col("s.parameter.displayName").alias("parameter_display"),
            col("s.parameter.units").alias("units"),
            col("s.summary.min").alias("valid_min"),
            col("s.summary.max").alias("valid_max")
        )
        .filter(col("sensor_id").isNotNull())
        .dropDuplicates(["sensor_id"])
    )

    # --------------------------------------------------------
    # 3. EXTRACTION DES MESURES
    # --------------------------------------------------------

    df_exploded = (
        df_base
        .select(
            "location_id",
            "location_name",
            explode(
                parse_latest_udf(col("latest_json"))
            ).alias("m")
        )
        .select(
            "location_id",
            "location_name",
            col("m.sensor_id").alias("sensor_id"),
            col("m.value").alias("value"),
            col("m.datetime_utc").alias("datetime_utc")
        )
    )

    # --------------------------------------------------------
    # 4. ENRICHISSEMENT
    # --------------------------------------------------------

    df_enriched = df_exploded.join(
        df_sensor_map,
        on="sensor_id",
        how="left"
    )

    # --------------------------------------------------------
    # 5. VALIDATION DES DONNEES
    # --------------------------------------------------------

    df_validated = (
        df_enriched

        .withColumn(
            "timestamp",
            to_timestamp(col("datetime_utc"))
        )

        .filter(
            col("sensor_id").isNotNull()
            & col("value").isNotNull()
            & col("timestamp").isNotNull()
            & (col("value") >= 0)
        )

        .withColumn(
            "validation_status",

            when(
                col("valid_min").isNull()
                | col("valid_max").isNull(),
                lit("NO_BOUNDS")
            )

            .when(
                (col("value") < col("valid_min"))
                | (col("value") > col("valid_max")),
                lit("INVALID_RANGE")
            )

            .otherwise(lit("VALID"))
        )

        .withColumn(
            "status",

            when(
                col("validation_status") == "INVALID_RANGE",
                lit("INVALID_RANGE")
            )

            .when(
                col("validation_status") == "NO_BOUNDS",
                lit("UNKNOWN")
            )

            .when(
                col("value") >= col("valid_max") * 0.9,
                lit("WARNING")
            )

            .otherwise(lit("NORMAL"))
        )

        .dropDuplicates([
            "sensor_id",
            "datetime_utc"
        ])
    )

    # --------------------------------------------------------
    # 6. PUBLICATION DES DONNEES TRAITEES
    # --------------------------------------------------------

    df_processed = df_validated.select(
        to_json(
            struct(
                "location_id",
                "location_name",
                "sensor_id",
                "parameter_name",
                "parameter_display",
                "units",
                "value",
                "valid_min",
                "valid_max",
                "validation_status",
                "datetime_utc",
                "timestamp",
                "status"
            )
        ).alias("value")
    )

    if not df_processed.isEmpty():

        (
            df_processed
            .write
            .format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BROKER)
            .option("topic", TOPIC_PROCESSED)
            .save()
        )

        logger.info(
            f"Batch {batch_id}: données publiées dans {TOPIC_PROCESSED}"
        )

    # --------------------------------------------------------
    # 7. CALCUL DES METRIQUES
    # --------------------------------------------------------

    df_metrics = (
        df_validated

        .groupBy(
            window(
                col("timestamp"),
                "5 minutes"
            ),

            "location_id",
            "location_name",
            "sensor_id",
            "parameter_name",
            "parameter_display",
            "units"
        )

        .agg(
            avg("value").alias("avg_value"),
            spark_max("value").alias("max_value"),
            spark_min("value").alias("min_value"),
            count("*").alias("nb_measures")
        )

        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            "location_id",
            "location_name",
            "sensor_id",
            "parameter_name",
            "parameter_display",
            "units",
            "avg_value",
            "max_value",
            "min_value",
            "nb_measures"
        )
    )

    # --------------------------------------------------------
    # 8. PUBLICATION DES METRIQUES
    # --------------------------------------------------------

    df_metrics_json = df_metrics.select(
        to_json(
            struct(
                "window_start",
                "window_end",
                "location_id",
                "location_name",
                "sensor_id",
                "parameter_name",
                "parameter_display",
                "units",
                "avg_value",
                "max_value",
                "min_value",
                "nb_measures"
            )
        ).alias("value")
    )

    if not df_metrics_json.isEmpty():

        (
            df_metrics_json
            .write
            .format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BROKER)
            .option("topic", TOPIC_METRICS)
            .save()
        )

        logger.info(
            f"Batch {batch_id}: métriques publiées dans {TOPIC_METRICS}"
        )

    logger.info(f"Batch {batch_id} terminé")


# ============================================================
# MAIN
# ============================================================

def main():

    logger.info("Démarrage du traitement AirSense Spark")

    spark = (
        SparkSession.builder
        .appName("AirSense-SparkJob")

        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.4"
        )

        .config(
            "spark.jars.repositories",
            "https://repo.maven.apache.org/maven2"
        )

        .config(
            "spark.sql.adaptive.enabled",
            "false"
        )

        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    # --------------------------------------------------------
    # LECTURE KAFKA
    # --------------------------------------------------------

    df_raw = (
        spark.readStream
        .format("kafka")

        .option(
            "kafka.bootstrap.servers",
            KAFKA_BROKER
        )

        .option(
            "subscribe",
            TOPIC_RAW
        )

        .option(
            "startingOffsets",
            "latest"
        )

        .option(
            "failOnDataLoss",
            "false"
        )

        .load()
    )

    # --------------------------------------------------------
    # PARSING JSON
    # --------------------------------------------------------

    df_parsed = (
        df_raw
        .selectExpr(
            "CAST(value AS STRING) AS json_str"
        )

        .select(
            from_json(
                col("json_str"),
                schema
            ).alias("d")
        )

        .filter(col("d").isNotNull())

        .select("d.*")
    )

    # --------------------------------------------------------
    # EXECUTION AVAILABLE NOW
    # --------------------------------------------------------

    query = (
        df_parsed
        .writeStream

        .foreachBatch(
            lambda df, bid: process_batch(
                df,
                bid,
                spark
            )
        )

        .option(
            "checkpointLocation",
            f"{CHECKPOINT_BASE}/main"
        )

        .trigger(
            availableNow=True
        )

        .start()
    )

    query.awaitTermination()

    logger.info(
        "Traitement Spark terminé avec succès"
    )

    spark.stop()

    return 0


if __name__ == "__main__":

    import sys

    try:
        sys.exit(main())

    except Exception:

        logger.exception(
            "Erreur fatale dans le traitement Spark"
        )

        sys.exit(1)
