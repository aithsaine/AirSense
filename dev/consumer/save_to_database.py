
import logging
import os
import sys

from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    LongType
)

# ============================================================
# LOGGING
# ============================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)

logger = logging.getLogger("AirSense-Storage")


# ============================================================
# CONFIGURATION KAFKA
# ============================================================

KAFKA_BROKER = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka:29092"
)

TOPIC_PROCESSED = "processed_data"
TOPIC_METRICS = "metrics"

STARTING_OFFSETS = os.getenv(
    "KAFKA_STARTING_OFFSETS",
    "earliest"
)


# ============================================================
# CONFIGURATION POSTGRESQL
# ============================================================

POSTGRES_URL = os.getenv(
    "DB_URL",
    "jdbc:postgresql://postgres:5432/airsense_db"
)

POSTGRES_PROPERTIES = {
    "user": os.getenv(
        "DB_USER",
        os.getenv("POSTGRES_USER", "dataops")
    ),

    "password": os.getenv(
        "DB_PASSWORD",
        os.getenv("POSTGRES_PASSWORD", "dataops_password")
    ),

    "driver": "org.postgresql.Driver"
}


# ============================================================
# SCHEMA : PROCESSED DATA
# ============================================================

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

    StructField("status", StringType(), True)
])


# ============================================================
# SCHEMA : METRICS
# ============================================================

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

    StructField("nb_measures", LongType(), True)
])


# ============================================================
# PARSING JSON
# ============================================================

def parse_messages(raw_df, schema):

    return (
        raw_df

        .select(
            from_json(
                col("json_str"),
                schema
            ).alias("data")
        )

        .filter(
            col("data").isNotNull()
        )

        .select("data.*")
    )


# ============================================================
# SAUVEGARDE POSTGRESQL
# ============================================================

def save_to_postgres(
    df,
    table_name,
    dedup_columns,
    timestamp_columns
):

    # Suppression des doublons dans le batch courant
    df = df.dropDuplicates(dedup_columns)

    # Conversion des dates
    for timestamp_column in timestamp_columns:

        df = df.withColumn(
            timestamp_column,
            to_timestamp(col(timestamp_column))
        )

    # Persistance pour éviter de recalculer le DataFrame
    df = df.persist(StorageLevel.MEMORY_AND_DISK)

    try:

        row_count = df.count()

        if row_count == 0:

            logger.info(
                f"Aucune donnée à insérer dans {table_name}"
            )

            return

        # Insertion PostgreSQL
        (
            df.write
            .format("jdbc")
            .option("url", POSTGRES_URL)
            .option("dbtable", table_name)
            .option("user", POSTGRES_PROPERTIES["user"])
            .option("password", POSTGRES_PROPERTIES["password"])
            .option("driver", POSTGRES_PROPERTIES["driver"])
            .option("batchsize", "1000")
            .mode("append")
            .save()
        )

        logger.info(
            f"{row_count} lignes insérées dans {table_name}"
        )

    finally:

        df.unpersist()


# ============================================================
# MAIN
# ============================================================

def main():

    spark = None

    try:

        logger.info("Démarrage du consumer de stockage AirSense")

        logger.info(
            f"Connexion Kafka : {KAFKA_BROKER}"
        )

        logger.info(
            f"Connexion PostgreSQL : {POSTGRES_URL}"
        )

        spark = (
            SparkSession.builder

            .appName("AirSense-Consumer-Storage")

            .config(
                "spark.jars.packages",
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.4,"
                "org.postgresql:postgresql:42.7.5"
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

        # ----------------------------------------------------
        # 1. LECTURE DES TOPICS KAFKA
        # ----------------------------------------------------

        logger.info("Lecture des topics Kafka")

        df_raw = (
            spark.read

            .format("kafka")

            .option(
                "kafka.bootstrap.servers",
                KAFKA_BROKER
            )

            .option(
                "subscribe",
                f"{TOPIC_PROCESSED},{TOPIC_METRICS}"
            )

            .option(
                "startingOffsets",
                STARTING_OFFSETS
            )

            .option(
                "endingOffsets",
                "latest"
            )

            .option(
                "failOnDataLoss",
                "false"
            )

            .load()

            .selectExpr(
                "topic",
                "CAST(value AS STRING) AS json_str"
            )

            .persist(StorageLevel.MEMORY_AND_DISK)
        )

        try:

            # ------------------------------------------------
            # 2. TRAITEMENT PROCESSED DATA
            # ------------------------------------------------

            logger.info(
                f"Traitement du topic {TOPIC_PROCESSED}"
            )

            processed_raw = df_raw.filter(
                col("topic") == TOPIC_PROCESSED
            )

            processed_rows = parse_messages(
                processed_raw,
                processed_schema
            )

            save_to_postgres(
                df=processed_rows,

                table_name="airsense_processed_data",

                dedup_columns=[
                    "sensor_id",
                    "datetime_utc"
                ],

                timestamp_columns=[
                    "timestamp",
                    "datetime_utc"
                ]
            )

            # ------------------------------------------------
            # 3. TRAITEMENT METRICS
            # ------------------------------------------------

            logger.info(
                f"Traitement du topic {TOPIC_METRICS}"
            )

            metrics_raw = df_raw.filter(
                col("topic") == TOPIC_METRICS
            )

            metrics_rows = parse_messages(
                metrics_raw,
                metrics_schema
            )

            save_to_postgres(
                df=metrics_rows,

                table_name="airsense_metrics",

                dedup_columns=[
                    "sensor_id",
                    "window_start"
                ],

                timestamp_columns=[
                    "window_start",
                    "window_end"
                ]
            )

        finally:

            df_raw.unpersist()

        logger.info(
            "Consumer de stockage terminé avec succès"
        )

        return 0

    except Exception:

        logger.exception(
            "Erreur pendant le consumer de stockage"
        )

        return 1

    finally:

        if spark is not None:
            spark.stop()


# ============================================================
# EXECUTION
# ============================================================

if __name__ == "__main__":
    sys.exit(main())
