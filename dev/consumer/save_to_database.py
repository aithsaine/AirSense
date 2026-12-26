
import logging
import os
import sys

from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    to_timestamp
)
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

POSTGRES_USER = os.getenv(
    "DB_USER",
    os.getenv("POSTGRES_USER", "dataops")
)

POSTGRES_PASSWORD = os.getenv(
    "DB_PASSWORD",
    os.getenv("POSTGRES_PASSWORD", "dataops_password")
)

POSTGRES_DRIVER = "org.postgresql.Driver"

POSTGRES_PROPERTIES = {
    "user": POSTGRES_USER,
    "password": POSTGRES_PASSWORD,
    "driver": POSTGRES_DRIVER
}


# ============================================================
# CONFIGURATION SPARK
# ============================================================

SHUFFLE_PARTITIONS = int(
    os.getenv("SPARK_SHUFFLE_PARTITIONS", "8")
)

JDBC_PARTITIONS = int(
    os.getenv("JDBC_PARTITIONS", "4")
)

JDBC_BATCH_SIZE = int(
    os.getenv("JDBC_BATCH_SIZE", "500")
)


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

def parse_messages(raw_df, schema, topic_name):

    logger.info(
        f"Parsing JSON du topic {topic_name}"
    )

    parsed_df = (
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

    return parsed_df


# ============================================================
# SAUVEGARDE POSTGRESQL
# ============================================================

def save_to_postgres(
    df,
    table_name,
    dedup_columns,
    timestamp_columns
):

    cached_df = None

    try:

        logger.info(
            f"Préparation des données pour {table_name}"
        )

        # ----------------------------------------------------
        # 1. SUPPRESSION DES DOUBLONS
        # ----------------------------------------------------

        df = df.dropDuplicates(
            dedup_columns
        )

        # ----------------------------------------------------
        # 2. CONVERSION DES DATES
        # ----------------------------------------------------

        for timestamp_column in timestamp_columns:

            df = df.withColumn(
                timestamp_column,
                to_timestamp(
                    col(timestamp_column)
                )
            )

        # ----------------------------------------------------
        # 3. LIMITATION DES PARTITIONS JDBC
        # ----------------------------------------------------

        df = df.coalesce(
            JDBC_PARTITIONS
        )

        # ----------------------------------------------------
        # 4. CACHE
        # ----------------------------------------------------

        cached_df = df.persist(
            StorageLevel.MEMORY_AND_DISK
        )

        row_count = cached_df.count()

        logger.info(
            f"{row_count} lignes prêtes pour {table_name}"
        )

        if row_count == 0:

            logger.info(
                f"Aucune donnée à insérer dans {table_name}"
            )

            return

        # ----------------------------------------------------
        # 5. INSERTION POSTGRESQL
        # ----------------------------------------------------

        logger.info(
            f"Début insertion PostgreSQL : {table_name}"
        )

        (
            cached_df.write
            .format("jdbc")

            .option(
                "url",
                POSTGRES_URL
            )

            .option(
                "dbtable",
                table_name
            )

            .option(
                "user",
                POSTGRES_USER
            )

            .option(
                "password",
                POSTGRES_PASSWORD
            )

            .option(
                "driver",
                POSTGRES_DRIVER
            )

            .option(
                "batchsize",
                str(JDBC_BATCH_SIZE)
            )

            .option(
                "numPartitions",
                str(JDBC_PARTITIONS)
            )

            .option(
                "queryTimeout",
                "120"
            )

            .mode("append")

            .save()
        )

        logger.info(
            f"SUCCESS : {row_count} lignes insérées dans {table_name}"
        )

    except Exception:

        logger.exception(
            f"Échec de l'insertion dans {table_name}"
        )

        raise

    finally:

        if cached_df is not None:

            try:

                cached_df.unpersist(
                    blocking=False
                )

            except Exception:

                logger.warning(
                    "Impossible de libérer le cache Spark."
                )


# ============================================================
# MAIN
# ============================================================

def main():

    spark = None
    df_raw = None

    try:

        logger.info(
            "Démarrage du consumer de stockage AirSense"
        )

        logger.info(
            f"Connexion Kafka : {KAFKA_BROKER}"
        )

        logger.info(
            f"Connexion PostgreSQL : {POSTGRES_URL}"
        )

        logger.info(
            f"Offsets Kafka : {STARTING_OFFSETS}"
        )

        # ----------------------------------------------------
        # 1. CREATION SPARK SESSION
        # ----------------------------------------------------

        spark = (
            SparkSession.builder

            .appName(
                "AirSense-Consumer-Storage"
            )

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

            .config(
                "spark.sql.shuffle.partitions",
                str(SHUFFLE_PARTITIONS)
            )

            .config(
                "spark.default.parallelism",
                str(JDBC_PARTITIONS)
            )

            .getOrCreate()
        )

        spark.sparkContext.setLogLevel(
            "WARN"
        )

        # ----------------------------------------------------
        # 2. LECTURE KAFKA
        # ----------------------------------------------------

        logger.info(
            "Lecture des topics Kafka"
        )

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

            .persist(
                StorageLevel.MEMORY_AND_DISK
            )
        )

        # ----------------------------------------------------
        # 3. TRAITEMENT PROCESSED DATA
        # ----------------------------------------------------

        logger.info(
            f"Traitement du topic {TOPIC_PROCESSED}"
        )

        processed_raw = df_raw.filter(
            col("topic") == TOPIC_PROCESSED
        )

        processed_rows = parse_messages(
            processed_raw,
            processed_schema,
            TOPIC_PROCESSED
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

        # ----------------------------------------------------
        # 4. TRAITEMENT METRICS
        # ----------------------------------------------------

        logger.info(
            f"Traitement du topic {TOPIC_METRICS}"
        )

        metrics_raw = df_raw.filter(
            col("topic") == TOPIC_METRICS
        )

        metrics_rows = parse_messages(
            metrics_raw,
            metrics_schema,
            TOPIC_METRICS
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

        if df_raw is not None:

            try:
                df_raw.unpersist(blocking=False)
            except Exception:
                logger.warning(
                    "Impossible de libérer df_raw."
                )

        if spark is not None:

            try:
                spark.stop()
            except Exception:
                logger.warning(
                    "La session Spark est déjà arrêtée."
                )


# ============================================================
# EXECUTION
# ============================================================

if __name__ == "__main__":
    sys.exit(main())
