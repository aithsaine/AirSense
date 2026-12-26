
import logging
import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json,
    col,
    to_timestamp,
    when,
    lit,
    to_json,
    struct,
    explode,
    window,
    avg,
    max as spark_max,
    min as spark_min,
    count
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    LongType,
    ArrayType
)


# ============================================================
# 1. CONFIGURATION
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

# Limiter le nombre de partitions et la charge de Spark
SHUFFLE_PARTITIONS = 8
KAFKA_WRITE_PARTITIONS = 4

# Limiter la quantité de données lues par micro-batch
MAX_OFFSETS_PER_TRIGGER = 1000


# ============================================================
# 2. SCHEMA DU MESSAGE OPENAQ
# ============================================================

raw_schema = StructType([

    StructField(
        "location",
        StructType([
            StructField("id", LongType(), True),
            StructField("name", StringType(), True)
        ]),
        True
    ),

    StructField(
        "sensors",
        ArrayType(
            StructType([

                StructField("id", LongType(), True),
                StructField("name", StringType(), True),

                StructField(
                    "parameter",
                    StructType([
                        StructField("name", StringType(), True),
                        StructField("displayName", StringType(), True),
                        StructField("units", StringType(), True)
                    ]),
                    True
                ),

                StructField(
                    "summary",
                    StructType([
                        StructField("min", DoubleType(), True),
                        StructField("max", DoubleType(), True)
                    ]),
                    True
                )

            ])
        ),
        True
    ),

    StructField("latest", StringType(), True)

])


# ============================================================
# 3. SCHEMA DU TABLEAU JSON latest
# ============================================================

# Exemple de latest :
#
# [
#   {
#     "datetime": {
#       "utc": "2026-12-25T05:00:00Z"
#     },
#     "value": 2.0,
#     "sensorsId": 3922,
#     "locationsId": 2180
#   }
# ]

latest_schema = ArrayType(
    StructType([

        StructField(
            "datetime",
            StructType([
                StructField("utc", StringType(), True)
            ]),
            True
        ),

        StructField("value", DoubleType(), True),

        StructField("sensorsId", LongType(), True),

        StructField("locationsId", LongType(), True)

    ])
)


# ============================================================
# 4. FONCTION D'ECRITURE KAFKA
# ============================================================

def publish_to_kafka(df, topic):

    logger.info(
        f"Publication des données dans Kafka : {topic}"
    )

    # Réduire les partitions avant l'écriture
    df_to_write = df.coalesce(KAFKA_WRITE_PARTITIONS)

    (
        df_to_write
        .write
        .format("kafka")
        .option(
            "kafka.bootstrap.servers",
            KAFKA_BROKER
        )
        .option(
            "topic",
            topic
        )
        .save()
    )

    logger.info(
        f"Publication terminée dans {topic}"
    )


# ============================================================
# 5. TRAITEMENT D'UN BATCH
# ============================================================

def process_batch(batch_df, batch_id, spark):

    logger.info(
        f"Début du traitement du batch {batch_id}"
    )

    if batch_df.isEmpty():

        logger.info(
            f"Batch {batch_id} vide"
        )

        return

    # --------------------------------------------------------
    # ETAPE 1 : EXTRACTION DES INFORMATIONS
    # --------------------------------------------------------

    df_base = batch_df.select(

        col("location.id").alias("location_id"),

        col("location.name").alias("location_name"),

        col("sensors").alias("sensors_list"),

        col("latest").alias("latest_json")

    )

    # --------------------------------------------------------
    # ETAPE 2 : EXTRACTION DES CAPTEURS
    # --------------------------------------------------------

    df_sensor_map = (

        df_base

        .select(
            explode(
                col("sensors_list")
            ).alias("s")
        )

        .select(

            col("s.id").alias("sensor_id"),

            col("s.parameter.name").alias(
                "parameter_name"
            ),

            col("s.parameter.displayName").alias(
                "parameter_display"
            ),

            col("s.parameter.units").alias(
                "units"
            ),

            col("s.summary.min").alias(
                "valid_min"
            ),

            col("s.summary.max").alias(
                "valid_max"
            )

        )

        .filter(
            col("sensor_id").isNotNull()
        )

        .dropDuplicates([
            "sensor_id"
        ])

    )

    # --------------------------------------------------------
    # ETAPE 3 : PARSING DES MESURES latest
    # --------------------------------------------------------

    df_latest = (

        df_base

        .withColumn(
            "measurements",
            from_json(
                col("latest_json"),
                latest_schema
            )
        )

        .select(

            "location_id",

            "location_name",

            explode(
                col("measurements")
            ).alias("m")

        )

        .select(

            "location_id",

            "location_name",

            col("m.sensorsId").alias(
                "sensor_id"
            ),

            col("m.value").alias(
                "value"
            ),

            col("m.datetime.utc").alias(
                "datetime_utc"
            )

        )

    )

    # --------------------------------------------------------
    # ETAPE 4 : ENRICHISSEMENT
    # --------------------------------------------------------

    df_enriched = (

        df_latest

        .join(
            df_sensor_map,
            on="sensor_id",
            how="left"
        )

    )

    # --------------------------------------------------------
    # ETAPE 5 : VALIDATION DES DONNEES
    # --------------------------------------------------------

    df_validated = (

        df_enriched

        # Conversion de la date
        .withColumn(
            "timestamp",
            to_timestamp(
                col("datetime_utc")
            )
        )

        # Filtrage des données incorrectes
        .filter(

            col("sensor_id").isNotNull()

            & col("value").isNotNull()

            & col("timestamp").isNotNull()

            & (col("value") >= 0)

        )

        # Validation des limites du capteur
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

            .otherwise(
                lit("VALID")
            )

        )

        # Détection des valeurs anormales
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

            .otherwise(
                lit("NORMAL")
            )

        )

        # Éliminer les doublons dans le batch
        .dropDuplicates([
            "sensor_id",
            "datetime_utc"
        ])

    )

    # --------------------------------------------------------
    # ETAPE 6 : PUBLICATION DES DONNEES TRAITEES
    # --------------------------------------------------------

    df_processed = (

        df_validated

        .select(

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

    )

    publish_to_kafka(
        df_processed,
        TOPIC_PROCESSED
    )

    logger.info(
        f"Batch {batch_id}: données traitées publiées"
    )

    # --------------------------------------------------------
    # ETAPE 7 : CALCUL DES METRIQUES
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

            avg("value").alias(
                "avg_value"
            ),

            spark_max("value").alias(
                "max_value"
            ),

            spark_min("value").alias(
                "min_value"
            ),

            count("*").alias(
                "nb_measures"
            )

        )

        .select(

            col("window.start").alias(
                "window_start"
            ),

            col("window.end").alias(
                "window_end"
            ),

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
    # ETAPE 8 : PUBLICATION DES METRIQUES
    # --------------------------------------------------------

    df_metrics_json = (

        df_metrics

        .select(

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

    )

    publish_to_kafka(
        df_metrics_json,
        TOPIC_METRICS
    )

    logger.info(
        f"Batch {batch_id}: métriques publiées"
    )

    logger.info(
        f"Batch {batch_id} terminé avec succès"
    )


# ============================================================
# 6. MAIN
# ============================================================

def main():

    logger.info(
        "Démarrage du traitement AirSense Spark"
    )

    # --------------------------------------------------------
    # CREATION DE LA SESSION SPARK
    # --------------------------------------------------------

    spark = (

        SparkSession.builder

        .appName(
            "AirSense-SparkJob"
        )

        # Connecteur Kafka compatible Spark 3.5.4
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.4"
        )

        .config(
            "spark.jars.repositories",
            "https://repo.maven.apache.org/maven2"
        )

        # Réduction de la charge Spark
        .config(
            "spark.sql.shuffle.partitions",
            str(SHUFFLE_PARTITIONS)
        )

        .config(
            "spark.default.parallelism",
            "4"
        )

        .config(
            "spark.sql.adaptive.enabled",
            "true"
        )

        .config(
            "spark.sql.adaptive.coalescePartitions.enabled",
            "true"
        )

        .getOrCreate()

    )

    spark.sparkContext.setLogLevel("WARN")

    logger.info(
        f"Kafka broker : {KAFKA_BROKER}"
    )

    logger.info(
        f"Shuffle partitions : {SHUFFLE_PARTITIONS}"
    )

    # --------------------------------------------------------
    # LECTURE DE KAFKA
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
            "earliest"
        )

        .option(
            "maxOffsetsPerTrigger",
            MAX_OFFSETS_PER_TRIGGER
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
                raw_schema
            ).alias("d")

        )

        .filter(
            col("d").isNotNull()
        )

        .select(
            "d.*"
        )

    )

    # --------------------------------------------------------
    # EXECUTION AVAILABLE NOW
    # --------------------------------------------------------

    checkpoint_path = (
        f"{CHECKPOINT_BASE}/main"
    )

    logger.info(
        f"Checkpoint : {checkpoint_path}"
    )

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
            checkpoint_path
        )

        .trigger(
            availableNow=True
        )

        .start()

    )

    # Attendre la fin du traitement
    query.awaitTermination()

    logger.info(
        "Traitement Spark terminé avec succès"
    )

    spark.stop()

    return 0


# ============================================================
# 7. EXECUTION
# ============================================================

if __name__ == "__main__":

    try:

        sys.exit(
            main()
        )

    except Exception:

        logger.exception(
            "Erreur fatale dans le traitement Spark"
        )

        sys.exit(1)
