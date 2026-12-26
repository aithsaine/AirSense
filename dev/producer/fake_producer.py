
#!/usr/bin/env python3

import csv
import json
import os
import logging
from pathlib import Path
from collections import defaultdict
from kafka import KafkaProducer


# ============================================================
# CONFIGURATION
# ============================================================

KAFKA_BROKER = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "localhost:9092"
)

TOPIC = "air_data"


PROJECT_ROOT = Path(__file__).resolve().parents[2]

CSV_FILE = Path(
    os.getenv(
        "FAKE_DATASET_PATH",
        PROJECT_ROOT / "airsense_processed_data_fake.csv"
    )
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)

logger = logging.getLogger("FakeProducer")


# ============================================================
# PARAMETER METADATA
# ============================================================

PARAMETERS = {
    "pm25": {
        "name": "pm25",
        "units": "µg/m³",
        "displayName": "PM2.5"
    },
    "pm10": {
        "name": "pm10",
        "units": "µg/m³",
        "displayName": "PM10"
    },
    "no2": {
        "name": "no2",
        "units": "ppm",
        "displayName": "NO₂"
    },
    "nox": {
        "name": "nox",
        "units": "ppm",
        "displayName": "NOx"
    },
    "o3": {
        "name": "o3",
        "units": "ppm",
        "displayName": "O₃"
    },
    "so2": {
        "name": "so2",
        "units": "ppm",
        "displayName": "SO₂"
    },
    "co": {
        "name": "co",
        "units": "ppm",
        "displayName": "CO"
    }
}


# ============================================================
# READ CSV
# ============================================================

def read_csv():

    if not os.path.exists(CSV_FILE):
        raise FileNotFoundError(
            f"Fichier introuvable : {CSV_FILE}"
        )

    grouped = defaultdict(list)

    with open(
        CSV_FILE,
        "r",
        encoding="utf-8"
    ) as file:

        reader = csv.DictReader(file)

        for row in reader:

            key = (
                int(row["location_id"]),
                row["location_name"],
                row["datetime_utc"]
            )

            grouped[key].append(row)

    logger.info(
        "%d groupes station/heure chargés",
        len(grouped)
    )

    return grouped


# ============================================================
# BUILD OPENAQ-LIKE MESSAGE
# ============================================================

def build_message(location_id, location_name, timestamp, rows):

    sensors = []
    latest = []

    for row in rows:

        sensor_id = int(row["sensor_id"])

        parameter_name = row["parameter_name"]

        parameter = PARAMETERS.get(
            parameter_name
        )

        if parameter is None:
            logger.warning(
                "Paramètre inconnu : %s",
                parameter_name
            )
            continue

        valid_min = float(row["valid_min"])
        valid_max = float(row["valid_max"])
        value = float(row["value"])

        # Métadonnées du capteur
        sensor = {
            "id": sensor_id,

            "name": (
                f"{parameter_name} {parameter['units']}"
            ),

            "parameter": parameter,

            "summary": {
                "min": valid_min,
                "max": valid_max
            }
        }

        sensors.append(sensor)

        # Dernière mesure du capteur
        latest.append({
            "datetime": {
                "utc": timestamp
            },

            "value": value,

            "sensorsId": sensor_id,

            "locationsId": location_id
        })

    message = {

        "location": {
            "id": location_id,
            "name": location_name
        },

        "sensors": sensors,

        # IMPORTANT :
        # Spark attend actuellement latest comme StringType.
        # On sérialise donc le tableau JSON en chaîne.
        "latest": json.dumps(
            latest,
            ensure_ascii=False
        )
    }

    return message


# ============================================================
# KAFKA PRODUCER
# ============================================================

def main():

    producer = None

    try:

        logger.info(
            "Connexion Kafka : %s",
            KAFKA_BROKER
        )

        producer = KafkaProducer(

            bootstrap_servers=KAFKA_BROKER,

            value_serializer=lambda value: json.dumps(
                value,
                ensure_ascii=False
            ).encode("utf-8"),

            key_serializer=lambda key: str(
                key
            ).encode("utf-8"),

            acks="all",

            retries=5,

            max_in_flight_requests_per_connection=1
        )

        grouped = read_csv()

        sent = 0

        for key, rows in grouped.items():

            location_id, location_name, timestamp = key

            message = build_message(
                location_id,
                location_name,
                timestamp,
                rows
            )

            if not message["latest"]:
                continue

            producer.send(
                TOPIC,
                key=location_id,
                value=message
            )

            sent += 1

            if sent % 100 == 0:

                logger.info(
                    "%d messages envoyés",
                    sent
                )

        # Attendre la confirmation de Kafka
        producer.flush()

        logger.info(
            "SUCCESS : %d messages envoyés dans %s",
            sent,
            TOPIC
        )

    except Exception:

        logger.exception(
            "Erreur pendant l'envoi des données factices"
        )

        raise

    finally:

        if producer is not None:
            producer.close()


if __name__ == "__main__":
    main()
