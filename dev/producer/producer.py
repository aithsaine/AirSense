import os
import json
import requests
import logging
import time
import sys

import psycopg2
from psycopg2.extras import execute_values
from dotenv import load_dotenv
from kafka import KafkaProducer

# Charge le fichier .env s'il existe (utile pour les tests locaux)
load_dotenv()

# --- CONFIGURATION ---
API_KEY = os.getenv("OPENAQ_API_KEY")
LOCATION_ID = 2178
BASE_URL = "https://api.openaq.org/v3"
HEADERS = {"X-API-Key": API_KEY}

# Valeurs par défaut pour Docker (Airflow), écrasables par variables d'environnement ou .env
KAFKA_TOPIC = "air_data"
KAFKA_BROKER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")

POSTGRES_CONFIG = {
    "host": os.getenv("POSTGRES_HOST", "postgres"),
    "port": int(os.getenv("POSTGRES_PORT", 5432)),
    "dbname": os.getenv("POSTGRES_DB", "airsense_db"),
    "user": os.getenv("POSTGRES_USER", "dataops"),
    "password": os.getenv("POSTGRES_PASSWORD", "dataops_password"),
}

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")

# Mémoire des dernières mesures envoyées : {sensor_id: datetime_utc}
last_sent = {}


def get_location_details(location_id):
    url = f"{BASE_URL}/locations/{location_id}"
    r = requests.get(url, headers=HEADERS, timeout=15)
    r.raise_for_status()
    results = r.json().get("results", [])
    return results[0] if results else None


def get_location_sensors(location_id):
    url = f"{BASE_URL}/locations/{location_id}/sensors"
    r = requests.get(url, headers=HEADERS, timeout=15)
    r.raise_for_status()
    return r.json().get("results", [])


def get_location_latest(location_id):
    url = f"{BASE_URL}/locations/{location_id}/latest"
    r = requests.get(url, headers=HEADERS, timeout=15)
    r.raise_for_status()
    return r.json().get("results", [])


def filter_new_measures(latest):
    """Ne garde que les mesures dont le datetime a changé depuis le dernier envoi."""
    new_measures = []
    for m in latest:
        sensor_id = m.get("sensorsId")
        dt = (m.get("datetime") or {}).get("utc")
        if last_sent.get(sensor_id) != dt:
            last_sent[sensor_id] = dt
            new_measures.append(m)
    return new_measures


def wait_for_postgres(config, max_retries=30, delay=2):
    """Attend que PostgreSQL soit prêt (utile au démarrage des conteneurs)."""
    for attempt in range(max_retries):
        try:
            conn = psycopg2.connect(**config)
            logging.info("PostgreSQL est prêt.")
            return conn
        except psycopg2.OperationalError:
            logging.info(f"PostgreSQL pas encore prêt ({attempt + 1}/{max_retries})...")
            time.sleep(delay)
    raise RuntimeError("PostgreSQL n'a pas démarré dans le délai imparti.")


def save_sensors_metadata(conn, location_id, location_name, sensors):
    """Insère ou met à jour les métadonnées des capteurs."""
    rows = []
    for s in sensors:
        param = s.get("parameter") or {}
        summary = s.get("summary") or {}
        rows.append((
            s.get("id"), s.get("name"),
            param.get("name"), param.get("displayName"), param.get("units"),
            summary.get("min"), summary.get("max"),
            location_id, location_name,
        ))

    if not rows:
        return

    with conn.cursor() as cur:
        execute_values(cur, """
            INSERT INTO sensors_reference (
                sensor_id, sensor_name, parameter_name, parameter_display,
                units, valid_min, valid_max, location_id, location_name, updated_at
            ) VALUES %s
            ON CONFLICT (sensor_id) DO UPDATE SET
                sensor_name = EXCLUDED.sensor_name,
                parameter_name = EXCLUDED.parameter_name,
                parameter_display = EXCLUDED.parameter_display,
                units = EXCLUDED.units,
                valid_min = EXCLUDED.valid_min,
                valid_max = EXCLUDED.valid_max,
                location_id = EXCLUDED.location_id,
                location_name = EXCLUDED.location_name,
                updated_at = NOW();
        """, rows, template="(%s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())")
    conn.commit()
    logging.info(f"{len(rows)} capteurs enregistrés dans sensors_reference.")


def main():
    # 1. Connexion à PostgreSQL
    try:
        conn = wait_for_postgres(POSTGRES_CONFIG)
    except Exception as e:
        logging.error(f"Impossible de se connecter à PostgreSQL : {e}")
        return 1

    # 2. Récupération des métadonnées de la station
    logging.info("Récupération des métadonnées...")
    loc = get_location_details(LOCATION_ID)
    if not loc:
        logging.error("Station introuvable. Arrêt.")
        conn.close()
        return 1

    # 3. Sauvegarde des capteurs
    sensors = get_location_sensors(LOCATION_ID)
    try:
        save_sensors_metadata(conn, LOCATION_ID, loc.get("name"), sensors)
    except Exception as e:
        logging.error(f"Erreur lors de la sauvegarde des métadonnées : {e}")
        conn.rollback()
        conn.close()
        return 1

    # 4. Collecte et envoi des mesures
    logging.info("Collecte des mesures...")
    try:
        # Initialisation du producteur Kafka (on le fait ici pour éviter les timeouts au démarrage)
        producer = KafkaProducer(
            bootstrap_servers=[KAFKA_BROKER],
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )

        latest = get_location_latest(LOCATION_ID)
        new_latest = filter_new_measures(latest)

        if not new_latest:
            logging.info("Aucune nouvelle mesure, rien à envoyer.")
        else:
            full_data = {"location": loc, "sensors": sensors, "latest": new_latest}
            producer.send(KAFKA_TOPIC, full_data)
            producer.flush()
            logging.info(f"{len(new_latest)} nouvelles mesures envoyées à '{KAFKA_TOPIC}'.")

        producer.close()

    except Exception as e:
        logging.error(f"Erreur lors de l'envoi à Kafka : {e}")
        conn.close()
        return 1

    finally:
        conn.close()

    return 0


if __name__ == "__main__":
    sys.exit(main())