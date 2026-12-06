import os
import json
import requests
import logging
import time

import psycopg2
from psycopg2.extras import execute_values
from dotenv import load_dotenv
from kafka import KafkaProducer

load_dotenv()

API_KEY = os.getenv("OPENAQ_API_KEY", "VOTRE_CLE_API_ICI")
POSTGRES_USER = os.getenv("POSTGRES_USER", "dataops")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "dataops_password")
POSTGRES_DB = os.getenv("POSTGRES_DB", "airsense_db")
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", 5431))
LOCATION_ID = 2178
BASE_URL = "https://api.openaq.org/v3"
HEADERS = {"X-API-Key": API_KEY}

KAFKA_TOPIC = "air_data"
KAFKA_BROKER = "localhost:9092"
POLL_INTERVAL = 5

POSTGRES_CONFIG = {
    "host": "localhost",
    "port": POSTGRES_PORT,
    "dbname": POSTGRES_DB,
    "user": POSTGRES_USER,
    "password": POSTGRES_PASSWORD,
}

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")

producer = KafkaProducer(
    bootstrap_servers=[KAFKA_BROKER],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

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
    try:
        conn = wait_for_postgres(POSTGRES_CONFIG)
    except Exception as e:
        logging.error(f"Impossible de se connecter à PostgreSQL : {e}")
        return

    logging.info("Récupération des métadonnées (une seule fois)...")
    loc = get_location_details(LOCATION_ID)
    if not loc:
        logging.error("Station introuvable. Arrêt.")
        conn.close()
        return

    sensors = get_location_sensors(LOCATION_ID)
    save_sensors_metadata(conn, LOCATION_ID, loc.get("name"), sensors)

    logging.info("Démarrage de la collecte des mesures...")
    try:
        while True:
            latest = get_location_latest(LOCATION_ID)
            new_latest = filter_new_measures(latest)

            if not new_latest:
                logging.info("Aucune nouvelle mesure, rien à envoyer.")
            else:
                full_data = {"location": loc, "sensors": sensors, "latest": new_latest}
                producer.send(KAFKA_TOPIC, full_data)
                producer.flush()
                logging.info(f"{len(new_latest)} nouvelles mesures envoyées à '{KAFKA_TOPIC}'.")

            time.sleep(POLL_INTERVAL)

    except KeyboardInterrupt:
        logging.info("Arrêt du producteur.")
    finally:
        conn.close()
        producer.close()


if __name__ == "__main__":
    main()