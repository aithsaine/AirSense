
#!/usr/bin/env python3
"""
Générateur de données factices AirSense.

Les stations, capteurs, paramètres et limites sont basés
sur les données visibles dans la table PostgreSQL.

Tables cible :
    airsense_processed_data

Colonnes :
    location_id, location_name, sensor_id, parameter_name,
    parameter_display, units, value, valid_min, valid_max,
    validation_status, datetime_utc, timestamp, status

Exemple :
    python generate_fake_data.py
    python generate_fake_data.py --hours 72 --seed 42
    python generate_fake_data.py --hours 168 --seed 42
    python generate_fake_data.py --hours 72 --end 2026-12-26T07:00:00
"""

import argparse
import csv
import math
import random

from datetime import datetime, timedelta, timezone


# ============================================================
# 1. STATIONS ET CAPTEURS
# ============================================================

# Données reprises de la capture pgAdmin.
# Format :
# (location_id, location_name, sensor_id, parameter_name,
#  parameter_display, units, base_value, valid_min, valid_max)

SENSORS = [

    # --------------------------------------------------------
    # EMMETSBURG, LLC
    # --------------------------------------------------------

    (
        2182, "Emmetsburg, LLC",
        3925, "o3", "O₃", "ppm",
        0.025, -0.004, 0.091
    ),

    (
        2182, "Emmetsburg, LLC",
        3924, "pm25", "PM2.5", "µg/m³",
        3.0, -4.0, 237.0
    ),

    # --------------------------------------------------------
    # DEL NORTE
    # --------------------------------------------------------

    (
        2178, "Del Norte",
        3918, "so2", "SO₂", "ppm",
        0.0001, 0.0, 0.010
    ),

    (
        2178, "Del Norte",
        3920, "pm25", "PM2.5", "µg/m³",
        2.0, -4.9, 169.9
    ),

    (
        2178, "Del Norte",
        4272103, "nox", "NOx", "ppm",
        0.0035, -0.007, 0.201
    ),

    (
        2178, "Del Norte",
        3917, "o3", "O₃", "ppm",
        0.040, 0.0, 0.109
    ),

    (
        2178, "Del Norte",
        25227, "co", "CO", "ppm",
        0.20, -0.1, 3.1
    ),

    (
        2178, "Del Norte",
        3916, "no2", "NO₂", "ppm",
        0.0025, 0.0, 0.134
    ),

    (
        2178, "Del Norte",
        3919, "pm10", "PM10", "µg/m³",
        4.0, -5.0, 987.0
    ),

    # --------------------------------------------------------
    # EMPORIA
    # --------------------------------------------------------

    (
        2181, "Emporia",
        3923, "o3", "O₃", "ppm",
        0.009, 0.0, 0.088
    ),

    # --------------------------------------------------------
    # DELAWARE
    # --------------------------------------------------------

    (
        2179, "Delaware",
        3921, "o3", "O₃", "ppm",
        0.018, -0.002, 0.094
    ),
]


# ============================================================
# 2. COLONNES DE LA TABLE
# ============================================================

COLUMNS = [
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
]


# ============================================================
# 3. VARIATION JOUR / NUIT
# ============================================================

def diurnal_variation(hour, parameter_name):

    """
    Simule les variations quotidiennes de pollution.

    - NO2, NOx, CO, PM2.5 et PM10 :
      activité plus importante pendant les heures de trafic.

    - O3 :
      concentration généralement plus importante
      pendant les heures ensoleillées.
    """

    traffic_peak = (
        math.exp(-((hour - 8) ** 2) / 12)
        + math.exp(-((hour - 19) ** 2) / 15)
    )

    afternoon_peak = math.exp(
        -((hour - 15) ** 2) / 20
    )

    if parameter_name == "o3":
        return 0.75 + 0.65 * afternoon_peak

    if parameter_name in ("no2", "nox", "co"):
        return 0.85 + 0.35 * traffic_peak

    if parameter_name in ("pm25", "pm10"):
        return 0.80 + 0.30 * traffic_peak

    if parameter_name == "so2":
        return 0.90 + 0.20 * traffic_peak

    return 1.0


# ============================================================
# 4. GÉNÉRATION D'UNE VALEUR
# ============================================================

def generate_value(
    base_value,
    valid_min,
    valid_max,
    hour,
    parameter_name,
    episode_state,
    rnd
):

    """
    Génère une mesure réaliste avec :

    - variation quotidienne ;
    - bruit aléatoire ;
    - épisodes de pollution ;
    - quelques valeurs anormales.
    """

    # Variation quotidienne
    daily_factor = diurnal_variation(
        hour,
        parameter_name
    )

    # Variation normale
    noise = rnd.gauss(
        0,
        max(base_value * 0.15, 0.00001)
    )

    # Épisode de pollution
    episode_gain = episode_state

    value = (
        base_value * daily_factor * episode_gain
        + noise
    )

    # Quelques anomalies hors limites
    probability = rnd.random()

    if probability < 0.012:

        # Valeur supérieure à valid_max
        value = valid_max * rnd.uniform(1.05, 1.40)

    elif probability < 0.022:

        # Valeur proche de la limite supérieure
        value = valid_max * rnd.uniform(0.90, 0.99)

    elif probability < 0.025:

        # Valeur inférieure à valid_min
        value = valid_min - abs(
            rnd.uniform(0.001, 0.02)
        )

    return round(value, 6)


# ============================================================
# 5. VALIDATION ET CLASSIFICATION
# ============================================================

def classify_value(value, valid_min, valid_max):

    """
    Reproduit la logique de validation du pipeline AirSense.

    validation_status :
        VALID
        INVALID_RANGE

    status :
        NORMAL
        WARNING
        ANOMALY_HIGH
        INVALID_RANGE
    """

    # Vérification des limites
    if value < valid_min or value > valid_max:

        return (
            "INVALID_RANGE",
            "INVALID_RANGE"
        )

    # Valeur égale à la limite maximale
    if value >= valid_max:

        return (
            "VALID",
            "ANOMALY_HIGH"
        )

    # Valeur proche de la limite maximale
    if value >= valid_max * 0.90:

        return (
            "VALID",
            "WARNING"
        )

    return (
        "VALID",
        "NORMAL"
    )


# ============================================================
# 6. GÉNÉRATION DES DONNÉES
# ============================================================

def generate_dataset(hours, seed, end):

    rnd = random.Random(seed)

    rows = []

    start = end - timedelta(
        hours=hours - 1
    )

    for sensor in SENSORS:

        (
            location_id,
            location_name,
            sensor_id,
            parameter_name,
            parameter_display,
            units,
            base_value,
            valid_min,
            valid_max
        ) = sensor

        # Gestion des épisodes de pollution
        episode_left = 0
        episode_gain = 1.0

        for h in range(hours):

            timestamp_dt = start + timedelta(
                hours=h
            )

            # Début d'un épisode de pollution
            if episode_left == 0 and rnd.random() < 0.025:

                episode_left = rnd.randint(2, 6)

                episode_gain = rnd.uniform(
                    1.5,
                    2.5
                )

            if episode_left > 0:

                current_gain = episode_gain
                episode_left -= 1

            else:

                current_gain = 1.0

            # Génération de la mesure
            value = generate_value(
                base_value=base_value,
                valid_min=valid_min,
                valid_max=valid_max,
                hour=timestamp_dt.hour,
                parameter_name=parameter_name,
                episode_state=current_gain,
                rnd=rnd
            )

            # Validation
            validation_status, status = classify_value(
                value,
                valid_min,
                valid_max
            )

            # Format identique pour les deux colonnes
            timestamp = timestamp_dt.strftime(
                "%Y-%m-%d %H:%M:%S"
            )

            row = [
                location_id,
                location_name,
                sensor_id,
                parameter_name,
                parameter_display,
                units,
                value,
                valid_min,
                valid_max,
                validation_status,
                timestamp,
                timestamp,
                status
            ]

            rows.append(row)

    return rows


# ============================================================
# 7. EXPORT CSV
# ============================================================

def export_csv(rows, path):

    with open(
        path,
        "w",
        newline="",
        encoding="utf-8"
    ) as file:

        writer = csv.writer(file)

        writer.writerow(COLUMNS)

        writer.writerows(rows)

    print(
        f"CSV créé : {path}"
    )


# ============================================================
# 8. EXPORT SQL
# ============================================================

def sql_value(value):

    if value is None:
        return "NULL"

    if isinstance(value, str):

        escaped = value.replace(
            "'",
            "''"
        )

        return f"'{escaped}'"

    return str(value)


def export_sql(rows, path, chunk_size=500):

    with open(
        path,
        "w",
        encoding="utf-8"
    ) as file:

        file.write(
            "-- Données factices AirSense\n"
        )

        file.write(
            f"-- Nombre de lignes : {len(rows)}\n\n"
        )

        file.write(
            "BEGIN;\n\n"
        )

        columns_sql = ", ".join(
            COLUMNS
        )

        for i in range(
            0,
            len(rows),
            chunk_size
        ):

            batch = rows[
                i:i + chunk_size
            ]

            file.write(
                f"INSERT INTO airsense_processed_data "
                f"({columns_sql}) VALUES\n"
            )

            values = []

            for row in batch:

                formatted = ", ".join(
                    sql_value(value)
                    for value in row
                )

                values.append(
                    f"({formatted})"
                )

            file.write(
                ",\n".join(values)
            )

            file.write(
                ";\n\n"
            )

        file.write(
            "COMMIT;\n"
        )

    print(
        f"SQL créé : {path}"
    )


# ============================================================
# 9. STATISTIQUES
# ============================================================

def print_statistics(rows):

    print("\n========== AIRSENSE DATASET ==========")

    print(
        f"Nombre total de mesures : {len(rows)}"
    )

    print(
        f"Nombre de capteurs : {len(SENSORS)}"
    )

    valid_count = sum(
        1 for row in rows
        if row[9] == "VALID"
    )

    invalid_count = len(rows) - valid_count

    print(
        f"Mesures valides : {valid_count}"
    )

    print(
        f"Mesures invalides : {invalid_count}"
    )

    statuses = {}

    for row in rows:

        status = row[12]

        statuses[status] = (
            statuses.get(status, 0) + 1
        )

    print("\nRépartition des statuts :")

    for status, count in statuses.items():

        print(
            f"  {status}: {count}"
        )

    print("=====================================\n")


# ============================================================
# 10. MAIN
# ============================================================

def main():

    parser = argparse.ArgumentParser(
        description="Générateur de données factices AirSense"
    )

    parser.add_argument(
        "--hours",
        type=int,
        default=72,
        help="Nombre d'heures à générer"
    )

    parser.add_argument(
        "--seed",
        type=int,
        default=42,
        help="Graine aléatoire"
    )

    parser.add_argument(
        "--end",
        type=str,
        default=None,
        help="Date finale ISO, exemple : 2026-12-26T07:00:00"
    )

    args = parser.parse_args()

    if args.hours <= 0:

        parser.error(
            "--hours doit être supérieur à zéro"
        )

    # Date finale
    if args.end:

        end = datetime.fromisoformat(
            args.end.replace("Z", "+00:00")
        )

        if end.tzinfo is not None:

            end = end.astimezone(
                timezone.utc
            ).replace(tzinfo=None)

    else:

        end = datetime.now(
            timezone.utc
        ).replace(
            minute=0,
            second=0,
            microsecond=0,
            tzinfo=None
        )

    # Génération
    rows = generate_dataset(
        hours=args.hours,
        seed=args.seed,
        end=end
    )

    # Export
    export_csv(
        rows,
        "airsense_processed_data_fake.csv"
    )

    export_sql(
        rows,
        "airsense_processed_data_fake.sql"
    )

    # Statistiques
    print_statistics(rows)


if __name__ == "__main__":

    main()
