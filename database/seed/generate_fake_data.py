#!/usr/bin/env python3
"""
Génère des données factices pour la table `airsense_processed_data` (AirSense).

Reproduit exactement la logique de dev/consumer/spark_job.py :
  - validation_status : NO_BOUNDS | INVALID_RANGE | VALID
  - status            : INVALID_RANGE | ANOMALY_HIGH (value >= valid_max)
                        | WARNING (value >= 0.9 * valid_max) | NORMAL
  - value >= 0 ; unicité (sensor_id, datetime_utc) ; timestamp == datetime_utc

Sorties : airsense_processed_data_fake.csv et airsense_processed_data_fake.sql
Usage   : python generate_fake_data.py [--hours 72] [--seed 42] [--end 2026-12-16T23:00]
"""
import argparse, csv, math, random
from datetime import datetime, timedelta

LOCATIONS = {2178: "Station 2178", 2179: "Station 2179", 2180: "Station 2180",
             2181: "Station 2181", 2182: "Station 2182"}

# parameter: (display, units, base, valid_min, valid_max, pic_matin_soir, bruit)
PARAMS = {
    "pm25": ("PM2.5", "µg/m³", 18.0, 0.0, 80.0, 0.6, 3.0),
    "pm10": ("PM10",  "µg/m³", 32.0, 0.0, 150.0, 0.6, 5.0),
    "no2":  ("NO₂",   "µg/m³", 25.0, 0.0, 120.0, 0.9, 3.0),
    "o3":   ("O₃",    "µg/m³", 45.0, 0.0, 140.0, -0.5, 4.0),   # pic l'après-midi
    "so2":  ("SO₂",   "µg/m³", 6.0,  0.0, 40.0,  0.3, 1.0),
    "co":   ("CO",    "ppm",   0.6,  0.0, 4.0,   0.7, 0.08),
}
# facteur propre à chaque station (niveau de pollution)
LOC_FACTOR = {2178: 1.0, 2179: 1.25, 2180: 0.8, 2181: 1.5, 2182: 0.65}


def diurnal(hour, amp):
    """Deux pics trafic (8h, 19h) si amp>0 ; pic d'après-midi (15h) si amp<0."""
    if amp >= 0:
        return 1 + amp * (math.exp(-((hour - 8) ** 2) / 8) + 1.1 * math.exp(-((hour - 19) ** 2) / 10))
    return 1 + (-amp) * math.exp(-((hour - 15) ** 2) / 14) - 0.3


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--hours", type=int, default=72)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--end", default="2026-12-16T23:00")
    a = ap.parse_args()
    rnd = random.Random(a.seed)
    end = datetime.fromisoformat(a.end)
    start = end - timedelta(hours=a.hours - 1)

    cols = ["location_id", "location_name", "sensor_id", "parameter_name",
            "parameter_display", "units", "value", "valid_min", "valid_max",
            "validation_status", "datetime_utc", "timestamp", "status"]
    rows = []
    sensor_id = 5000
    for loc_id, loc_name in LOCATIONS.items():
        for pname, (disp, units, base, vmin, vmax, amp, noise) in PARAMS.items():
            sensor_id += 1
            level = base * LOC_FACTOR[loc_id] * rnd.uniform(0.9, 1.1)
            episode_left, episode_gain = 0, 1.0
            drift = 0.0
            for h in range(a.hours):
                t = start + timedelta(hours=h)
                drift = 0.95 * drift + rnd.gauss(0, noise * 0.5)        # dérive lente (AR1)
                # épisodes de pollution (multi-heures) -> WARNING / ANOMALY
                if episode_left == 0 and rnd.random() < 0.02:
                    episode_left = rnd.randint(3, 8)
                    episode_gain = rnd.uniform(2.0, 3.4)
                gain = 1.0
                if episode_left > 0:
                    gain, episode_left = episode_gain, episode_left - 1
                v = level * diurnal(t.hour, amp) * gain + drift + rnd.gauss(0, noise)
                r = rnd.random()
                if r < 0.015:                        # pic capteur aberrant (hors bornes)
                    v = vmax * rnd.uniform(1.05, 1.8)
                elif r < 0.025:                      # valeur pile à la borne max
                    v = vmax * rnd.uniform(1.0, 1.0)
                v = round(max(0.0, v), 2)            # le job Spark filtre value < 0
                if v < vmin or v > vmax:
                    vs = "INVALID_RANGE"
                else:
                    vs = "VALID"
                if vs == "INVALID_RANGE":
                    st = "INVALID_RANGE"
                elif v >= vmax:
                    st = "ANOMALY_HIGH"
                elif v >= vmax * 0.9:
                    st = "WARNING"
                else:
                    st = "NORMAL"
                ts = t.strftime("%Y-%m-%d %H:%M:%S")
                rows.append([loc_id, loc_name, sensor_id, pname, disp, units, v,
                             vmin, vmax, vs, ts, ts, st])

    csv_path, sql_path = "airsense_processed_data_fake.csv", "airsense_processed_data_fake.sql"
    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(cols)
        w.writerows(rows)

    def q(x):
        return "'" + str(x).replace("'", "''") + "'" if isinstance(x, str) else repr(x)

    with open(sql_path, "w", encoding="utf-8") as f:
        f.write("-- Données factices pour airsense_processed_data (%d lignes)\nBEGIN;\n" % len(rows))
        for i in range(0, len(rows), 500):
            f.write("INSERT INTO airsense_processed_data (%s) VALUES\n" % ", ".join(cols))
            f.write(",\n".join("(" + ", ".join(q(x) for x in r) + ")" for r in rows[i:i + 500]))
            f.write(";\n")
        f.write("COMMIT;\n")
    print(f"{len(rows)} lignes -> {csv_path}, {sql_path}")


if __name__ == "__main__":
    main()
