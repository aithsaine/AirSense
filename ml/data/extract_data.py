
import os
import logging
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine, text

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)

logger = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parents[2]
OUTPUT_DIR = PROJECT_ROOT / "data" / "extracted"


def extract_data():
    """
    Extract already-processed AirSense data from PostgreSQL.
    """

    database_url = os.getenv("DATABASE_URL")

    if not database_url:
        raise ValueError(
            "DATABASE_URL environment variable is missing."
        )

    engine = create_engine(database_url)

    query = text("""
        SELECT
            id,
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
            datetime_utc,
            timestamp,
            status,
            created_at
        FROM airsense_processed_data
        ORDER BY datetime_utc, location_id, sensor_id
    """)

    try:
        logger.info("Starting data extraction from PostgreSQL...")

        df = pd.read_sql_query(query, engine)

        if df.empty:
            raise ValueError(
                "No data found in airsense_processed_data."
            )

        OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

        output_path = OUTPUT_DIR / "airsense_extracted.csv"

        df.to_csv(output_path, index=False)

        logger.info("Data extraction completed successfully.")
        logger.info("Rows extracted: %d", len(df))
        logger.info("Columns extracted: %d", len(df.columns))
        logger.info("Output file: %s", output_path)

        return str(output_path)

    except Exception:
        logger.exception("Data extraction failed.")
        raise

    finally:
        engine.dispose()


if __name__ == "__main__":
    extract_data()
