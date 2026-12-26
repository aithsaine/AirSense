
import logging
from pathlib import Path

import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[2]

INPUT_FILE = (
    PROJECT_ROOT
    / "data"
    / "extracted"
    / "airsense_extracted.csv"
)

REQUIRED_COLUMNS = [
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
    "status",
]

NUMERIC_COLUMNS = [
    "location_id",
    "sensor_id",
    "value",
    "valid_min",
    "valid_max",
]

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)

logger = logging.getLogger(__name__)


def validate_data(input_path=INPUT_FILE):

    logger.info("Starting dataset validation...")

    if not Path(input_path).exists():
        raise FileNotFoundError(
            f"Dataset not found: {input_path}"
        )

    df = pd.read_csv(input_path)

    if df.empty:
        raise ValueError("Dataset is empty.")

    logger.info("Dataset loaded: %d rows", len(df))

    # 1. Check required columns
    missing_columns = [
        col for col in REQUIRED_COLUMNS
        if col not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Missing columns: {missing_columns}"
        )

    logger.info("Required columns check passed.")

    # 2. Check missing values
    missing_values = df[REQUIRED_COLUMNS].isnull().sum()

    logger.info(
        "Missing values:\n%s",
        missing_values[missing_values > 0].to_string()
        if (missing_values > 0).any()
        else "No missing values"
    )

    # 3. Check duplicates
    duplicate_columns = [
        "location_id",
        "sensor_id",
        "parameter_name",
        "datetime_utc",
    ]

    duplicates = df.duplicated(
        subset=duplicate_columns
    ).sum()

    logger.info("Duplicate measurements: %d", duplicates)

    # 4. Check numeric columns
    for column in NUMERIC_COLUMNS:
        df[column] = pd.to_numeric(
            df[column],
            errors="coerce"
        )

    invalid_numeric = df[NUMERIC_COLUMNS].isnull().sum()

    logger.info(
        "Invalid numeric values:\n%s",
        invalid_numeric[invalid_numeric > 0].to_string()
        if (invalid_numeric > 0).any()
        else "No invalid numeric values"
    )

    # 5. Check validation status
    invalid_status = (
        df["validation_status"]
        .astype(str)
        .str.upper()
        != "VALID"
    ).sum()

    logger.info(
        "Measurements not marked VALID: %d",
        invalid_status
    )

    # 6. Check dates
    dates = pd.to_datetime(
        df["datetime_utc"],
        errors="coerce",
        utc=True
    )

    invalid_dates = dates.isnull().sum()

    logger.info("Invalid dates: %d", invalid_dates)

    # Summary
    report = {
        "total_rows": len(df),
        "total_columns": len(df.columns),
        "missing_values": int(
            missing_values.sum()
        ),
        "duplicates": int(duplicates),
        "invalid_numeric": int(
            invalid_numeric.sum()
        ),
        "invalid_status": int(invalid_status),
        "invalid_dates": int(invalid_dates),
    }

    logger.info("Validation report: %s", report)

    # Fail only on structural or unusable data problems.
    if missing_columns:
        raise ValueError("Dataset schema validation failed.")

    if invalid_numeric.sum() > 0 or invalid_dates > 0:
        raise ValueError("Dataset contains invalid numeric values or dates.")

    logger.info("Dataset validation completed successfully.")

    return report


if __name__ == "__main__":
    validate_data()
