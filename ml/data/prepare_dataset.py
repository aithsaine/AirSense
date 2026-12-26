
import logging
from pathlib import Path

import pandas as pd

from ml.config.config import (
    TRAIN_RATIO,
    VALIDATION_RATIO,
    TEST_RATIO,
)

logger = logging.getLogger(__name__)

# ==================================================
# CONFIGURATION
# ==================================================

INPUT_PATH = Path("data/extracted/airsense_extracted.csv")
OUTPUT_DIR = Path("data/prepared")

GROUP_COLUMNS = [
    "location_id",
    "sensor_id",
    "parameter_name",
]

LAG_HOURS = [1, 2, 3, 6]
ROLLING_WINDOWS = [3, 6]

TARGET_COLUMN = "target"


# ==================================================
# DATASET PREPARATION
# ==================================================

def prepare_data():

    logger.info("Starting dataset preparation...")

    # 1. Load data
    if not INPUT_PATH.exists():
        raise FileNotFoundError(
            f"Input file not found: {INPUT_PATH}"
        )

    df = pd.read_csv(INPUT_PATH)

    logger.info("Initial rows: %d", len(df))

    # 2. Validate required columns
    required_columns = (
        GROUP_COLUMNS
        + [
            "datetime_utc",
            "value",
            "validation_status",
        ]
    )

    missing_columns = [
        column
        for column in required_columns
        if column not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Missing columns: {missing_columns}"
        )

    # 3. Keep valid observations
    df = df[
        df["validation_status"] == "VALID"
    ].copy()

    logger.info(
        "Rows after validation filtering: %d",
        len(df),
    )

    # 4. Convert data types
    df["datetime_utc"] = pd.to_datetime(
        df["datetime_utc"],
        utc=True,
        errors="coerce",
    )

    df["value"] = pd.to_numeric(
        df["value"],
        errors="coerce",
    )

    if "created_at" in df.columns:
        df["created_at"] = pd.to_datetime(
            df["created_at"],
            utc=True,
            errors="coerce",
        )

    if "id" in df.columns:
        df["id"] = pd.to_numeric(
            df["id"],
            errors="coerce",
        )

    # 5. Remove invalid rows
    df = df.dropna(
        subset=GROUP_COLUMNS + [
            "datetime_utc",
            "value",
        ]
    ).copy()

    # 6. Check duplicate natural keys
    duplicate_keys = (
        GROUP_COLUMNS + ["datetime_utc"]
    )

    duplicate_mask = df.duplicated(
        subset=duplicate_keys,
        keep=False,
    )

    logger.warning(
        "Rows involved in duplicate keys: %d",
        duplicate_mask.sum(),
    )

    # 7. Resolve duplicate natural keys
    # Keep the latest ingestion.
    sort_columns = duplicate_keys.copy()

    if "created_at" in df.columns:
        sort_columns.append("created_at")

    if "id" in df.columns:
        sort_columns.append("id")

    df = df.sort_values(
        sort_columns,
        na_position="first",
    )

    df = df.drop_duplicates(
        subset=duplicate_keys,
        keep="last",
    ).copy()

    logger.info(
        "Rows after deduplication: %d",
        len(df),
    )

    # 8. Sort observations
    df = df.sort_values(
        GROUP_COLUMNS + ["datetime_utc"]
    ).reset_index(drop=True)

    # ==================================================
    # 9. EXACT-HOUR LAG FEATURES
    # ==================================================

    grouped = df.groupby(
        GROUP_COLUMNS,
        sort=False,
    )

    for lag in LAG_HOURS:

        previous_value = (
            grouped["value"].shift(lag)
        )

        previous_datetime = (
            grouped["datetime_utc"].shift(lag)
        )

        expected_datetime = (
            df["datetime_utc"]
            - pd.Timedelta(hours=lag)
        )

        df[f"lag_{lag}"] = (
            previous_value.where(
                previous_datetime == expected_datetime
            )
        )

    # ==================================================
    # 10. EXACT-HOUR ROLLING FEATURES
    # ==================================================

    for window in ROLLING_WINDOWS:

        exact_previous_values = []

        for lag in range(1, window + 1):

            previous_value = (
                grouped["value"].shift(lag)
            )

            previous_datetime = (
                grouped["datetime_utc"].shift(lag)
            )

            expected_datetime = (
                df["datetime_utc"]
                - pd.Timedelta(hours=lag)
            )

            exact_value = previous_value.where(
                previous_datetime == expected_datetime
            )

            exact_previous_values.append(
                exact_value.rename(f"hour_{lag}")
            )

        rolling_values = pd.concat(
            exact_previous_values,
            axis=1,
        )

        df[f"rolling_mean_{window}"] = (
            rolling_values.mean(
                axis=1,
                skipna=False,
            )
        )

    # ==================================================
    # 11. TARGET: VALUE AT H+1
    # ==================================================

    df["_target_datetime"] = (
        grouped["datetime_utc"].shift(-1)
    )

    next_value = (
        grouped["value"].shift(-1)
    )

    expected_target_datetime = (
        df["datetime_utc"]
        + pd.Timedelta(hours=1)
    )

    df[TARGET_COLUMN] = next_value.where(
        df["_target_datetime"]
        == expected_target_datetime
    )

    # ==================================================
    # 12. REMOVE MISSING FEATURES
    # ==================================================

    feature_columns = (
        [f"lag_{lag}" for lag in LAG_HOURS]
        + [
            f"rolling_mean_{window}"
            for window in ROLLING_WINDOWS
        ]
    )

    before_drop = len(df)

    df = df.dropna(
        subset=feature_columns
        + [
            TARGET_COLUMN,
            "_target_datetime",
        ]
    ).copy()

    logger.info(
        "Rows removed due to missing temporal features/target: %d",
        before_drop - len(df),
    )

    if df.empty:
        raise ValueError(
            "No rows remain after temporal feature creation."
        )

    # ==================================================
    # 13. VALIDATE SPLIT RATIOS
    # ==================================================

    if abs(
        TRAIN_RATIO
        + VALIDATION_RATIO
        + TEST_RATIO
        - 1.0
    ) > 1e-9:

        raise ValueError(
            "Train, validation and test ratios must sum to 1."
        )

    if min(
        TRAIN_RATIO,
        VALIDATION_RATIO,
        TEST_RATIO,
    ) <= 0:

        raise ValueError(
            "All split ratios must be positive."
        )

    # ==================================================
    # 14. CHRONOLOGICAL SPLIT
    # ==================================================

    unique_dates = pd.DatetimeIndex(
        df["datetime_utc"]
        .drop_duplicates()
        .sort_values()
    )

    total_dates = len(unique_dates)

    if total_dates < 3:
        raise ValueError(
            "Not enough unique timestamps for splitting."
        )

    train_end = int(
        total_dates * TRAIN_RATIO
    )

    validation_end = int(
        total_dates
        * (TRAIN_RATIO + VALIDATION_RATIO)
    )

    if (
        train_end <= 0
        or validation_end <= train_end
        or validation_end >= total_dates
    ):
        raise ValueError(
            "Invalid chronological split boundaries."
        )

    train_cutoff = unique_dates[train_end]

    validation_cutoff = unique_dates[
        validation_end
    ]

    # ==================================================
    # 15. CREATE TRAIN / VALIDATION / TEST
    # ==================================================

    train_df = df[
        (df["datetime_utc"] < train_cutoff)
        & (df["_target_datetime"] < train_cutoff)
    ].copy()

    validation_df = df[
        (df["datetime_utc"] >= train_cutoff)
        & (df["datetime_utc"] < validation_cutoff)
        & (df["_target_datetime"] < validation_cutoff)
    ].copy()

    test_df = df[
        df["datetime_utc"] >= validation_cutoff
    ].copy()

    datasets = {
        "train": train_df,
        "validation": validation_df,
        "test": test_df,
    }

    # ==================================================
    # 16. SAVE DATASETS
    # ==================================================

    OUTPUT_DIR.mkdir(
        parents=True,
        exist_ok=True,
    )

    for name, dataset in datasets.items():

        dataset = dataset.drop(
            columns=["_target_datetime"]
        )

        if dataset.empty:
            raise ValueError(
                f"{name} dataset is empty."
            )

        output_path = (
            OUTPUT_DIR / f"{name}.csv"
        )

        dataset.to_csv(
            output_path,
            index=False,
        )

        logger.info(
            "%s rows: %d",
            name.upper(),
            len(dataset),
        )

        logger.info(
            "%s period: %s -> %s",
            name.upper(),
            dataset["datetime_utc"].min(),
            dataset["datetime_utc"].max(),
        )

        datasets[name] = dataset

    logger.info(
        "Dataset preparation completed successfully."
    )

    return datasets


# ==================================================
# STANDALONE EXECUTION
# ==================================================

if __name__ == "__main__":

    logging.basicConfig(
        level=logging.INFO,
        format=(
            "%(asctime)s [%(levelname)s] %(message)s"
        ),
    )

    prepare_data()
