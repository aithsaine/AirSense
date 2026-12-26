
import os
from pathlib import Path

# Project root
PROJECT_ROOT = Path(__file__).resolve().parents[2]

# MLflow
MLFLOW_TRACKING_URI = os.getenv(
    "MLFLOW_TRACKING_URI",
    "http://localhost:5000"
)

MLFLOW_EXPERIMENT_NAME = os.getenv(
    "MLFLOW_EXPERIMENT_NAME",
    "AirSense_H1_Forecasting_v3"
)

# Data
DATASET_PATH = PROJECT_ROOT / "datasets"  / "dataset.csv"

TARGET_COLUMN = "target"

# Feature Engineering
LAG_HOURS = [1, 2, 3, 6]
ROLLING_WINDOWS = [3, 6]

# Dataset Splitting
TRAIN_RATIO = 0.70
VALIDATION_RATIO = 0.15
TEST_RATIO = 0.15

# Reproducibility
RANDOM_STATE = 42
