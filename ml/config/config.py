
from pathlib import Path
import os

# Racine du projet
ROOT_DIR = Path(__file__).resolve().parents[2]

# Dataset
DATASET_PATH = ROOT_DIR / "datasets" / "dataset.csv"

# MLflow
MLFLOW_TRACKING_URI = os.getenv(
    "MLFLOW_TRACKING_URI",
    "http://localhost:5000"
)

MLFLOW_EXPERIMENT_NAME = "AirSense_H1_Forecasting_v2"
# Target
TARGET_COLUMN = "target"

# Variables temporelles
LAG_HOURS = [1, 2, 3, 6]

ROLLING_WINDOWS = [3, 6]

# Découpage chronologique
TRAIN_RATIO = 0.70
VALIDATION_RATIO = 0.15
TEST_RATIO = 0.15

RANDOM_STATE = 42
