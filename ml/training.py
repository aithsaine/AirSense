
import logging
import subprocess
from pathlib import Path

import mlflow
import mlflow.sklearn
import numpy as np
import pandas as pd

from xgboost import XGBRegressor

from sklearn.compose import ColumnTransformer
from sklearn.impute import SimpleImputer
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler

from sklearn.metrics import (
    mean_absolute_error,
    mean_squared_error,
    r2_score,
)

from ml.config.config import (
    MLFLOW_TRACKING_URI,
    MLFLOW_EXPERIMENT_NAME,
)


logger = logging.getLogger(__name__)


# ==================================================
# CONFIGURATION
# ==================================================

DATA_DIR = Path("data/prepared")
ARTIFACT_DIR = Path("data/artifacts")

TARGET_COLUMN = "target"

NUMERIC_FEATURES = [
    "lag_1",
    "lag_2",
    "lag_3",
    "lag_6",
    "rolling_mean_3",
    "rolling_mean_6",
]

CATEGORICAL_FEATURES = [
    "location_id",
    "sensor_id",
    "parameter_name",
    "units",
]

FEATURES = NUMERIC_FEATURES + CATEGORICAL_FEATURES


# ==================================================
# GIT INFORMATION
# ==================================================

def get_git_branch():

    try:
        result = subprocess.run(
            ["git", "branch", "--show-current"],
            capture_output=True,
            text=True,
            check=True,
        )

        return result.stdout.strip()

    except Exception:
        return "unknown"


# ==================================================
# LOAD DATA
# ==================================================

def load_datasets():

    train_path = DATA_DIR / "train.csv"
    validation_path = DATA_DIR / "validation.csv"

    if not train_path.exists():
        raise FileNotFoundError(train_path)

    if not validation_path.exists():
        raise FileNotFoundError(validation_path)

    train_df = pd.read_csv(train_path)
    validation_df = pd.read_csv(validation_path)

    logger.info("Train rows: %d", len(train_df))
    logger.info(
        "Validation rows: %d",
        len(validation_df),
    )

    required_columns = FEATURES + [TARGET_COLUMN]

    for name, df in [
        ("train", train_df),
        ("validation", validation_df),
    ]:

        missing = [
            col for col in required_columns
            if col not in df.columns
        ]

        if missing:
            raise ValueError(
                f"Missing columns in {name}: {missing}"
            )

        if df[required_columns].isna().any().any():
            raise ValueError(
                f"Missing values found in {name} dataset."
            )

    X_train = train_df[FEATURES].copy()
    y_train = train_df[TARGET_COLUMN].copy()

    X_validation = validation_df[FEATURES].copy()
    y_validation = validation_df[TARGET_COLUMN].copy()

    return (
        X_train,
        y_train,
        X_validation,
        y_validation,
    )


# ==================================================
# PREPROCESSING
# ==================================================

def build_preprocessor():

    numeric_pipeline = Pipeline(
        steps=[
            (
                "imputer",
                SimpleImputer(strategy="median"),
            ),
            (
                "scaler",
                StandardScaler(),
            ),
        ]
    )

    categorical_pipeline = Pipeline(
        steps=[
            (
                "imputer",
                SimpleImputer(strategy="most_frequent"),
            ),
            (
                "encoder",
                OneHotEncoder(
                    handle_unknown="ignore",
                    sparse_output=True,
                ),
            ),
        ]
    )

    preprocessor = ColumnTransformer(
        transformers=[
            (
                "numeric",
                numeric_pipeline,
                NUMERIC_FEATURES,
            ),
            (
                "categorical",
                categorical_pipeline,
                CATEGORICAL_FEATURES,
            ),
        ]
    )

    return preprocessor


# ==================================================
# METRICS
# ==================================================

def calculate_metrics(y_true, predictions):

    return {
        "MAE": float(
            mean_absolute_error(
                y_true,
                predictions,
            )
        ),

        "RMSE": float(
            np.sqrt(
                mean_squared_error(
                    y_true,
                    predictions,
                )
            )
        ),

        "R2": float(
            r2_score(
                y_true,
                predictions,
            )
        ),
    }


# ==================================================
# TRAINING + MLFLOW
# ==================================================

def run_experiment(
    model=None,
    model_name="XGBoost",
    params=None,
):

    logger.info(
        "Starting training experiment: %s",
        model_name,
    )

    # 1. Configure MLflow
    mlflow.set_tracking_uri(
        MLFLOW_TRACKING_URI
    )

    mlflow.set_experiment(
        MLFLOW_EXPERIMENT_NAME
    )

    # 2. Load datasets
    (
        X_train,
        y_train,
        X_validation,
        y_validation,
    ) = load_datasets()

    # 3. Default XGBoost model
    if model is None:

        default_params = {
            "n_estimators": 200,
            "max_depth": 5,
            "learning_rate": 0.05,
            "subsample": 0.8,
            "colsample_bytree": 0.8,
            "objective": "reg:squarederror",
            "random_state": 42,
            "n_jobs": -1,
        }

        if params:
            default_params.update(params)

        model = XGBRegressor(
            **default_params
        )

    # 4. Build complete pipeline
    preprocessor = build_preprocessor()

    pipeline = Pipeline(
        steps=[
            ("preprocessor", preprocessor),
            ("model", model),
        ]
    )

    # 5. Start MLflow run
    with mlflow.start_run(
        run_name=model_name
    ) as run:

        run_id = run.info.run_id

        branch = get_git_branch()

        mlflow.set_tags({
            "model_name": model_name,
            "git_branch": branch,
            "project": "AirSense",
            "task": "H1_forecasting",
        })

        # 6. Log parameters
        mlflow.log_params(
            model.get_params()
        )

        mlflow.log_param(
            "model_name",
            model_name,
        )

        mlflow.log_param(
            "git_branch",
            branch,
        )

        mlflow.log_param(
            "train_rows",
            len(X_train),
        )

        mlflow.log_param(
            "validation_rows",
            len(X_validation),
        )

        # 7. Train model
        logger.info("Fitting model...")

        pipeline.fit(
            X_train,
            y_train,
        )

        logger.info("Training completed.")

        # 8. Predict on train and validation
        train_predictions = pipeline.predict(
            X_train
        )

        validation_predictions = pipeline.predict(
            X_validation
        )

        # 9. Calculate metrics
        train_metrics = calculate_metrics(
            y_train,
            train_predictions,
        )

        validation_metrics = calculate_metrics(
            y_validation,
            validation_predictions,
        )

        # 10. Log metrics
        for name, value in train_metrics.items():

            mlflow.log_metric(
                f"train_{name}",
                value,
            )

        for name, value in validation_metrics.items():

            mlflow.log_metric(
                f"validation_{name}",
                value,
            )

        logger.info(
            "Train metrics: %s",
            train_metrics,
        )

        logger.info(
            "Validation metrics: %s",
            validation_metrics,
        )

        # 11. Save predictions artifact
        ARTIFACT_DIR.mkdir(
            parents=True,
            exist_ok=True,
        )

        predictions_df = pd.DataFrame({
            "actual": y_validation.to_numpy(),
            "predicted": validation_predictions,
        })

        predictions_path = (
            ARTIFACT_DIR
            / f"{model_name.lower()}_validation_predictions.csv"
        )

        predictions_df.to_csv(
            predictions_path,
            index=False,
        )

        mlflow.log_artifact(
            str(predictions_path),
            artifact_path="predictions",
        )

        # 12. Log trained model
        mlflow.sklearn.log_model(
            sk_model=pipeline,
            artifact_path="model",
        )

        logger.info(
            "Model logged to MLflow."
        )

        logger.info(
            "MLflow run ID: %s",
            run_id,
        )

        # 13. Return serializable information for Airflow
        return {
            "run_id": run_id,
            "model_name": model_name,
            "git_branch": branch,
            "train_metrics": train_metrics,
            "validation_metrics": validation_metrics,
        }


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

    result = run_experiment(
        model=None,
        model_name="XGBoost",
    )

    logger.info(
        "Experiment result: %s",
        result,
    )
