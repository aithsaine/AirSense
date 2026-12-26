
import argparse
import logging
from pathlib import Path

import mlflow
import mlflow.sklearn
import numpy as np
import pandas as pd

from sklearn.metrics import (
    mean_absolute_error,
    mean_squared_error,
    r2_score
)

from ml.config.config import MLFLOW_TRACKING_URI


# --------------------------------------------------
# CONFIGURATION
# --------------------------------------------------

DATA_DIR = Path("data/prepared")
ARTIFACT_DIR = Path("data/artifacts")

TEST_FILE = DATA_DIR / "test.csv"

NUMERIC_FEATURES = [
    "lag_1",
    "lag_2",
    "lag_3",
    "lag_6",
    "rolling_mean_3",
    "rolling_mean_6"
]

CATEGORICAL_FEATURES = [
    "location_id",
    "sensor_id",
    "parameter_name",
    "units"
]

FEATURES = NUMERIC_FEATURES + CATEGORICAL_FEATURES
TARGET = "target"


# --------------------------------------------------
# LOGGING
# --------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)

logger = logging.getLogger(__name__)


# --------------------------------------------------
# METRICS
# --------------------------------------------------

def calculate_metrics(y_true, y_pred):

    return {
        "MAE": float(
            mean_absolute_error(y_true, y_pred)
        ),
        "RMSE": float(
            np.sqrt(mean_squared_error(y_true, y_pred))
        ),
        "R2": float(
            r2_score(y_true, y_pred)
        )
    }


# --------------------------------------------------
# LOAD TEST DATA
# --------------------------------------------------

def load_test_data():

    logger.info("Loading test dataset...")

    if not TEST_FILE.exists():
        raise FileNotFoundError(
            f"Test dataset not found: {TEST_FILE}"
        )

    df = pd.read_csv(TEST_FILE)

    required_columns = FEATURES + [TARGET]

    missing_columns = [
        col for col in required_columns
        if col not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Missing columns: {missing_columns}"
        )

    if df[required_columns].isnull().any().any():
        raise ValueError(
            "Test dataset contains missing values."
        )

    X_test = df[FEATURES]
    y_test = df[TARGET]

    logger.info("Test rows: %d", len(df))

    return X_test, y_test, df


# --------------------------------------------------
# EVALUATE MODEL
# --------------------------------------------------

def evaluate_model(run_id):

    logger.info("Starting model evaluation...")

    mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)

    client = mlflow.tracking.MlflowClient(
        tracking_uri=MLFLOW_TRACKING_URI
    )

    # 1. Vérifier le run MLflow
    run = client.get_run(run_id)

    if run.info.status != "FINISHED":
        raise RuntimeError(
            f"Training run is not FINISHED: {run.info.status}"
        )

    # 2. Charger les données de test
    X_test, y_test, df_test = load_test_data()

    # 3. Charger le modèle déjà entraîné
    model_uri = f"runs:/{run_id}/model"

    logger.info("Loading model from: %s", model_uri)

    model = mlflow.sklearn.load_model(model_uri)

    # 4. Effectuer les prédictions
    logger.info("Predicting test data...")

    y_pred = model.predict(X_test)

    # 5. Calculer les métriques globales
    test_metrics = calculate_metrics(
        y_test,
        y_pred
    )

    logger.info("Test metrics: %s", test_metrics)

    # 6. Enregistrer les métriques dans le run MLflow
    for metric_name, metric_value in test_metrics.items():

        client.log_metric(
            run_id,
            f"test_{metric_name}",
            metric_value
        )

    # 7. Calculer aussi les métriques par polluant
    logger.info("Calculating metrics by pollutant...")

    results = []

    for pollutant, indices in df_test.groupby(
        "parameter_name"
    ).groups.items():

        pollutant_metrics = calculate_metrics(
            y_test.loc[indices],
            pd.Series(y_pred, index=X_test.index).loc[indices]
        )

        logger.info(
            "%s metrics: %s",
            pollutant,
            pollutant_metrics
        )

        for metric_name, metric_value in pollutant_metrics.items():

            client.log_metric(
                run_id,
                f"test_{pollutant}_{metric_name}",
                metric_value
            )

        results.append({
            "parameter_name": pollutant,
            **pollutant_metrics
        })

    # 8. Sauvegarder les prédictions
    ARTIFACT_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    predictions = pd.DataFrame({
        "y_true": y_test.to_numpy(),
        "y_pred": y_pred,
        "error": y_test.to_numpy() - y_pred
    })

    predictions_path = (
        ARTIFACT_DIR / f"test_predictions_{run_id}.csv"
    )

    predictions.to_csv(
        predictions_path,
        index=False
    )

    client.log_artifact(
        run_id,
        str(predictions_path),
        artifact_path="evaluation"
    )

    # 9. Sauvegarder les métriques par polluant
    pollutant_metrics_path = (
        ARTIFACT_DIR / f"pollutant_metrics_{run_id}.csv"
    )

    pd.DataFrame(results).to_csv(
        pollutant_metrics_path,
        index=False
    )

    client.log_artifact(
        run_id,
        str(pollutant_metrics_path),
        artifact_path="evaluation"
    )

    # 10. Marquer l'évaluation comme terminée
    client.set_tag(
        run_id,
        "evaluation_status",
        "COMPLETED"
    )

    logger.info("Model evaluation completed successfully.")

    return {
        "run_id": run_id,
        "test_metrics": test_metrics,
        "pollutant_metrics": results
    }


# --------------------------------------------------
# STANDALONE EXECUTION
# --------------------------------------------------

if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--run-id",
        required=True,
        help="MLflow run ID of the trained model"
    )

    args = parser.parse_args()

    result = evaluate_model(args.run_id)

    logger.info("Evaluation result: %s", result)
