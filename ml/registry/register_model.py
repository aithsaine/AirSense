import logging
import argparse

import mlflow
from mlflow.tracking import MlflowClient

from ml.config.config import MLFLOW_TRACKING_URI


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)

logger = logging.getLogger(__name__)

MODEL_NAME = "AirSense_XGBoost"

# Seuil provisoire à adapter après comparaison des modèles
MIN_TEST_R2 = -19.0


def register_model(run_id):

    mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)

    client = MlflowClient(
        tracking_uri=MLFLOW_TRACKING_URI
    )

    logger.info("Checking evaluation results...")

    run = client.get_run(run_id)

    if run.info.status != "FINISHED":
        raise RuntimeError("Training run is not FINISHED")

    metrics = run.data.metrics

    if "test_R2" not in metrics:
        raise ValueError("test_R2 metric not found in MLflow")

    test_r2 = metrics["test_R2"]

    logger.info("Test R2: %.4f", test_r2)

    # Vérification de la qualité du modèle
    if test_r2 < MIN_TEST_R2:

        client.set_tag(
            run_id,
            "registration_status",
            "REJECTED"
        )

        logger.warning(
            "Model rejected. Test R2 %.4f < %.4f",
            test_r2,
            MIN_TEST_R2
        )

        return {
            "status": "REJECTED",
            "run_id": run_id,
            "test_R2": test_r2
        }

    # Enregistrement dans Model Registry
    model_uri = f"runs:/{run_id}/model"

    registered_model = mlflow.register_model(
        model_uri=model_uri,
        name=MODEL_NAME
    )

    client.set_tag(
        run_id,
        "registration_status",
        "REGISTERED"
    )

    logger.info(
        "Model registered: %s",
        registered_model.name
    )

    return {
        "status": "REGISTERED",
        "model_name": registered_model.name,
        "version": registered_model.version,
        "run_id": run_id,
        "test_R2": test_r2
    }


if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--run-id",
        required=True
    )

    args = parser.parse_args()

    result = register_model(args.run_id)

    logger.info("Registration result: %s", result)