
import logging

import mlflow
from mlflow.tracking import MlflowClient


logger = logging.getLogger(__name__)

MLFLOW_TRACKING_URI = "http://localhost:5000"

MODEL_NAME = "AirSense_XGBoost"
MODEL_VERSION = "1"

MODEL_URI = f"models:/{MODEL_NAME}/{MODEL_VERSION}"


def load_production_model():

    mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)

    client = MlflowClient(
        tracking_uri=MLFLOW_TRACKING_URI
    )

    logger.info("Loading model from MLflow...")
    logger.info("Model URI: %s", MODEL_URI)

    version_info = client.get_model_version(
        name=MODEL_NAME,
        version=MODEL_VERSION
    )

    model = mlflow.pyfunc.load_model(MODEL_URI)

    metadata = {
        "model_name": MODEL_NAME,
        "model_version": str(version_info.version),
        "run_id": version_info.run_id,
        "model_uri": MODEL_URI
    }

    logger.info("Model loaded successfully: %s", metadata)

    return model, metadata
