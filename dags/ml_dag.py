
from datetime import datetime

from airflow import DAG

from plugins.operators.mlflow_training_operator import (
    MLflowTrainingOperator
)


with DAG(
    dag_id="airsense_ml_pipeline",
    description="AirSense ML training orchestration",
    start_date=datetime(2026, 12, 24),
    schedule=None,
    catchup=False,
    tags=["AirSense", "MLflow", "MLOps"]
) as dag:

    train_xgboost = MLflowTrainingOperator(
        task_id="train_xgboost",
        model_name="XGBoost"
    )
