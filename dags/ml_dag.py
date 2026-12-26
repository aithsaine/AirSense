
from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.bash import BashOperator


# =====================================================
# CONFIGURATION
# =====================================================

PROJECT_DIR = "/opt/airflow"

COMMON_ENV = {
    "PYTHONPATH": "/opt/airflow",
    "MLFLOW_TRACKING_URI": "http://mlflow:5000",
}


default_args = {
    "owner": "airsense",
    "depends_on_past": False,
    "retries": 0,
}


# =====================================================
# COMMON COMMANDS
# =====================================================

SETUP_COMMAND = """
cd /opt/airflow

export PYTHONPATH="/opt/airflow:${PYTHONPATH:-}"
export MLFLOW_TRACKING_URI="http://mlflow:5000"

export DATABASE_URL="postgresql+psycopg2://${POSTGRES_USER}:${POSTGRES_PASSWORD}@${POSTGRES_HOST:-postgres}:${POSTGRES_PORT:-5432}/${POSTGRES_DB:-airsense_db}"
"""


# =====================================================
# DAG DEFINITION
# =====================================================

with DAG(
    dag_id="airsense_ml_pipeline",
    description="AirSense Machine Learning Pipeline",
    default_args=default_args,
    start_date=datetime(2026, 12, 26, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["airsense", "mlops", "machine-learning"],
) as dag:

    # -------------------------------------------------
    # 1. EXTRACT DATA
    # -------------------------------------------------

    extract_data = BashOperator(
        task_id="extract_data",
        bash_command=SETUP_COMMAND + """
        python -m ml.data.extract_data
        """,
        append_env=True,
    )

    # -------------------------------------------------
    # 2. VALIDATE DATA
    # -------------------------------------------------

    validate_data = BashOperator(
        task_id="validate_data",
        bash_command=SETUP_COMMAND + """
        python -m ml.data.validate_data
        """,
        append_env=True,
    )

    # -------------------------------------------------
    # 3. PREPARE DATASET
    # -------------------------------------------------

    prepare_dataset = BashOperator(
        task_id="prepare_dataset",
        bash_command=SETUP_COMMAND + """
        python -m ml.data.prepare_dataset
        """,
        append_env=True,
    )

    # -------------------------------------------------
    # 4. TRAIN XGBOOST
    # -------------------------------------------------

    train_xgboost = BashOperator(
        task_id="train_xgboost",
        bash_command=SETUP_COMMAND + """
        set -euo pipefail

        output="$(python -m ml.train 2>&1)" || {
            status=$?
            printf '%s\\n' "$output"
            exit "$status"
        }

        printf '%s\\n' "$output"

        run_id="$(printf '%s\\n' "$output" |
            sed -n 's/^MLflow run ID: *//p' |
            tail -n 1)"

        if [ -z "$run_id" ]; then
            echo "ERROR: MLflow run ID not found."
            exit 1
        fi

        echo "$run_id"
        """,
        append_env=True,
        do_xcom_push=True,
    )

    # -------------------------------------------------
    # 5. EVALUATE MODEL
    # -------------------------------------------------

    evaluate_model = BashOperator(
        task_id="evaluate_model",
        bash_command=SETUP_COMMAND + """
        python -m ml.evaluation.evaluate_model \
            --run-id "{{ ti.xcom_pull(task_ids='train_xgboost') }}"
        """,
        append_env=True,
    )

    # -------------------------------------------------
    # 6. REGISTER MODEL
    # -------------------------------------------------

    register_model = BashOperator(
        task_id="register_model",
        bash_command=SETUP_COMMAND + """
        python -m ml.registry.register_model \
            --run-id "{{ ti.xcom_pull(task_ids='train_xgboost') }}"
        """,
        append_env=True,
    )

    # -------------------------------------------------
    # PIPELINE DEPENDENCIES
    # -------------------------------------------------

    (
        extract_data
        >> validate_data
        >> prepare_dataset
        >> train_xgboost
        >> evaluate_model
        >> register_model
    )
