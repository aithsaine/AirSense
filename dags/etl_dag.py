from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

# --- CHEMINS DANS LE CONTENEUR AIRFLOW ---
PROJECT_PATH = "/opt/airflow"
PRODUCER_SCRIPT = f"{PROJECT_PATH}/dev/producer/producer.py"
SPARK_JOB_SCRIPT = f"{PROJECT_PATH}/dev/consumer/spark_job.py"
SAVE_DB_SCRIPT = f"{PROJECT_PATH}/dev/consumer/save_to_database.py"
PYTHON = "python3"

default_args = {
    "owner": "airsense",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "email_on_failure": False,
    "email_on_retry": False,
}

with DAG(
    dag_id="airsense_etl_pipeline",
    default_args=default_args,
    description="Pipeline ETL AirSense : OpenAQ → Kafka → Spark → PostgreSQL",
    schedule="*/30 * * * *",  # Toutes les 30 minutes
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["airsense", "etl", "openaq"],
) as dag:

    # ============================================================
    # TÂCHE 1 : Collecte OpenAQ → Kafka + métadonnées PostgreSQL
    # ============================================================
    run_producer = BashOperator(
        task_id="collect_openaq_data",
        bash_command=f"{PYTHON} {PRODUCER_SCRIPT}",
        doc_md="""
        **Collecte des données OpenAQ**
        - Interroge l'API OpenAQ pour la station 2178
        - Enregistre les métadonnées des capteurs dans PostgreSQL
        - Envoie les mesures dans le topic Kafka `air_data`
        """,
    )

    # ============================================================
    # TÂCHE 2 : Traitement Spark (nettoyage, validation, métriques)
    # ============================================================
    run_spark_job = BashOperator(
        task_id="process_with_spark",
        bash_command=f"{PYTHON} {SPARK_JOB_SCRIPT}",
        doc_md="""
        **Traitement Spark Structured Streaming**
        - Lit le topic `air_data`
        - Nettoie et valide les mesures (min/max)
        - Détecte les anomalies
        - Calcule les métriques (moyenne, pics)
        - Écrit dans `processed_data` et `metrics`
        """,
    )

    # ============================================================
    # TÂCHE 3 : Sauvegarde dans PostgreSQL
    # ============================================================
    run_save_to_db = BashOperator(
        task_id="save_to_postgresql",
        bash_command=f"{PYTHON} {SAVE_DB_SCRIPT}",
        doc_md="""
        **Sauvegarde en base de données**
        - Lit les topics `processed_data` et `metrics`
        - Écrit dans les tables `airsense_processed_data` et `airsense_metrics`
        """,
    )

    # ============================================================
    # DÉPENDANCES
    # ============================================================
    run_producer >> run_spark_job >> run_save_to_db