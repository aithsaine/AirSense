
import os
import tempfile
import subprocess

import mlflow
import mlflow.sklearn
import pandas as pd

from sklearn.compose import ColumnTransformer
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler
from sklearn.impute import SimpleImputer

from ml.config.config import (
    MLFLOW_TRACKING_URI,
    MLFLOW_EXPERIMENT_NAME
)

from ml.data.prepare_dataset import prepare_data
from ml.evaluation.metrics import calculate_metrics


def get_git_branch():
    """Récupère le nom de la branche Git actuelle."""
    try:
        return subprocess.check_output(
            ["git", "branch", "--show-current"],
            text=True,
            stderr=subprocess.DEVNULL
        ).strip() or "unknown"
    except (subprocess.SubprocessError, OSError):
        return "unknown"


def run_experiment(model, model_name, params):

    # 1. Configuration MLflow
    mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)
    mlflow.set_experiment(MLFLOW_EXPERIMENT_NAME)

    branch = get_git_branch()

    # 2. Chargement des données
    (
        X_train,
        y_train,
        X_val,
        y_val,
        X_test,
        y_test,
        feature_columns
    ) = prepare_data()

    # 3. Séparation des variables
    categorical_columns = [
        col for col in feature_columns
        if col in [
            "location_id",
            "sensor_id",
            "parameter_name"
        ]
    ]

    numerical_columns = [
        col for col in feature_columns
        if col not in categorical_columns
    ]

    if not numerical_columns and not categorical_columns:
        raise ValueError("Aucune feature disponible pour l'entraînement.")

    # 4. Prétraitement numérique
    numerical_pipeline = Pipeline([
        ("imputer", SimpleImputer(strategy="median")),
        ("scaler", StandardScaler())
    ])

    # 5. Prétraitement catégoriel
    categorical_pipeline = Pipeline([
        ("imputer", SimpleImputer(strategy="most_frequent")),
        (
            "encoder",
            OneHotEncoder(
                handle_unknown="ignore",
                sparse_output=True
            )
        )
    ])

    transformers = []

    if numerical_columns:
        transformers.append(
            ("numerical", numerical_pipeline, numerical_columns)
        )

    if categorical_columns:
        transformers.append(
            ("categorical", categorical_pipeline, categorical_columns)
        )

    preprocessing = ColumnTransformer(
        transformers=transformers
    )

    # 6. Pipeline complet
    pipeline = Pipeline([
        ("preprocessing", preprocessing),
        ("model", model)
    ])

    # 7. Exécution MLflow
    with mlflow.start_run(run_name=model_name):

        mlflow.set_tags({
            "project": "AirSense",
            "task": "H1_Forecasting",
            "algorithm": model_name,
            "git_branch": branch
        })

        # Paramètres
        mlflow.log_params(params)

        mlflow.log_param(
            "features",
            ",".join(feature_columns)
        )

        mlflow.log_params({
            "train_samples": len(X_train),
            "validation_samples": len(X_val),
            "test_samples": len(X_test)
        })

        # 8. Entraînement
        pipeline.fit(X_train, y_train)

        # 9. Évaluation validation
        val_predictions = pipeline.predict(X_val)

        val_metrics = calculate_metrics(
            y_val,
            val_predictions
        )

        for name, value in val_metrics.items():
            mlflow.log_metric(
                f"validation_{name}",
                float(value)
            )

        # 10. Évaluation test
        test_predictions = pipeline.predict(X_test)

        test_metrics = calculate_metrics(
            y_test,
            test_predictions
        )

        for name, value in test_metrics.items():
            mlflow.log_metric(
                f"test_{name}",
                float(value)
            )

        # 11. Sauvegarde des prédictions
        predictions_df = pd.DataFrame({
            "actual": y_test.to_numpy(),
            "predicted": test_predictions
        })

        with tempfile.TemporaryDirectory() as tmp_dir:

            predictions_path = os.path.join(
                tmp_dir,
                "test_predictions.csv"
            )

            predictions_df.to_csv(
                predictions_path,
                index=False
            )

            mlflow.log_artifact(
                predictions_path,
                artifact_path="evaluation"
            )

        # 12. Enregistrement du modèle
        mlflow.sklearn.log_model(
            sk_model=pipeline,
            artifact_path="model"
        )

        # 13. Résultats
        run_id = mlflow.active_run().info.run_id

        print(f"\nModel: {model_name}")
        print("Git branch:", branch)
        print("Experiment:", MLFLOW_EXPERIMENT_NAME)
        print("Validation metrics:", val_metrics)
        print("Test metrics:", test_metrics)
        print("MLflow run ID:", run_id)

        return test_metrics
