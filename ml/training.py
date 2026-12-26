
import os
import tempfile
import subprocess

import mlflow
import mlflow.sklearn

import pandas as pd

from sklearn.compose import ColumnTransformer
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import (
    OneHotEncoder,
    StandardScaler
)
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
            text=True
        ).strip()
    except Exception:
        return "unknown"


def run_experiment(model, model_name, params):

    # MLflow configuration
    mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)

    mlflow.set_experiment(MLFLOW_EXPERIMENT_NAME)

    # Load dataset
    (
        X_train,
        y_train,
        X_val,
        y_val,
        X_test,
        y_test,
        feature_columns
    ) = prepare_data()

    # Feature selection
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

    # Numerical preprocessing
    numerical_pipeline = Pipeline([
        (
            "imputer",
            SimpleImputer(strategy="median")
        ),
        (
            "scaler",
            StandardScaler()
        )
    ])

    # Categorical preprocessing
    categorical_pipeline = Pipeline([
        (
            "imputer",
            SimpleImputer(strategy="most_frequent")
        ),
        (
            "encoder",
            OneHotEncoder(
                handle_unknown="ignore",
                sparse_output=True
            )
        )
    ])

    transformers = [
        (
            "numerical",
            numerical_pipeline,
            numerical_columns
        )
    ]

    if categorical_columns:
        transformers.append(
            (
                "categorical",
                categorical_pipeline,
                categorical_columns
            )
        )

    preprocessing = ColumnTransformer(
        transformers=transformers
    )

    # Complete pipeline
    pipeline = Pipeline([
        ("preprocessing", preprocessing),
        ("model", model)
    ])

    # Start MLflow run
    with mlflow.start_run(run_name=model_name):

        # Git information
        mlflow.set_tags({
            "project": "AirSense",
            "task": "H1_Forecasting",
            "algorithm": model_name,
            "git_branch": get_git_branch()
        })

        # Log parameters
        mlflow.log_params(params)

        mlflow.log_param(
            "features",
            ",".join(feature_columns)
        )

        mlflow.log_param(
            "train_samples",
            len(X_train)
        )

        mlflow.log_param(
            "validation_samples",
            len(X_val)
        )

        mlflow.log_param(
            "test_samples",
            len(X_test)
        )

        # Training
        pipeline.fit(
            X_train,
            y_train
        )

        # Validation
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

        # Test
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

        # Save predictions as MLflow artifact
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

        # Log complete model
        mlflow.sklearn.log_model(
            sk_model=pipeline,
            artifact_path="model"
        )

        # Display results
        print(f"\nModel: {model_name}")
        print("Git branch:", get_git_branch())
        print("Validation metrics:", val_metrics)
        print("Test metrics:", test_metrics)
        print(
            "MLflow run ID:",
            mlflow.active_run().info.run_id
        )
