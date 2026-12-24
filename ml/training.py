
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


def run_experiment(
    model,
    model_name,
    params
):

    mlflow.set_tracking_uri(
        MLFLOW_TRACKING_URI
    )

    mlflow.set_experiment(
        MLFLOW_EXPERIMENT_NAME
    )

    (
        X_train,
        y_train,
        X_val,
        y_val,
        X_test,
        y_test,
        feature_columns
    ) = prepare_data()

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

    pipeline = Pipeline([
        ("preprocessing", preprocessing),
        ("model", model)
    ])

    with mlflow.start_run(
        run_name=model_name
    ):

        mlflow.set_tags({
            "project": "AirSense",
            "task": "H1_Forecasting",
            "algorithm": model_name
        })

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
        val_predictions = pipeline.predict(
            X_val
        )

        val_metrics = calculate_metrics(
            y_val,
            val_predictions
        )

        for name, value in val_metrics.items():

            mlflow.log_metric(
                f"validation_{name}",
                value
            )

        # Test
        test_predictions = pipeline.predict(
            X_test
        )

        test_metrics = calculate_metrics(
            y_test,
            test_predictions
        )

        for name, value in test_metrics.items():

            mlflow.log_metric(
                f"test_{name}",
                value
            )

        # Save predictions as artifact
        predictions_df = pd.DataFrame({
            "actual": y_test.values,
            "predicted": test_predictions
        })

        predictions_df.to_csv(
            "test_predictions.csv",
            index=False
        )

        mlflow.log_artifact(
            "test_predictions.csv"
        )

        # Log model
        mlflow.sklearn.log_model(
            sk_model=pipeline,
            name="model",
            skops_trusted_types=[
                "numpy.dtype",
                "xgboost.core.Booster",
                "xgboost.sklearn.XGBRegressor"
            ]
        )

        print(f"\nModel: {model_name}")

        print("Validation metrics:", val_metrics)

        print("Test metrics:", test_metrics)

        print("MLflow run ID:", mlflow.active_run().info.run_id)
