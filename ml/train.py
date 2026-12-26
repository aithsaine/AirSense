from xgboost import XGBRegressor

from ml.training import run_experiment


if __name__ == "__main__":

    params = {
        "n_estimators": 500,
        "learning_rate": 0.03,
        "max_depth": 7,
        "min_child_weight": 3,
        "subsample": 0.85,
        "colsample_bytree": 0.85,
        "reg_alpha": 0.1,
        "reg_lambda": 1.5,
        "objective": "reg:squarederror",
        "random_state": 42,
        "n_jobs": -1
    }

    model = XGBRegressor(**params)

    result = run_experiment(
        model=model,
        model_name="XGBoost",
        params=params
    )

    # Explicit output for Airflow XCom
    print(
        f"MLflow run ID: {result['run_id']}",
        flush=True
    )