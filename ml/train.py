from sklearn.ensemble import RandomForestRegressor
from ml.training import run_experiment


if __name__ == "__main__":

    params = {
        "n_estimators": 300,
        "max_depth": 15,
        "min_samples_split": 5,
        "min_samples_leaf": 2,
        "max_features": 1.0,
        "random_state": 42,
        "n_jobs": -1
    }

    model = RandomForestRegressor(**params)

    run_experiment(
        model=model,
        model_name="RandomForest",
        params=params
    )