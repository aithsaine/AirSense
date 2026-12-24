
from sklearn.ensemble import RandomForestRegressor

from ml.training import run_experiment


if __name__ == "__main__":

    params = {
        "n_estimators": 300,
        "max_depth": 20,
        "min_samples_split": 4,
        "min_samples_leaf": 2,
        "max_features": 0.8,
        "bootstrap": True,
        "random_state": 42,
        "n_jobs": -1
    }

    model = RandomForestRegressor(**params)

    run_experiment(
        model=model,
        model_name="Random_Forest",
        params=params
    )
