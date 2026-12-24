
from sklearn.linear_model import LinearRegression

from ml.training import run_experiment


if __name__ == "__main__":

    model = LinearRegression(
        fit_intercept=True,
        copy_X=True,
        n_jobs=-1
    )

    params = {
        "algorithm": "LinearRegression",
        "fit_intercept": True,
        "copy_X": True,
        "n_jobs": -1
    }

    run_experiment(
        model=model,
        model_name="Linear_Regression",
        params=params
    )
