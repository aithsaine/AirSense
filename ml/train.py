
from sklearn.linear_model import LinearRegression
from ml.training import run_experiment


if __name__ == "__main__":

    params = {
        "fit_intercept": True,
        "copy_X": True,
        "n_jobs": -1,
        "positive": False
    }

    model = LinearRegression(**params)

    run_experiment(
        model=model,
        model_name="LinearRegression",
        params=params
    )
