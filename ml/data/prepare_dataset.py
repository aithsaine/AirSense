
import pandas as pd
import numpy as np

from ml.config.config import (
    DATASET_PATH,
    LAG_HOURS,
    ROLLING_WINDOWS,
    TRAIN_RATIO,
    VALIDATION_RATIO
)


def load_dataset():

    df = pd.read_csv(DATASET_PATH)

    required_columns = [
        "datetime_utc",
        "value"
    ]

    for column in required_columns:
        if column not in df.columns:
            raise ValueError(
                f"Colonne obligatoire absente : {column}"
            )

    df["datetime_utc"] = pd.to_datetime(
        df["datetime_utc"],
        utc=True,
        errors="coerce"
    )

    df["value"] = pd.to_numeric(
        df["value"],
        errors="coerce"
    )

    df = df.dropna(
        subset=["datetime_utc", "value"]
    )

    df = df.drop_duplicates()

    return df


def create_features(df):

    possible_groups = [
        "location_id",
        "sensor_id",
        "parameter_name"
    ]

    group_columns = [
        col for col in possible_groups
        if col in df.columns
    ]

    if not group_columns:
        raise ValueError(
            "Il faut au moins une colonne de regroupement."
        )

    all_series = []

    for group_values, group in df.groupby(
        group_columns,
        dropna=False
    ):

        if not isinstance(group_values, tuple):
            group_values = (group_values,)

        metadata = dict(
            zip(group_columns, group_values)
        )

        hourly = (
            group
            .set_index("datetime_utc")["value"]
            .sort_index()
            .resample("1h")
            .mean()
            .to_frame()
        )

        hourly["timestamp"] = hourly.index

        # Lag features
        for lag in LAG_HOURS:
            hourly[f"lag_{lag}"] = (
                hourly["value"].shift(lag)
            )

        # Rolling features : uniquement le passé
        for window in ROLLING_WINDOWS:
            hourly[f"rolling_mean_{window}h"] = (
                hourly["value"]
                .shift(1)
                .rolling(window=window)
                .mean()
            )

            hourly[f"rolling_std_{window}h"] = (
                hourly["value"]
                .shift(1)
                .rolling(window=window)
                .std()
            )

        # Temporal features
        hourly["hour"] = hourly.index.hour
        hourly["day_of_week"] = hourly.index.dayofweek
        hourly["month"] = hourly.index.month

        # Target : concentration une heure après
        hourly["target"] = hourly["value"].shift(-1)

        # Date correspondant à la cible
        hourly["target_timestamp"] = (
            hourly.index + pd.Timedelta(hours=1)
        )

        for column, value in metadata.items():
            hourly[column] = value

        hourly = hourly.dropna()

        all_series.append(hourly)

    if not all_series:
        raise ValueError(
            "Aucune série horaire exploitable."
        )

    result = pd.concat(all_series)

    result = result.reset_index(drop=True)

    result = result.sort_values(
        "target_timestamp"
    ).reset_index(drop=True)

    return result


def split_dataset(df):

    unique_times = np.sort(
        df["target_timestamp"].unique()
    )

    if len(unique_times) < 10:
        raise ValueError(
            "Pas assez de timestamps pour un split temporel fiable."
        )

    train_end = int(
        len(unique_times) * TRAIN_RATIO
    )

    validation_end = int(
        len(unique_times) *
        (TRAIN_RATIO + VALIDATION_RATIO)
    )

    train_times = unique_times[:train_end]

    validation_times = unique_times[
        train_end:validation_end
    ]

    test_times = unique_times[validation_end:]

    train_df = df[
        df["target_timestamp"].isin(train_times)
    ]

    validation_df = df[
        df["target_timestamp"].isin(validation_times)
    ]

    test_df = df[
        df["target_timestamp"].isin(test_times)
    ]

    return train_df, validation_df, test_df


def prepare_data():

    df = load_dataset()

    df = create_features(df)

    train_df, validation_df, test_df = split_dataset(df)

    excluded_columns = [
        "value",
        "target",
        "timestamp",
        "target_timestamp"
    ]

    feature_columns = [
        column for column in df.columns
        if column not in excluded_columns
    ]

    X_train = train_df[feature_columns]
    y_train = train_df["target"]

    X_val = validation_df[feature_columns]
    y_val = validation_df["target"]

    X_test = test_df[feature_columns]
    y_test = test_df["target"]

    return (
        X_train,
        y_train,
        X_val,
        y_val,
        X_test,
        y_test,
        feature_columns
    )


if __name__ == "__main__":

    data = prepare_data()

    print("Dataset préparé avec succès")

    print("Train :", len(data[0]))
    print("Validation :", len(data[2]))
    print("Test :", len(data[4]))

    print("Features :", data[6])
