import numpy as np
import pandas as pd


NUMERIC_COLUMNS = [
    "amount",
    "post_code",
    "lat",
    "lon",
    "population_city",
    "merchant_lat",
    "merchant_lon",
]

CATEGORICAL_COLUMNS = [
    "merch",
    "cat_id",
    "name_1",
    "name_2",
    "gender",
    "street",
    "one_city",
    "us_state",
    "jobs",
]


def preprocess(df: pd.DataFrame, stats: dict, feature_columns: list[str]) -> pd.DataFrame:
    """
    Prepare raw test.csv for model inference.

    The logic repeats training-time preprocessing:
    - parse transaction_time into date/time features;
    - add approximate distance features;
    - encode categorical columns using smoothed target encoding maps saved in model.joblib;
    - fill missing values by training medians;
    - keep exactly the feature order used by the model.
    """
    X = pd.DataFrame(index=df.index)

    dt = pd.to_datetime(df["transaction_time"], errors="coerce")
    X["trans_year"] = dt.dt.year.fillna(0).astype(float)
    X["trans_month"] = dt.dt.month.fillna(0).astype(float)
    X["trans_day"] = dt.dt.day.fillna(0).astype(float)
    X["trans_hour"] = dt.dt.hour.fillna(0).astype(float)
    X["trans_dayofweek"] = dt.dt.dayofweek.fillna(0).astype(float)

    for col in NUMERIC_COLUMNS:
        X[col] = pd.to_numeric(df[col], errors="coerce")

    X["lat_diff"] = X["lat"] - X["merchant_lat"]
    X["lon_diff"] = X["lon"] - X["merchant_lon"]
    X["distance_approx"] = np.sqrt(X["lat_diff"] ** 2 + X["lon_diff"] ** 2)

    global_mean = stats["global_mean"]
    for col in CATEGORICAL_COLUMNS:
        mapping = stats["cat_maps"][col]
        X[f"{col}_te"] = df[col].astype(str).map(mapping).fillna(global_mean).astype(float)

    X = X.fillna(stats["medians"])
    return X[feature_columns]
