"""Tests unitaires de la création des variables explicatives."""

import numpy as np
import pandas as pd
import pytest

from taxi_fare.features import FEATURES, UNKNOWN_RATECODE, build_features


@pytest.fixture
def trips():
    """Retourne deux courses contrastées.

    Returns
    -------
    pandas.DataFrame
        Un samedi soir depuis JFK (champs facultatifs vides)
        et un jeudi matin en Manhattan.
    """
    return pd.DataFrame(
        [
            {
                "tpep_pickup_datetime": "2026-08-15 23:10:00",  # samedi
                "VendorID": 2, "RatecodeID": np.nan, "passenger_count": np.nan,
                "trip_distance": 17.5, "PULocationID": 132, "DOLocationID": 230,
                "payment_type": 1,
            },
            {
                "tpep_pickup_datetime": "2026-08-13 08:30:00",  # jeudi
                "VendorID": 1, "RatecodeID": 1.0, "passenger_count": 2.0,
                "trip_distance": 1.8, "PULocationID": 161, "DOLocationID": 236,
                "payment_type": 2,
            },
        ],
        index=[10, 20],
    )


def test_columns_match_model_contract(trips):
    features = build_features(trips)
    assert list(features.columns) == FEATURES
    assert list(features.index) == [10, 20]


def test_time_features(trips):
    features = build_features(trips)
    assert features["hour"].tolist() == [23, 8]
    assert features["day_of_week"].tolist() == [5, 3]
    assert features["is_weekend"].tolist() == [1, 0]


def test_airport_flag(trips):
    assert build_features(trips)["is_airport_trip"].tolist() == [1, 0]


def test_unknown_ratecode_is_replaced(trips):
    assert build_features(trips)["RatecodeID"].tolist() == [UNKNOWN_RATECODE, 1]


def test_missing_passenger_count_is_kept(trips):
    passengers = build_features(trips)["passenger_count"]
    assert np.isnan(passengers.iloc[0])
    assert passengers.iloc[1] == 2.0
