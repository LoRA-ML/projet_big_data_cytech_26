"""Tests unitaires de la validation des données d'entrée (inférence et entraînement)."""

import numpy as np
import pandas as pd
import pytest

from taxi_fare.validation import InputValidationError, filter_training_data, validate_input


@pytest.fixture
def training_trips(valid_trip):
    """Retourne trois courses d'entraînement : une valide et deux aberrantes.

    Parameters
    ----------
    valid_trip : pandas.DataFrame
        Course valide (fixture de conftest.py).

    Returns
    -------
    pandas.DataFrame
        Courses avec heure d'arrivée et cible.
    """
    trips = pd.concat([valid_trip] * 3, ignore_index=True)
    trips["tpep_dropoff_datetime"] = [
        "2026-08-14 08:45:00",  # 15 min : valide
        "2026-08-14 12:30:00",  # 4 h : durée aberrante
        "2026-08-14 08:45:00",  # 15 min, mais cible à 0 $
    ]
    trips["total_amount"] = [20.5, 20.5, 0.0]
    return trips


# ---------- Données d'entrée à l'inférence ----------

def test_valid_input_passes(valid_trip):
    validate_input(valid_trip)  # aucune exception attendue


def test_optional_fields_can_be_null(valid_trip):
    valid_trip["RatecodeID"] = np.nan
    valid_trip["passenger_count"] = np.nan
    validate_input(valid_trip)


def test_not_a_dataframe_is_rejected():
    with pytest.raises(InputValidationError, match="DataFrame"):
        validate_input([{"trip_distance": 1.0}])


def test_empty_input_is_rejected(valid_trip):
    with pytest.raises(InputValidationError, match="vides"):
        validate_input(valid_trip.iloc[0:0])


def test_missing_column_is_rejected(valid_trip):
    with pytest.raises(InputValidationError, match="Colonnes manquantes"):
        validate_input(valid_trip.drop(columns="trip_distance"))


@pytest.mark.parametrize(
    ("column", "value", "rule"),
    [
        ("VendorID", 3, "invalid_vendor"),
        ("RatecodeID", 7.0, "invalid_ratecode"),
        ("payment_type", 9, "invalid_payment_type"),
        ("PULocationID", 0, "invalid_pickup_zone"),
        ("DOLocationID", 266, "invalid_dropoff_zone"),
        ("trip_distance", 0.0, "invalid_distance"),
        ("trip_distance", 500.0, "invalid_distance"),
        ("passenger_count", 0.0, "invalid_passengers"),
        ("tpep_pickup_datetime", "pas une date", "invalid_pickup_datetime"),
        ("trip_distance", np.nan, "missing_mandatory"),
    ],
)
def test_invalid_value_is_rejected(valid_trip, column, value, rule):
    valid_trip[column] = value
    with pytest.raises(InputValidationError, match=rule):
        validate_input(valid_trip)


# ---------- Données d'entrée à l'entraînement ----------

def test_training_filter_removes_outliers(training_trips):
    filtered, report = filter_training_data(training_trips)
    assert len(filtered) == 1
    assert report["invalid_duration"] == 1
    assert report["invalid_target"] == 1


def test_training_filter_applies_inference_rules(training_trips):
    training_trips.loc[0, "VendorID"] = 3
    filtered, report = filter_training_data(training_trips)
    assert filtered.empty
    assert report["invalid_vendor"] == 1


def test_training_requires_target_column(training_trips):
    with pytest.raises(InputValidationError, match="total_amount"):
        filter_training_data(training_trips.drop(columns="total_amount"))
