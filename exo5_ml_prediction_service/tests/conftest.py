"""Données de test partagées entre les fichiers de tests."""

import pandas as pd
import pytest


@pytest.fixture
def valid_trip():
    """Retourne une course valide au format d'inférence.

    Returns
    -------
    pandas.DataFrame
        Une ligne avec les colonnes de INPUT_COLUMNS.
    """
    return pd.DataFrame([{
        "tpep_pickup_datetime": "2026-08-14 08:30:00",
        "VendorID": 2,
        "RatecodeID": 1.0,
        "passenger_count": 1.0,
        "trip_distance": 1.8,
        "PULocationID": 161,
        "DOLocationID": 236,
        "payment_type": 1,
    }])
