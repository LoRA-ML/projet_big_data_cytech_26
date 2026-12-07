"""Tests unitaires de l'inférence : validation de l'entrée avant toute prédiction."""

import numpy as np
import pandas as pd
import pytest

from taxi_fare.features import FEATURES
from taxi_fare.predict import predict
from taxi_fare.validation import InputValidationError


class ConstantModel:
    """Faux modèle qui renvoie une valeur fixe et compte ses appels."""

    def __init__(self, value):
        self.value = value
        self.calls = 0

    def predict(self, features):
        """Renvoie la même valeur pour chaque ligne.

        Parameters
        ----------
        features : pandas.DataFrame
            Variables explicatives.

        Returns
        -------
        numpy.ndarray
            Valeur constante répétée.
        """
        self.calls += 1
        return np.full(len(features), self.value)


@pytest.fixture
def trips(valid_trip):
    """Retourne deux courses valides avec un index personnalisé.

    Parameters
    ----------
    valid_trip : pandas.DataFrame
        Course valide (fixture de conftest.py).

    Returns
    -------
    pandas.DataFrame
        Deux courses indexées 10 et 20.
    """
    two_trips = pd.concat([valid_trip] * 2, ignore_index=True)
    two_trips.index = [10, 20]
    return two_trips


def test_one_price_per_trip(trips):
    result = predict(trips, bundle={"model": ConstantModel(25.0), "features": FEATURES})
    assert list(result.index) == [10, 20]
    assert (result == 25.0).all()


def test_negative_predictions_are_clipped(trips):
    result = predict(trips, bundle={"model": ConstantModel(-5.0), "features": FEATURES})
    assert (result == 0.0).all()


def test_invalid_input_is_rejected_before_prediction(trips):
    model = ConstantModel(25.0)
    trips.loc[10, "trip_distance"] = 500.0
    with pytest.raises(InputValidationError):
        predict(trips, bundle={"model": model, "features": FEATURES})
    assert model.calls == 0  # le modèle n'a jamais été appelé
