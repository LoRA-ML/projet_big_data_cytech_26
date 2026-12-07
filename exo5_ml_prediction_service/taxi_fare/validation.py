"""Validation des données d'entrée du modèle, à l'entraînement et à l'inférence."""

import pandas as pd

from taxi_fare import config
from taxi_fare.features import INPUT_COLUMNS

# Codes autorisés par le dictionnaire de données TLC (mêmes règles que la branche 1 de l'exo 2)
VALID_VENDORS = {1, 2, 6, 7}
VALID_RATECODES = {1, 2, 3, 4, 5, 6, 99}
VALID_PAYMENT_TYPES = {0, 1, 2, 3, 4, 5, 6}
MIN_LOCATION_ID, MAX_LOCATION_ID = 1, 265

# Bornes de plausibilité, appliquées à l'entraînement ET à l'inférence
MIN_DISTANCE, MAX_DISTANCE = 0.1, 100.0  # miles
MIN_PASSENGERS, MAX_PASSENGERS = 1, 8  # valeurs non nulles observées dans les données

# Bornes appliquées uniquement à l'entraînement (inconnues au moment de la réservation)
MIN_TOTAL_AMOUNT, MAX_TOTAL_AMOUNT = 1.0, 300.0  # dollars
MIN_DURATION_MIN, MAX_DURATION_MIN = 1.0, 180.0  # minutes

# Champs facultatifs (option B de l'exo 2) : les autres ne doivent jamais être nuls
OPTIONAL_COLUMNS = ("RatecodeID", "passenger_count")
MANDATORY_COLUMNS = [c for c in INPUT_COLUMNS if c not in OPTIONAL_COLUMNS]


class InputValidationError(ValueError):
    """Erreur levée lorsque des données d'entrée ne respectent pas le contrat."""


def check_schema(df, required_columns=None):
    """Vérifie la structure des données d'entrée.

    Parameters
    ----------
    df : pandas.DataFrame
        Données à vérifier.
    required_columns : list of str, optional
        Colonnes obligatoires (par défaut : INPUT_COLUMNS).

    Raises
    ------
    InputValidationError
        Si ``df`` n'est pas un DataFrame, est vide ou s'il manque des colonnes.
    """
    if required_columns is None:
        required_columns = INPUT_COLUMNS
    if not isinstance(df, pd.DataFrame):
        raise InputValidationError("Les données d'entrée doivent être un pandas.DataFrame.")
    if df.empty:
        raise InputValidationError("Les données d'entrée sont vides.")
    missing = [c for c in required_columns if c not in df.columns]
    if missing:
        raise InputValidationError(f"Colonnes manquantes : {missing}")


def find_invalid_rows(df):
    """Évalue chaque règle de validation sur chaque ligne.

    Parameters
    ----------
    df : pandas.DataFrame
        Courses contenant les colonnes de INPUT_COLUMNS.

    Returns
    -------
    pandas.DataFrame
        Une colonne booléenne par règle ; True signifie que la ligne viole la règle.
    """
    pickup = pd.to_datetime(df["tpep_pickup_datetime"], errors="coerce")
    passengers = df["passenger_count"]

    rules = pd.DataFrame(index=df.index)
    rules["missing_mandatory"] = df[MANDATORY_COLUMNS].isna().any(axis=1)
    rules["invalid_pickup_datetime"] = pickup.isna()
    rules["invalid_vendor"] = ~df["VendorID"].isin(VALID_VENDORS)
    rules["invalid_ratecode"] = (
            df["RatecodeID"].notna() & ~df["RatecodeID"].isin(VALID_RATECODES)
    )
    rules["invalid_payment_type"] = ~df["payment_type"].isin(VALID_PAYMENT_TYPES)
    rules["invalid_pickup_zone"] = ~df["PULocationID"].between(MIN_LOCATION_ID, MAX_LOCATION_ID)
    rules["invalid_dropoff_zone"] = ~df["DOLocationID"].between(MIN_LOCATION_ID, MAX_LOCATION_ID)
    rules["invalid_distance"] = ~df["trip_distance"].between(MIN_DISTANCE, MAX_DISTANCE)
    rules["invalid_passengers"] = (
            passengers.notna() & ~passengers.between(MIN_PASSENGERS, MAX_PASSENGERS)
    )
    return rules


def validate_input(df):
    """Valide des données d'inférence ; lève une erreur au moindre problème.

    Parameters
    ----------
    df : pandas.DataFrame
        Courses pour lesquelles on veut prédire le prix.

    Raises
    ------
    InputValidationError
        Si le schéma est incorrect ou si au moins une ligne viole une règle.
    """
    check_schema(df)
    counts = find_invalid_rows(df).sum()
    counts = counts[counts > 0]
    if not counts.empty:
        details = ", ".join(f"{rule} ({n} ligne(s))" for rule, n in counts.items())
        raise InputValidationError(f"Données d'entrée invalides : {details}")


def filter_training_data(df):
    """Retire les courses invalides ou aberrantes du jeu d'entraînement.

    Applique les règles d'inférence, plus des bornes sur la durée réelle
    et sur la cible, connues seulement après la course.

    Parameters
    ----------
    df : pandas.DataFrame
        Courses brutes avec INPUT_COLUMNS, l'heure d'arrivée et la cible.

    Returns
    -------
    filtered : pandas.DataFrame
        Courses conservées pour l'entraînement.
    report : pandas.Series
        Nombre de lignes violant chaque règle (une ligne peut en violer plusieurs).
    """
    check_schema(df, INPUT_COLUMNS + ["tpep_dropoff_datetime", config.TARGET])

    rules = find_invalid_rows(df)
    pickup = pd.to_datetime(df["tpep_pickup_datetime"])
    dropoff = pd.to_datetime(df["tpep_dropoff_datetime"])
    duration = (dropoff - pickup).dt.total_seconds() / 60
    rules["invalid_duration"] = ~duration.between(MIN_DURATION_MIN, MAX_DURATION_MIN)
    rules["invalid_target"] = ~df[config.TARGET].between(MIN_TOTAL_AMOUNT, MAX_TOTAL_AMOUNT)

    keep = ~rules.any(axis=1)
    report = rules.sum().sort_values(ascending=False)
    return df[keep].copy(), report


if __name__ == "__main__":
    from taxi_fare.data import load_clean_trips

    trips = load_clean_trips()
    filtered, report = filter_training_data(trips)

    removed = len(trips) - len(filtered)
    print(f"Courses chargées : {len(trips):,}")
    print(f"Courses retirées : {removed:,} ({removed / len(trips):.1%})")
    print(f"Courses conservées : {len(filtered):,}")
    print("\nLignes en violation par règle :")
    print(report[report > 0])
    print("\nCible après filtrage :")
    print(filtered[config.TARGET].describe())
