"""Création des variables explicatives, communes à l'entraînement et à l'inférence."""

import pandas as pd

# Zones TLC des aéroports : 1 = Newark (EWR), 132 = JFK, 138 = LaGuardia
AIRPORT_ZONES = (1, 132, 138)

# Code TLC "Null/unknown" pour le type de tarif (cohérent avec dim_ratecode dans MySQL)
UNKNOWN_RATECODE = 99

# Colonnes brutes nécessaires, toutes connues au moment de la réservation
INPUT_COLUMNS = [
    "tpep_pickup_datetime",
    "VendorID",
    "RatecodeID",
    "passenger_count",
    "trip_distance",
    "PULocationID",
    "DOLocationID",
    "payment_type",
]

# Variables explicatives, dans l'ordre attendu par le modèle
FEATURES = [
    "hour",
    "day_of_week",
    "is_weekend",
    "PULocationID",
    "DOLocationID",
    "is_airport_trip",
    "trip_distance",
    "RatecodeID",
    "passenger_count",
    "VendorID",
    "payment_type",
]

# Variables catégorielles : des codes, sans ordre de grandeur
CATEGORICAL_FEATURES = [
    "PULocationID",
    "DOLocationID",
    "RatecodeID",
    "VendorID",
    "payment_type",
]


def build_features(df):
    """Construit les variables explicatives à partir des colonnes brutes d'une course.

    Parameters
    ----------
    df : pandas.DataFrame
        Courses contenant au moins les colonnes de INPUT_COLUMNS.

    Returns
    -------
    pandas.DataFrame
        Variables explicatives (colonnes de FEATURES, dans cet ordre),
        avec le même index que ``df``.
    """
    pickup = pd.to_datetime(df["tpep_pickup_datetime"])

    features = pd.DataFrame(index=df.index)

    # Moment de la prise en charge (trafic, suppléments de nuit et d'heure de pointe)
    features["hour"] = pickup.dt.hour
    features["day_of_week"] = pickup.dt.day_of_week  # 0 = lundi ... 6 = dimanche
    features["is_weekend"] = (features["day_of_week"] >= 5).astype(int)

    # Trajet
    features["PULocationID"] = df["PULocationID"].astype(int)
    features["DOLocationID"] = df["DOLocationID"].astype(int)
    features["is_airport_trip"] = (
            df["PULocationID"].isin(AIRPORT_ZONES) | df["DOLocationID"].isin(AIRPORT_ZONES)
    ).astype(int)
    features["trip_distance"] = df["trip_distance"].astype(float)

    # Champs facultatifs (option B de l'exo 2)
    features["RatecodeID"] = df["RatecodeID"].fillna(UNKNOWN_RATECODE).astype(int)
    features["passenger_count"] = df["passenger_count"].astype(float)  # NaN conservé

    # Contexte de la course
    features["VendorID"] = df["VendorID"].astype(int)
    features["payment_type"] = df["payment_type"].astype(int)

    return features[FEATURES]


if __name__ == "__main__":
    from taxi_fare.data import load_clean_trips

    trips = load_clean_trips()
    features_df = build_features(trips)

    print(features_df.head())
    print(features_df.dtypes)
    print(features_df.describe().T)
    print(f"Part des courses aéroport : {features_df['is_airport_trip'].mean():.1%}")
