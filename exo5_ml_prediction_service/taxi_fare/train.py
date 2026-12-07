"""Entraînement du modèle de prédiction du prix d'une course de taxi (total_amount)."""

import argparse
import time
from datetime import datetime, timezone

import joblib
import pandas as pd
from sklearn.compose import ColumnTransformer
from sklearn.dummy import DummyRegressor
from sklearn.ensemble import HistGradientBoostingRegressor
from sklearn.impute import SimpleImputer
from sklearn.linear_model import Ridge
from sklearn.metrics import mean_absolute_error, r2_score, root_mean_squared_error
from sklearn.model_selection import train_test_split
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler

from taxi_fare import config
from taxi_fare.data import load_clean_trips
from taxi_fare.features import FEATURES, build_features
from taxi_fare.validation import filter_training_data

RANDOM_STATE = 42
MODEL_PATH = config.MODELS_DIR / "taxi_fare_model.joblib"

# Modèle linéaire : les codes sont encodés en one-hot, le reste est standardisé
LINEAR_ONE_HOT = [
    "PULocationID",
    "DOLocationID",
    "RatecodeID",
    "VendorID",
    "payment_type",
    "hour",
    "day_of_week",
]
LINEAR_NUMERIC = ["trip_distance", "passenger_count", "is_weekend", "is_airport_trip"]

# Gradient boosting : catégories natives pour les codes de moins de 255 modalités.
# Les zones (265 modalités, au-delà de la limite) restent numériques :
# les arbres les découpent par intervalles.
BOOSTING_CATEGORICAL = ["RatecodeID", "VendorID", "payment_type"]


def build_models():
    """Construit les modèles à comparer.

    Returns
    -------
    dict
        Nom du modèle -> estimateur scikit-learn non entraîné.
    """
    numeric_pipeline = Pipeline([
        ("impute", SimpleImputer(strategy="median")),
        ("scale", StandardScaler()),
    ])
    linear = Pipeline([
        ("preprocess", ColumnTransformer([
            ("one_hot", OneHotEncoder(handle_unknown="ignore"), LINEAR_ONE_HOT),
            ("numeric", numeric_pipeline, LINEAR_NUMERIC),
        ])),
        ("model", Ridge(alpha=1.0)),
    ])
    boosting = HistGradientBoostingRegressor(
        categorical_features=BOOSTING_CATEGORICAL,
        max_iter=300,
        learning_rate=0.1,
        max_leaf_nodes=63,
        random_state=RANDOM_STATE,
    )
    return {
        "baseline_mean": DummyRegressor(strategy="mean"),
        "ridge": linear,
        "hist_gradient_boosting": boosting,
    }


def evaluate(model, x_test, y_test):
    """Calcule les métriques d'un modèle sur le jeu de test.

    Parameters
    ----------
    model : estimator
        Modèle scikit-learn entraîné.
    x_test : pandas.DataFrame
        Variables explicatives du jeu de test.
    y_test : pandas.Series
        Valeurs réelles de la cible.

    Returns
    -------
    dict
        RMSE, MAE (en dollars) et coefficient de détermination R².
    """
    y_pred = model.predict(x_test)
    return {
        "rmse": root_mean_squared_error(y_test, y_pred),
        "mae": mean_absolute_error(y_test, y_pred),
        "r2": r2_score(y_test, y_pred),
    }


def train(sample_size):
    """Entraîne et compare les modèles, puis sauvegarde le meilleur.

    Parameters
    ----------
    sample_size : int
        Nombre de courses tirées au hasard pour l'entraînement et le test
        (0 = toutes les courses filtrées).

    Returns
    -------
    pandas.DataFrame
        Métriques de chaque modèle, triées par RMSE croissant.
    """
    trips = load_clean_trips()
    trips, report = filter_training_data(trips)
    print(f"Courses après filtrage : {len(trips):,}")

    if 0 < sample_size < len(trips):
        trips = trips.sample(n=sample_size, random_state=RANDOM_STATE)
        print(f"Échantillon utilisé : {len(trips):,}")

    x = build_features(trips)
    y = trips[config.TARGET]
    x_train, x_test, y_train, y_test = train_test_split(
        x, y, test_size=0.2, random_state=RANDOM_STATE
    )

    results, fitted = {}, {}
    for name, model in build_models().items():
        start = time.perf_counter()
        model.fit(x_train, y_train)
        metrics = evaluate(model, x_test, y_test)
        metrics["fit_seconds"] = time.perf_counter() - start
        results[name], fitted[name] = metrics, model
        print(f"{name:<24} RMSE={metrics['rmse']:.3f}  MAE={metrics['mae']:.3f}  "
              f"R2={metrics['r2']:.3f}  ({metrics['fit_seconds']:.0f} s)")

    results_df = pd.DataFrame(results).T.sort_values("rmse")
    best_name = results_df.index[0]

    config.MODELS_DIR.mkdir(exist_ok=True)
    joblib.dump(
        {
            "model": fitted[best_name],
            "model_name": best_name,
            "features": FEATURES,
            "metrics": results[best_name],
            "n_train": len(x_train),
            "trained_at": datetime.now(timezone.utc).isoformat(),
        },
        MODEL_PATH,
    )
    print(f"\nMeilleur modèle : {best_name} -> sauvegardé dans {MODEL_PATH}")
    return results_df


def parse_args():
    """Lit les arguments de la ligne de commande.

    Returns
    -------
    argparse.Namespace
        Arguments : ``sample_size``.
    """
    parser = argparse.ArgumentParser(
        description="Entraîne le modèle de prédiction du prix d'une course de taxi."
    )
    parser.add_argument(
        "--sample-size",
        type=int,
        default=1_000_000,
        help="Nombre de courses utilisées (0 = toutes). Défaut : 1 000 000.",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    print(train(args.sample_size).round(3))
