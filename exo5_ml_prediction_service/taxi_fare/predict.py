"""Inférence : prédiction du prix d'une ou plusieurs courses de taxi."""

import argparse
import sys

import joblib
import numpy as np
import pandas as pd

from taxi_fare import config
from taxi_fare.features import build_features
from taxi_fare.validation import InputValidationError, validate_input

MODEL_PATH = config.MODELS_DIR / "taxi_fare_model.joblib"


def load_model(path=MODEL_PATH):
    """Charge le modèle entraîné et ses métadonnées.

    Parameters
    ----------
    path : pathlib.Path, optional
        Chemin du fichier joblib produit par ``taxi_fare.train``.

    Returns
    -------
    dict
        Modèle (clé ``model``), liste des variables, métriques et date d'entraînement.

    Raises
    ------
    FileNotFoundError
        Si aucun modèle n'a encore été entraîné.
    """
    if not path.exists():
        raise FileNotFoundError(
            f"Modèle introuvable : {path}. Lancez d'abord : python -m taxi_fare.train"
        )
    return joblib.load(path)


def predict(trips, bundle=None):
    """Prédit le prix total (total_amount) de courses de taxi.

    Parameters
    ----------
    trips : pandas.DataFrame
        Courses décrites par les colonnes de INPUT_COLUMNS.
    bundle : dict, optional
        Modèle chargé par ``load_model`` (chargé automatiquement si absent).

    Returns
    -------
    pandas.Series
        Prix prédit en dollars pour chaque course (jamais négatif).

    Raises
    ------
    InputValidationError
        Si les données d'entrée ne respectent pas le contrat.
    """
    if bundle is None:
        bundle = load_model()
    validate_input(trips)
    features = build_features(trips)[bundle["features"]]
    predictions = np.clip(bundle["model"].predict(features), 0, None)
    return pd.Series(predictions, index=trips.index, name="predicted_total_amount")


def trips_from_args(args):
    """Construit un DataFrame d'une course à partir des arguments de la ligne de commande.

    Parameters
    ----------
    args : argparse.Namespace
        Arguments décrivant la course.

    Returns
    -------
    pandas.DataFrame
        Une ligne au format INPUT_COLUMNS.
    """
    return pd.DataFrame([{
        "tpep_pickup_datetime": args.pickup_datetime,
        "VendorID": args.vendor_id,
        "RatecodeID": args.ratecode_id,
        "passenger_count": args.passenger_count,
        "trip_distance": args.trip_distance,
        "PULocationID": args.pu_location_id,
        "DOLocationID": args.do_location_id,
        "payment_type": args.payment_type,
    }])


def parse_args():
    """Lit les arguments de la ligne de commande.

    Returns
    -------
    argparse.Namespace
        Arguments du mode lot (``input``, ``output``) ou du mode course unique.
    """
    parser = argparse.ArgumentParser(
        description="Prédit le prix d'une ou plusieurs courses de taxi jaune."
    )
    parser.add_argument("--input", help="CSV de courses à prédire (mode lot).")
    parser.add_argument("--output", help="CSV de sortie (par défaut : affichage).")

    single = parser.add_argument_group("course unique (si --input est absent)")
    single.add_argument("--pickup-datetime", help='Ex. "2026-08-20 09:00:00"')
    single.add_argument("--trip-distance", type=float, help="Distance estimée (miles)")
    single.add_argument("--pu-location-id", type=int, help="Zone TLC de départ (1-265)")
    single.add_argument("--do-location-id", type=int, help="Zone TLC d'arrivée (1-265)")
    single.add_argument("--payment-type", type=int, default=1, help="Défaut : 1 (carte)")
    single.add_argument("--vendor-id", type=int, default=2, help="Défaut : 2")
    single.add_argument("--ratecode-id", type=float, default=1.0,
                        help="1-6 ou 99. Défaut : 1 (tarif standard)")
    single.add_argument("--passenger-count", type=float, default=1.0,
                        help="1-8. Défaut : 1")
    return parser.parse_args()


def main():
    """Point d'entrée : prédit et affiche ou enregistre les prix."""
    args = parse_args()
    trips = pd.read_csv(args.input) if args.input else trips_from_args(args)

    try:
        predictions = predict(trips)
    except InputValidationError as error:
        print(f"Erreur de validation : {error}", file=sys.stderr)
        sys.exit(1)

    result = trips.assign(predicted_total_amount=predictions.round(2))
    if args.output:
        result.to_csv(args.output, index=False)
        print(f"{len(result)} prédiction(s) enregistrée(s) dans {args.output}")
    else:
        print(result.to_string(index=False))


if __name__ == "__main__":
    main()
