"""Interface Streamlit de démonstration du modèle de prédiction du prix d'une course."""

from datetime import date, datetime, time

import pandas as pd
import streamlit as st

from taxi_fare import config
from taxi_fare.features import build_features
from taxi_fare.predict import load_model, predict
from taxi_fare.validation import InputValidationError

ZONE_LOOKUP_PATH = config.PROJECT_ROOT / "data" / "external" / "taxi_zone_lookup.csv"

# Libellés issus du dictionnaire de données TLC
VENDORS = {
    1: "Creative Mobile Technologies",
    2: "Curb Mobility",
    6: "Myle Technologies",
    7: "Helix",
}
RATECODES = {
    1: "Standard rate",
    2: "JFK",
    3: "Newark",
    4: "Nassau or Westchester",
    5: "Negotiated fare",
    6: "Group ride",
    99: "Null/unknown",
}
PAYMENT_TYPES = {
    0: "Flex Fare trip",
    1: "Credit card",
    2: "Cash",
    3: "No charge",
    4: "Dispute",
    5: "Unknown",
    6: "Voided trip",
}

# Course proposée par défaut : Midtown Center -> Upper East Side North
DEFAULT_PICKUP_ZONE = 161
DEFAULT_DROPOFF_ZONE = 236


@st.cache_resource
def get_model():
    """Charge une seule fois le modèle entraîné.

    Returns
    -------
    dict
        Modèle et métadonnées produits par ``taxi_fare.train``.
    """
    return load_model()


@st.cache_data
def get_zones():
    """Charge les libellés des zones TLC depuis taxi_zone_lookup.csv.

    Returns
    -------
    dict
        Identifiant de zone -> libellé "id – zone (arrondissement)".
    """
    # keep_default_na=False : les valeurs "N/A" du fichier TLC restent du texte
    zones = pd.read_csv(ZONE_LOOKUP_PATH, keep_default_na=False)
    return {
        int(row.LocationID): f"{row.LocationID} – {row.Zone} ({row.Borough})"
        for row in zones.itertuples()
    }


def show_model_info(bundle):
    """Affiche dans la barre latérale les performances du modèle chargé.

    Parameters
    ----------
    bundle : dict
        Modèle et métadonnées produits par ``taxi_fare.train``.
    """
    metrics = bundle["metrics"]
    with st.sidebar:
        st.header("Modèle")
        st.write(f"**{bundle['model_name']}**")
        st.metric("RMSE (jeu de test)", f"{metrics['rmse']:.2f}")
        st.metric("MAE (jeu de test)", f"{metrics['mae']:.2f} $")
        st.metric("R² (jeu de test)", f"{metrics['r2']:.3f}")
        st.caption(
            f"Entraîné le {bundle['trained_at'][:10]} sur {bundle['n_train']:,} courses."
        )


def trip_form(zones):
    """Affiche le formulaire de saisie d'une course.

    Parameters
    ----------
    zones : dict
        Identifiant de zone -> libellé, pour les listes de choix.

    Returns
    -------
    pandas.DataFrame or None
        La course saisie au format INPUT_COLUMNS, ou None tant que le
        formulaire n'a pas été envoyé.
    """
    zone_ids = list(zones)
    with st.form("trip_form"):
        left, right = st.columns(2)
        with left:
            pickup_date = st.date_input("Date de prise en charge", value=date(2026, 8, 14))
            pickup_time = st.time_input("Heure de prise en charge", value=time(8, 30))
            pickup_zone = st.selectbox(
                "Zone de départ", zone_ids,
                index=zone_ids.index(DEFAULT_PICKUP_ZONE), format_func=zones.get,
            )
            dropoff_zone = st.selectbox(
                "Zone d'arrivée", zone_ids,
                index=zone_ids.index(DEFAULT_DROPOFF_ZONE), format_func=zones.get,
            )
        with right:
            # Bornes volontairement larges : la validation du modèle doit pouvoir
            # refuser une distance aberrante (démonstration du contrôle des entrées)
            distance = st.number_input(
                "Distance estimée (miles)", min_value=0.0, max_value=1000.0,
                value=1.8, step=0.1,
            )
            payment_type = st.selectbox(
                "Mode de paiement", list(PAYMENT_TYPES), index=1,
                format_func=PAYMENT_TYPES.get,
            )
            ratecode = st.selectbox(
                "Type de tarif", list(RATECODES), index=0, format_func=RATECODES.get
            )
            passengers = st.number_input(
                "Passagers", min_value=0, max_value=10, value=1, step=1
            )
            vendor = st.selectbox(
                "Fournisseur", list(VENDORS), index=1, format_func=VENDORS.get
            )
        submitted = st.form_submit_button("Estimer le prix")

    if not submitted:
        return None
    return pd.DataFrame([{
        "tpep_pickup_datetime": datetime.combine(pickup_date, pickup_time),
        "VendorID": vendor,
        "RatecodeID": float(ratecode),
        "passenger_count": float(passengers),
        "trip_distance": distance,
        "PULocationID": pickup_zone,
        "DOLocationID": dropoff_zone,
        "payment_type": payment_type,
    }])


def main():
    """Point d'entrée de l'application Streamlit."""
    st.set_page_config(page_title="NYC Taxi – Prédiction du prix", layout="wide")
    st.title("Estimation du prix d'une course de taxi jaune")
    st.write(
        "Le modèle prédit le **prix total payé** (`total_amount`) à partir des "
        "informations connues au moment de la réservation."
    )

    try:
        bundle = get_model()
    except FileNotFoundError as error:
        st.error(str(error))
        st.stop()

    show_model_info(bundle)
    trip = trip_form(get_zones())
    if trip is None:
        return

    try:
        price = predict(trip, bundle=bundle).iloc[0]
    except InputValidationError as error:
        st.error(f"Course refusée par la validation des entrées : {error}")
        return

    st.metric("Prix total estimé", f"{price:.2f} $")
    st.caption(
        f"Erreur absolue moyenne du modèle sur le jeu de test : "
        f"± {bundle['metrics']['mae']:.2f} $."
    )
    with st.expander("Variables envoyées au modèle"):
        st.dataframe(build_features(trip))


if __name__ == "__main__":
    main()
