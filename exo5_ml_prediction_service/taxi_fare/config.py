"""Configuration du service de prédiction du prix des courses de taxi."""

import os
from pathlib import Path

from dotenv import load_dotenv

# Racine du projet (Projet-BigData-NYC-TLC), qui contient le .env
PROJECT_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(PROJECT_ROOT / ".env")

# Accès au Data Lake RustFS (API compatible S3)
S3_ENDPOINT_URL = os.getenv("S3_ENDPOINT_URL", "http://localhost:9000")
S3_ACCESS_KEY = os.getenv("S3_ACCESS_KEY", "rustfsadmin")
S3_SECRET_KEY = os.getenv("S3_SECRET_KEY", "rustfsadmin")
S3_BUCKET = os.getenv("S3_BUCKET", "spark-projet")

# Données validées par la branche 1 de l'exo 2, partitionnées en year=.../month=...
# Lire le dossier racine = tout l'historique disponible.
# Format "bucket/chemin" attendu par le client S3 de pyarrow (sans préfixe s3://)
CLEAN_DATA_PATH = f"{S3_BUCKET}/nyc_clean/"

# Dossier de sauvegarde des modèles entraînés
MODELS_DIR = Path(__file__).resolve().parents[1] / "models"

# Colonnes lues depuis le parquet (uniquement celles utiles à l'entraînement)
RAW_COLUMNS = [
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "VendorID",
    "RatecodeID",
    "passenger_count",
    "trip_distance",
    "PULocationID",
    "DOLocationID",
    "payment_type",
    "total_amount",
]

# Variable cible : le prix total payé par le client
TARGET = "total_amount"
