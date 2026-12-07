"""Chargement des courses nettoyées depuis le Data Lake RustFS."""

import pandas as pd

from taxi_fare import config
from urllib.parse import urlparse
from pyarrow import fs


def get_filesystem():
    """Construit le client S3 de pyarrow connecté à RustFS.

    Le client natif de pyarrow reconnaît les marqueurs de dossier
    (objets "dossier/") créés par Spark via s3a, contrairement à s3fs.

    Returns
    -------
    pyarrow.fs.S3FileSystem
        Système de fichiers S3 pointant vers l'endpoint RustFS.
    """
    endpoint = urlparse(config.S3_ENDPOINT_URL)
    return fs.S3FileSystem(
        access_key=config.S3_ACCESS_KEY,
        secret_key=config.S3_SECRET_KEY,
        endpoint_override=endpoint.netloc,
        scheme=endpoint.scheme,
        region="us-east-1",
    )


def load_clean_trips(path=config.CLEAN_DATA_PATH, columns=None):
    """Charge les courses validées depuis le parquet stocké dans RustFS.

    Parameters
    ----------
    path : str, optional
        Chemin "bucket/dossier" du parquet (par défaut : tout l'historique nyc_clean).
    columns : list of str, optional
        Colonnes à charger (par défaut : config.RAW_COLUMNS).

    Returns
    -------
    pandas.DataFrame
        Courses validées, limitées aux colonnes demandées.
    """
    if columns is None:
        columns = config.RAW_COLUMNS
    return pd.read_parquet(path, columns=columns, filesystem=get_filesystem())


if __name__ == "__main__":
    trips = load_clean_trips()
    print(f"Lignes : {len(trips):,} | Colonnes : {trips.shape[1]}")
    print(trips.dtypes)
    print(trips.describe().T)
