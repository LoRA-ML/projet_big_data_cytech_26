# NYC Taxi Pipeline - Projet Big Data

Pipeline Big Data de bout en bout sur les [données des taxis jaunes de New York (NYC TLC)](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) : collecte mensuelle des fichiers Parquet dans un Data Lake RustFS (S3), nettoyage/validation avec Spark, ingestion dans un Data Warehouse MySQL en modèle en étoile, dashboard Streamlit, service de prédiction du prix d'une course (ML) et orchestration Apache Airflow.

## Prérequis

|                                     | Version                                         | Utilisé par                                                   |
| ----------------------------------- | ----------------------------------------------- | ------------------------------------------------------------- |
| Docker + plugin Compose             | Docker 27+, Compose v2                          | toute l'infrastructure (RustFS, Spark, MySQL, Airflow)        |
| Java                                | 17 (LTS recommandée ; 21 accepté par Spark 4.x) | exercices 1 et 2 (Scala/Spark)                                |
| sbt                                 | 2.0.9 (Scala 2.13.18, Spark 4.2.0)              | exercices 1 et 2                                              |
| Python                              | ≥ 3.12 (projet développé sous 3.14)             | exercices 4 et 5                                              |
| uv                                  | dernière version                                | exercices 4 et 5 (gestion des dépendances Python)             |
| Client MySQL (`mysql` ou `mariadb`) | —                                               | scripts de l'exercice 3 (`init_db.sh`, `export_processed.sh`) |

## Préparation de l'environnement

```bash
cp .env.example .env        # si le .env n'existe pas encore
docker compose up -d --wait # démarre RustFS, Spark (master + 2 workers) et MySQL
uv sync                     # installe les dépendances Python (exercices 4 et 5)
```

Interfaces utiles :
* console RustFS http://localhost:9001 (API S3 sur le port 9000),
* UI Spark master http://localhost:8080 (workers sur les ports 8081/8082),
* MySQL sur `localhost:3307`.

## Variables d'environnement

Elles sont à définir dans un fichier `.env` à la racine du projet (voir `.env.example`; **par ailleurs, il peut être directement utilisable tel quel si renommé en `.env`**).

Le `.env` est lu automatiquement par `docker compose` et par tous les programmes (Scala via dotenv, Python via `load_dotenv`, scripts bash). **Attention :** Les variables d'environnement du shell priment sur le `.env`.


| Variable | Utilisée pour | Valeur par défaut |
|---|---|---|
| `DB_ROOT_USER` / `DB_ROOT_PASSWORD` | MySQL (compte root). | `root` / `rootpassword` |
| `DB_SPARK_USER` / `DB_SPARK_PASSWORD` | MySQL (compte applicatif) | `spark` / `sparkpassword` |
| `DB_HOST` / `DB_PORT` | MySQL : hôte et port. | `localhost` / `3307`|
| `S3_ACCESS_KEY` / `S3_SECRET_KEY` | Identifiants pour RustFS | `rustfsadmin` / `rustfsadmin` |
| `S3_ENDPOINT_URL` | Adresse endpoint RustFS | `http://localhost:9000` (dans le réseau Docker Airflow : `http://rustfs:9000`) |
| `S3_BUCKET` | Nom du bucket où stocker les données du projet (RustFS) | `spark-projet` |
| `AIRFLOW_DB_PASSWORD` | Mot de passe base de métadonnées Airflow | `airflowdb` |
| `FILE_YEAR` / `FILE_MONTH` | Pour exercices 1 et 2 (utilisées par les DAGs Airflow ; les arguments CLI priment) : date des données à prendre | `2026` / `8` |
| `HOST_UID` / `COURSIER_CACHE` | exercice 6 (si compose est lancé manuellement sans `init_airflow.sh`) | UID courant / `~/.cache/coursier` |

## Exercice 1 : Collecte des données (`exo1_data_retrieval/`)

Télécharge le fichier Parquet mensuel des taxis jaunes depuis le [site de la NYC TLC](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) et l'envoie dans le Data Lake RustFS sous `nyc_raw/year=YYYY/month=MM/` (le bucket est créé automatiquement s'il n'existe pas).

Deux variantes (exécuter l'une au choix) :

- `MainLocal` : télécharge d'abord le fichier en local (`data/raw/`), puis l'envoie vers RustFS ;
- `MainRemote` : télécharge directement depuis le site TLC vers RustFS, sans passer par le local.

Prérequis : infrastructure lancée (`docker compose up -d`), `.env`.

Lancement :
```bash
cd exo1_data_retrieval

# Pour la version locale
sbt "runMain fr.cytech.integration.MainLocal 2026 8"   # via data/raw/

# Pour la version directe
sbt "runMain fr.cytech.integration.MainRemote 2026 8"  # direct vers RustFS
```

Arguments optionnels : `<année> <mois>` du fichier TLC (par défaut, si non renseigné dans la commande : `2026 8`, ou variables d'env `FILE_YEAR`/`FILE_MONTH`).

Sorties :
- `data/raw/yellow_tripdata_<aaaa>-<mm>.parquet` (par `MainLocal` uniquement)
- `s3a://spark-projet/nyc_raw/year=<aaaa>/month=<m>/` (visible dans la console RustFS, port 9001).

## Exercice 2 : Nettoyage et ingestion multi-branche (`exo2_data_ingestion/`)

Un seul job Spark, deux branches :

- **Branche 1** : valide chaque course selon le contrat NYC TLC (codes autorisés, dates, période du mois, zones 1–265, montants ≥ 0…) et écrit le résultat en Parquet dans RustFS : `nyc_clean/` (valides) et `nyc_rejected/` (rejetées, avec la colonne `reject_reasons`), plus un miroir local dans `data/interim/` ;
- **Branche 2** : ingère les courses validées (transformées en mémoire) dans la table de faits `fact_trip` du Data Warehouse MySQL.

> **ATTENTION : l'exercice 3 doit avoir été exécuté avant**, car la branche 2 suppose que le schéma et les dimensions (`dim_*`) existent déjà dans `nyc_taxi_dw`.

```bash
cd exo2_data_ingestion
sbt "runMain fr.cytech.integration.Main 2026 8"
```

Arguments optionnels : `<année> <mois>` (pareil que l'exercice 1).

Sorties :
- `s3a://spark-projet/nyc_clean/year=<aaaa>/month=<m>/`
- `s3a://spark-projet/nyc_rejected/year=<aaaa>/month=<m>/`
- `data/interim/nyc_clean/...` et `data/interim/nyc_rejected/...` en local
- table `fact_trip` dans MySQL (`localhost:3307`)

## Exercice 3 : Data Warehouse (`exo3_sql_olap/`)

Conception du modèle en étoile MySQL (`nyc_taxi_dw`) : `creation.sql` crée les tables (`fact_trip` + dimensions `dim_vendor`, `dim_ratecode`, `dim_payment_type`, `dim_location`, `dim_date`, `dim_time`) avec contraintes et clés étrangères ; `insertion.sql` charge les données de référence ; `load_dim_location.sql` charge `dim_location` depuis `data/external/taxi_zone_lookup.csv`.

Prérequis : `taxi_zone_lookup.csv` dans `data/external`. Il s'agit de la table des zones de taxi, obtenue sur la page des données de la NYC TLC ("Taxi Zone Lookup Table (CSV)").

```bash
./exo3_sql_olap/init_db.sh

# Requêtes OLAP de vérification :
docker compose exec -T mysql sh -c 'mysql -h 127.0.0.1 -uroot -p"$MYSQL_ROOT_PASSWORD" nyc_taxi_dw' < exo3_sql_olap/requetes_verification.sql
```

Optionnel : `export_processed.sh` exporte fact_trip dénormalisée en local vers `data/processed` (prérequis : exercice 2 exécuté)

```bash
./exo3_sql_olap/export_processed.sh
```

Sorties :
- schéma `nyc_taxi_dw` dans MySQL (`localhost:3307`)
- `data/processed/trips_processed.csv` (jeu de données canonique aplati) si `export_processed.sh` exécuté.

## Exercice 4 : Dashboard (`exo4_dashboard/`)

Application Streamlit connectée au Data Warehouse : KPIs (nombre de courses, tarif moyen, chiffre d'affaires) et visualisations (revenus par zone, évolution dans le temps), avec filtres par période, zone et mode de paiement.

Prérequis : exercices 2 et 3 exécutés (`fact_trip` peuplée), `uv sync` fait.

```bash
cd exo4_dashboard
uv run streamlit run app.py   # accès interface : http://localhost:8501
```

## Exercice 5 : Prédiction du prix d'une course (`exo5_ml_prediction_service/`)

Service de ML traditionnel qui prédit le prix total (`total_amount`) d'une course à partir des données validées (`nyc_clean/`) stockées dans RustFS. Entraînement comparatif (baseline, Ridge, HistGradientBoostingRegressor) puis sauvegarde du meilleur modèle.

Prérequis : exercices 1 et 2 exécutés, `uv sync` fait.

Plus de détails : voir [exo5_ml_prediction_service/README.md](exo5_ml_prediction_service/README.md)
```bash
cd exo5_ml_prediction_service

# Entraînement
uv run python -m taxi_fare.train                    # échantillon de 1 000 000 de courses
uv run python -m taxi_fare.train --sample-size 0    # toutes les courses

# Inférence par lot (CSV d'entrée : voir examples/trips.csv)
uv run python -m taxi_fare.predict --input examples/trips.csv --output predictions.csv

# Inférence d'une course unique exemple
uv run python -m taxi_fare.predict --pickup-datetime "2026-08-20 09:00:00" \
  --trip-distance 2.5 --pu-location-id 161 --do-location-id 237 \
  [--payment-type 1 --vendor-id 2 --ratecode-id 1 --passenger-count 1]

# Interface de démonstration
uv run streamlit run app.py                          # accès interface : http://localhost:8501

# Tests et qualité du code
uv run pytest -v && uv run flake8
```

Pour l'interface Streamlit d'inférence : si le dashboard de l'exercice 4 tourne déjà sur le port 8501, Streamlit choisit automatiquement le port suivant.

Sorties :
- modèle entraîné dans `exo5_ml_prediction_service/models/taxi_fare_model.joblib`
- prédictions dans `predictions.csv` (si `--output`) ou dans la console.

## Exercice 6 : Orchestration Airflow (`exo6_airflow/`)

Airflow 3 orchestre le pipeline d'intégration (exo 1 → exo 2 → exo 3 export → exo 5) en exécutant directement le code source du repo monté dans le conteneur (pas de `.jar`).

Deux DAGs :
- `nyc_taxi_init_dw` (one-shot, à déclencher **une seule fois en premier** car `creation.sql` fait `DROP DATABASE`)
- `nyc_taxi_pipeline` (`@monthly`). Il se peut que son exécution échoue si le mois courant est choisi, dans le cas où la NYC TLC n'a pas encore publié son fichier parquet que le pipeline essaie de récupérer (choisir une `start_date` antérieure).

```bash
./exo6_airflow/init_airflow.sh   # fait automatiquement docker compose + construit l'image et lance Airflow
```

UI Airflow : http://localhost:8088

Le mot de passe `admin` généré par Airflow est affiché dans la console par le script (aussi dans `docker logs airflow`). Les logs des tâches sont dans `exo6_airflow/logs/`.

## Ordre d'exécution recommandé

```bash
# 0. Infrastructure et dépendances
cp .env.example .env
docker compose up -d --wait
uv sync

# 1. Exo 1 : collecte vers RustFS
cd exo1_data_retrieval && sbt "runMain fr.cytech.integration.MainRemote 2026 8"

# 2. Exo 3 (init) à faire AVANT l'exo 2 (requis par la branche 2)
./exo3_sql_olap/init_db.sh

# 3. Exo 2 : nettoyage + ingestion dans fact_trip
cd ../exo2_data_ingestion && sbt "runMain fr.cytech.integration.Main 2026 8"

# 4. FACULTATIF : Exo 3 -> export local : data/processed/trips_processed.csv
cd .. && ./exo3_sql_olap/export_processed.sh

# 5. Exo 4 : dashboard
cd exo4_dashboard && uv run streamlit run app.py

# 6. Exo 5 : ML
cd ../exo5_ml_prediction_service && uv run python -m taxi_fare.train
uv run streamlit run app.py           # pour utiliser l'interface d'inférence

# 7. Exo 6 (optionnel) : orchestration Airflow
# Fermer au préalable le précédent conteneur de la racine si ouvert : docker compose down
cd .. && ./exo6_airflow/init_airflow.sh # fait automatiquement docker compose de l'exercice 6 + build image Airflow + lance Airflow
```
![Screenshot from 2026-12-19 23-05-44.png](../../Pictures/Screenshots/Screenshot%20from%202026-12-19%2023-05-44.png)
![Screenshot from 2026-12-19 23-02-44.png](../../Pictures/Screenshots/Screenshot%20from%202026-12-19%2023-02-44.png)
![Screenshot from 2026-12-19 23-01-59.png](../../Pictures/Screenshots/Screenshot%20from%202026-12-19%2023-01-59.png)
![Screenshot from 2026-12-19 23-00-36.png](../../Pictures/Screenshots/Screenshot%20from%202026-12-19%2023-00-36.png)
## Modalités de rendu

1. Pull Request vers la branch `main`
2. Dépot du rapport et du code source zippé dans Teams (ouverture prochaine des accès)

Date limite de rendu : Lundi 21 Décembre 2026 à 6h00m00s
