# Exo 6 : Orchestration avec Airflow

Airflow orchestre la partie « intégration de données » du projet (exo 1 → exo 2 → exo 3 → exo 5),
sans aucun artefact `.jar` nécessaire (pour pouvoir facilement éditer le code à la volée et relancer les tâches). Le code source du repo est monté tel quel dans le conteneur
Airflow et exécuté directement.

## Lancer

```bash
./exo6_airflow/init_airflow.sh
```

Le conteneur Airflow tourne avec **l'UID de l'utilisateur qui lance le script**
(`HOST_UID` exporté automatiquement, même sous `sudo`, avec GID=0 exigé par l'image), ainsi
les fichiers écrits dans le repo monté (`target/` sbt, `logs/`, `data/`) appartiennent
à cet utilisateur (pas de soucis de permissions).

En lancement manuel sans `init_airflow.sh` :

```bash
HOST_UID=$(id -u) COURSIER_CACHE="$HOME/.cache/coursier" \
  docker compose --env-file .env -f exo6_airflow/docker-compose.yml up -d
```

Le script démarre l'infrastructure (RustFS, Spark, MySQL via le `docker-compose.yml` racine),
crée la base `airflow_db` dans MySQL, construit l'image Airflow et la démarre.

- UI Airflow : http://localhost:8088.

> **Airflow 3 génère un mot de passe aléatoire** pour l'utilisateur `admin` au premier démarrage de `airflow standalone`. `init_airflow.sh` attend puis **affiche ce mot de passe** à la fin du script.
- Base de métadonnées Airflow : MySQL (`airflow_db`)

## DAGs

| DAG | Schedule | Tâches |
|---|---|---|
| `nyc_taxi_init_dw` | manuel, **à déclencher une seule fois en premier** (`creation.sql` fait `DROP DATABASE`) | `init_db.sh -y` : schéma en étoile + dimensions (exo 3) |
| `nyc_taxi_pipeline` | `@monthly` | `exo1_collecte` (sbt `MainRemote`) → `exo2_ingestion` (sbt `Main`) → `exo3_export_processed` (`export_processed.sh` → `data/processed/trips_processed.csv`) → `exo5_ml` (`python -m taxi_fare.train`) |

L'année/mois traité est dérivé de l'intervalle de données du run
(`{{ data_interval_start.year }}` / `.month`), passé aux programmes Scala
via `FILE_YEAR` / `FILE_MONTH`.


## Variables d'environnement

À l'intérieur du réseau docker `spark-net`, le `docker-compose.yml` de l'exo6 surcharge les variables d'environnement du `.env` utilisant des adresses locales avec
`S3_ENDPOINT_URL=http://rustfs:9000`, `DB_HOST=mysql`, `DB_PORT=3306`, etc.
Ces variables priment sur le `.env` :
- code Scala : `sys.env` lu avant le `.env` (helper `cfg` dans `Main*.scala` / `ParquetToDB.scala`) ;
- exo5 : `load_dotenv` sans `override=True` ;
- `init_db.sh` / `export_processed.sh` : le `.env` n'écrase plus les variables déjà définies.

## Détails
- **exo1 / exo2 (Scala/Spark)** : le conteneur Airflow embarque un JDK + sbt (voir `Dockerfile`). Les DAGs lancent sbt via son launcher jar
  (`java -jar /opt/sbt/bin/sbt-launch.jar "runMain fr.cytech.integration.Main..." < /dev/null`)
  dans le dossier monté du repo. Le code est compilé à la volée (cache coursier de l'hôte monté
  pour accélérer le premier run). On n'utilise PAS le script `sbt` car, en sbt 2.x, il démarre un
  serveur sbt via sbtn (`project/target/active.json`), ce qui échoue dans un conteneur.
  Les jobs Spark tournent en `local[*]` dans le conteneur, comme en développement local.
- **exo3 (SQL)** : `BashOperator` → `exo3_sql_olap/init_db.sh -y` (client mysql du conteneur).
- **exo5 (ML)** : `BashOperator` → `python -m taxi_fare.train` dans
  `exo5_ml_prediction_service/` monté en volume. Les dépendances
  (scikit-learn, pandas, pyarrow, joblib, python-dotenv) sont installées dans l'image.
