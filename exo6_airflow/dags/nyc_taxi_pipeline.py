"""
Pipeline mensuel NYC Taxi : collecte (exo1) >> nettoyage + ingestion (exo2) >> ML (exo5).

Les jobs Spark Scala (exo1/exo2) sont exécutés directement depuis le code source monté
dans le conteneur Airflow via `sbt runMain ...`. Aucun artefact .jar requis.

Le script de ML (exo5) est exécuté depuis son dossier monté en volume
(`python -m taxi_fare.train`).

Les variables d'environnement du conteneur (S3_ENDPOINT_URL=http://rustfs:9000,
DB_HOST=mysql, ...) priment sur le .env du projet (qui contient localhost).
"""

from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

# Racine du repo montée telle quelle dans le conteneur
PROJECT = "/opt/airflow/project"

# sbt est invoqué via son launcher jar directement (java -jar sbt-launch.jar) et PAS
# via le script `sbt` : le script sbt 2.x démarre un serveur sbt en arrière-plan via
# sbtn (project/target/active.json), ce qui échoue dans un conteneur.
# Un éventuel boot server sbt restant d'une exécution précédente (port déjà pris) est tué avant
SBT_LAUNCH = "/opt/sbt/bin/sbt-launch.jar"
SBT = ('pkill -f "xsbt.boot.Boo[t]" 2>/dev/null; sleep 1; '
       'java ${JAVA_OPTS:-} -Dsbt.color=false -Dsbt.supershell=false -jar ' + SBT_LAUNCH)

# Année/mois du fichier TLC à traiter, issus de l'intervalle de données du run
# En "export" pour que java/sbt les voie aussi
# Constante non f-string : les {{ ... }} sont rendus par Jinja au moment du run.
YEAR_MONTH = 'export FILE_YEAR={{ data_interval_start.year }} FILE_MONTH={{ data_interval_start.month }};'

with DAG(
        dag_id="nyc_taxi_pipeline",
        description="Pipeline mensuel NYC Taxi : exo1 (collecte) >> exo2 (nettoyage + ingestion) >> exo3 (export) >> exo5 (ML)",
        start_date=datetime(2026, 8, 1),
        schedule="@monthly", # prendra le premier jour du mois chaque mois
        catchup=False,
        tags=["nyc-taxi", "spark", "machine-learning"],
) as dag:

    # Exo 1 : téléchargement du parquet TLC du mois directement vers RustFS (nyc_raw)
    # rm -rf target project/target : on ne réutilise pas le target/ de l'hôte (symlinks
    # CAS vers /home/... cassés dans le conteneur)
    exo1_collecte = BashOperator(
        task_id="exo1_collecte",
        bash_command=(
            f"cd {PROJECT}/exo1_data_retrieval && rm -rf target project/target && "
            f'{YEAR_MONTH} {SBT} "runMain fr.cytech.integration.MainRemote" < /dev/null'
        ),
    )

    # Exo 2 : branche 1 (validation -> nyc_clean/nyc_rejected) + branche 2 (fact_trip MySQL)
    exo2_ingestion = BashOperator(
        task_id="exo2_ingestion",
        bash_command=(
            f"cd {PROJECT}/exo2_data_ingestion && rm -rf target project/target && "
            f'{YEAR_MONTH} {SBT} "runMain fr.cytech.integration.Main" < /dev/null'
        ),
    )

    # Exo 3 (suite) : export du Data Warehouse vers data/processed/trips_processed.csv
    # "{{ '' }}" final est obligatoire sinon bug de Airflow 3 qui traite
    # un bash_command finissant par ".sh" comme un chemin de fichier template
    exo3_export = BashOperator(
        task_id="exo3_export_processed",
        bash_command=f"bash {PROJECT}/exo3_sql_olap/export_processed.sh{{{{ '' }}}}",
    )

    # Exo 5 : entraînement du modèle depuis le parquet nettoyé (nyc_clean) de RustFS
    exo5_ml = BashOperator(
        task_id="exo5_ml",
        bash_command=f"cd {PROJECT}/exo5_ml_prediction_service && python -m taxi_fare.train",
    )

    # Définition de l'ordre d'exécution
    exo1_collecte >> exo2_ingestion >> exo3_export >> exo5_ml
