"""Initialisation one-shot du Data Warehouse (exo3) : schéma en étoile + dimensions.
À déclencher manuellement UNE SEULE FOIS avant le premier run du pipeline (fait pour pouvoir être mensuel)
car creation.sql fait DROP DATABASE
"""
from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

# Racine du repo montée telle quelle dans le conteneur
PROJECT = "/opt/airflow/project"

with DAG(
        dag_id="nyc_taxi_init_dw",
        description="Exo 3 : création du schéma en étoile et chargement des dimensions (one-shot)",
        start_date=datetime(2026, 8, 1),
        schedule=None,
        catchup=False,
        tags=["nyc-taxi", "sql", "init"],
) as dag:
    # Les env du conteneur (DB_HOST=mysql, DB_PORT=3306) priment sur le .env.
    init_dw = BashOperator(
        task_id="init_dw",
        bash_command=f"bash {PROJECT}/exo3_sql_olap/init_db.sh -y", # -y pour être non interactif et automatiquement accepter de recréer la BDD
    )
