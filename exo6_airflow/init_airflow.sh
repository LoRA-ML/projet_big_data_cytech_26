#!/usr/bin/env bash
set -euo pipefail

# Racine du projet
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

ENV_FILE="$ROOT_DIR/.env" # lien du .env (racine du projet)

if [[ ! -f "$ENV_FILE" ]]; then
    echo "Erreur : fichier .env introuvable à la racine."
    exit 1
fi

# Charge les variables d'env dans le shell
set -a
source "$ENV_FILE"
set +a

# Home réel du user qui a lancé le script (même sous sudo, où HOME=/root) :
# sert à monter le cache coursier/sbt de l'hôte dans le conteneur Airflow
REAL_HOME="$(getent passwd "${SUDO_USER:-$(id -un)}" | cut -d: -f6)"
export COURSIER_CACHE="${COURSIER_CACHE:-$REAL_HOME/.cache/coursier}"

# UID réel de l'utilisateur (même sous sudo, où $UID vaut 0) : le conteneur Airflow
# tourne avec (compose: user: "${HOST_UID}:0") pour que les fichiers qu'il écrit dans
# le repo monté appartiennent à l'utilisateur, pas à root. GID=0 imposé par l'image.
REAL_USER="${SUDO_USER:-$(id -un)}"
export HOST_UID="${HOST_UID:-$(id -u "$REAL_USER")}"

# Vérification des variables nécessaires
: "${DB_ROOT_PASSWORD:?DB_ROOT_PASSWORD manquant dans .env}"
: "${AIRFLOW_DB_PASSWORD:?AIRFLOW_DB_PASSWORD manquant dans .env}"

# Commandes Compose en indiquant le .env à utiliser
main_compose() {
    docker compose --env-file "$ENV_FILE" -f "$ROOT_DIR/docker-compose.yml" "$@"
}

airflow_compose() {
    docker compose --env-file "$ENV_FILE" -f "$ROOT_DIR/exo6_airflow/docker-compose.yml" "$@"
}

echo "Démarrage de l'infrastructure (RustFS, Spark, MySQL)..."
# --wait : attend que le conteneur mysql soit "healthy" (healthcheck du compose racine).
# Évite la race au 1er démarrage : l'image mysql lance d'abord un serveur temporaire
# d'initialisation puis le vrai serveur
main_compose up -d --wait

echo "Initialisation de la base Airflow..."

# TCP (127.0.0.1) plutôt que le socket par défaut, pour rester insensible au chemin du socket
main_compose exec -T mysql \
    mysql -h 127.0.0.1 -P 3306 -uroot -p"${DB_ROOT_PASSWORD}" <<SQL
CREATE DATABASE IF NOT EXISTS airflow_db
    CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

CREATE USER IF NOT EXISTS 'airflow_user'@'%'
    IDENTIFIED BY '${AIRFLOW_DB_PASSWORD}';

ALTER USER 'airflow_user'@'%'
    IDENTIFIED BY '${AIRFLOW_DB_PASSWORD}';

GRANT ALL PRIVILEGES ON airflow_db.* TO 'airflow_user'@'%';
SQL

echo "Construction de l'image Airflow..."
airflow_compose build

echo "Démarrage d'Airflow..."
airflow_compose up -d

# Airflow 3 standalone génère un mot de passe aléatoire pour l'utilisateur
# admin au premier démarrage et le stocke dans ce fichier (dans le conteneur)
# On attend que le fichier existe (standalone fait d'abord 'db migrate'),
# puis on l'affiche pour que l'utilisateur puisse se connecter à l'UI
PW_FILE=/opt/airflow/simple_auth_manager_passwords.json.generated
echo ""
echo "Attente de la génération du mot de passe admin (premier démarrage d'Airflow)..."
for _ in $(seq 1 45); do
    if airflow_compose exec -T airflow test -f "$PW_FILE" 2>/dev/null; then
        break
    fi
    sleep 2
done

echo ""
echo "Airflow prêt."
echo "Interface : http://localhost:8088"
echo "Credentials : admin / mot de passe généré ci-dessous"
echo "----------------------------------------"
if airflow_compose exec -T airflow cat "$PW_FILE" 2>/dev/null; then
    :
else
    echo "(mot de passe pas encore généré, exécutez :"
    echo " docker compose --env-file .env -f exo6_airflow/docker-compose.yml exec -T airflow cat $PW_FILE)"
fi
echo "----------------------------------------"
echo "(le mot de passe est aussi dans les logs du 1er démarrage : docker logs airflow)"
echo ""
echo "DAGs disponibles :"
echo "  - nyc_taxi_init_dw : à déclencher UNE FOIS (exo3, crée le schéma en étoile)"
echo "  - nyc_taxi_pipeline : pipeline mensuel @monthly (exo1 >> exo2 >> exo5)"