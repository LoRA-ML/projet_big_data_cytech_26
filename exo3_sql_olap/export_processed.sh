#!/usr/bin/env bash

# Export du Data Warehouse vers data/processed pour match le template du projet dans le sujet
# Exécute export_processed.sql et écrit le résultat en CSV dans
# data/processed/trips_processed.csv.
#
# Usage : ./export_processed.sh
# Prérequis : init_db.sh exécuté et exo 2 (branche 2) exécuté pour peupler fact_trip.
# Configuration DB dans .env (comme init_db.sh).

set -euo pipefail

# ---------- Chemins ---------------------------------------------------
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
ROOT_DIR="$(cd "$SCRIPT_DIR/.." && pwd -P)"

SQL_EXPORT="$SCRIPT_DIR/export_processed.sql"

OUT_DIR="$ROOT_DIR/data/processed"
OUT_FILE="$OUT_DIR/trips_processed.csv"

# ---------- Configuration MySQL (.env optionnel) ----------------------
# Charge le .env sans écraser les variables d'environnement existantes :
# dans le conteneur Airflow (réseau docker), DB_HOST=mysql et DB_PORT=3306
# priment sur les valeurs localhost:3307 du .env.
if [[ -f "$ROOT_DIR/.env" ]]; then
    while IFS='=' read -r key value || [[ -n "$key" ]]; do
        key="${key%$'\r'}"
        value="${value%$'\r'}"
        [[ -z "$key" || "$key" =~ ^[[:space:]]*# ]] && continue
        if [[ -z "${!key:-}" ]]; then
            export "$key=$value"
        fi
    done < "$ROOT_DIR/.env"
fi

DB_HOST="${DB_HOST:-localhost}"
DB_PORT="${DB_PORT:-3307}"
DB_USER="${DB_ROOT_USER:-root}"
DB_PASSWORD="${DB_ROOT_PASSWORD:-}"
DB_DATABASE="${DB_DATABASE:-nyc_taxi_dw}"

# ---------- Vérifications préalables ----------------------------------
die() { echo "ERREUR : $*" >&2; exit 1; }

# Binaire client : 'mariadb' si dispo (Debian 13+ : default-mysql-client fournit mariadb,
# et /usr/bin/mysql n'est plus qu'un lien déprécié), sinon 'mysql' (client Oracle).
if command -v mariadb >/dev/null 2>&1; then
    MYSQL_BIN=mariadb
elif command -v mysql >/dev/null 2>&1; then
    MYSQL_BIN=mysql
else
    die "le client 'mysql'/'mariadb' est introuvable dans le PATH."
fi
[[ -f "$SQL_EXPORT" ]] || die "script SQL introuvable : $SQL_EXPORT"

mkdir -p "$OUT_DIR"

# ---------- Identifiants dans un fichier temporaire (hors ligne de commande)
CNF_FILE="$(mktemp)"
trap 'rm -f "$CNF_FILE"' EXIT
chmod 600 "$CNF_FILE"

pw="${DB_PASSWORD//\\/\\\\}"
pw="${pw//\"/\\\"}"
{
    echo "[client]"
    echo "host=$DB_HOST"
    echo "port=$DB_PORT"
    echo "user=$DB_USER"
    echo "password=\"$pw\""
    # Force TCP : avec host=localhost, le client emprunte le socket Unix et se
    # connecte à une éventuelle MySQL locale au lieu du conteneur Docker (127.0.0.1:3307).
    echo "protocol=TCP"
} > "$CNF_FILE"

# Client MariaDB (Debian 13+ : default-mysql-client fournit en réalité mariadb) :
# il active SSL AVEC vérification du certificat -> ERROR 2026 avec le certificat
# auto-signé du serveur MySQL 8. On garde SSL (chiffré) mais on désactive la
# vérification du certificat. Option inconnue du client Oracle MySQL : on ne
# l'ajoute que si le client est bien MariaDB.
if "$MYSQL_BIN" --version 2>/dev/null | grep -qi mariadb; then
    echo "skip-ssl-verify-server-cert" >> "$CNF_FILE"
fi

run_mysql() {
    "$MYSQL_BIN" --defaults-extra-file="$CNF_FILE" "$@"
}

echo "Racine du projet : $ROOT_DIR"
echo "Base source       : $DB_DATABASE sur $DB_HOST:$DB_PORT (utilisateur $DB_USER)"
echo "Fichier de sortie : $OUT_FILE"

# ---------- Export ----------------------------------------------------
# --batch : sortie tabulée avec ligne d'en-tête ; --raw : pas d'échappement des valeurs
# (les zones/arrondissements TLC ne contiennent ni tabulation ni saut de ligne).
# Le TSV est ensuite converti en CSV en quotant chaque champ.
echo
echo "[1/2] Export de fact_trip jointe à ses dimensions..."
run_mysql --batch --raw "$DB_DATABASE" < "$SQL_EXPORT" \
    | sed -e 's/\t/","/g' -e 's/^/"/' -e 's/$/"/' > "$OUT_FILE"

# ---------- Contrôle --------------------------------------------------
echo "[2/2] Vérification..."
nb_csv=$(( $(wc -l < "$OUT_FILE") - 1 )) # moins la ligne d'en-tête
nb_db="$(run_mysql -N -e "SELECT COUNT(*) FROM fact_trip" "$DB_DATABASE")"

echo
echo "OK : $OUT_FILE écrit ($nb_csv ligne(s) de données, attendu : $nb_db)."
if [[ "$nb_csv" != "$nb_db" ]]; then
    die "le nombre de lignes exportées diffère du nombre de lignes de fact_trip."
fi
