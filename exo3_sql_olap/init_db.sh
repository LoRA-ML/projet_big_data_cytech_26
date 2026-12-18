#!/usr/bin/env bash

# Création du schéma MySQL en appelant creation.sql et insertion.sql
# Chargement de dim_location depuis data/external/taxi_zone_lookup.csv
# Usage : ./init_db.sh
# Configuration DB dans .env
# Par défaut :
# DB_HOST=localhost
# DB_ROOT_USER=root
# DB_ROOT_PASSWORD=rootpassword
# DB_PORT=3307
# DB_DATABASE=nyc_taxi_dw

set -euo pipefail

# ---------- Chemins ---------------------------------------------------
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
ROOT_DIR="$(cd "$SCRIPT_DIR/.." && pwd -P)"

# Noms des deux scripts SQL (à adapter si besoin)
SQL_CREATE="$SCRIPT_DIR/creation.sql"
SQL_LOAD="$SCRIPT_DIR/load_dim_location.sql"   # contient la requête LOAD DATA avec $CSV_PATH
SQL_INSERT="$SCRIPT_DIR/insertion.sql"

# Chemin absolu du CSV (utilisé dans la requête LOAD DATA)
CSV_PATH="$ROOT_DIR/data/external/taxi_zone_lookup.csv"

# ---------- Options ---------------------------------------------------
ASSUME_YES=0
if [[ "${1:-}" == "-y" || "${1:-}" == "--yes" ]]; then
    ASSUME_YES=1
fi

# ---------- Configuration MySQL (.env optionnel) ----------------------
# Charge le .env SANS écraser les variables d'environnement existantes :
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
# et /usr/bin/mysql n'est plus qu'un lien déprécié), sinon 'mysql' (client Oracle)
if command -v mariadb >/dev/null 2>&1; then
    MYSQL_BIN=mariadb
elif command -v mysql >/dev/null 2>&1; then
    MYSQL_BIN=mysql
else
    die "le client 'mysql'/'mariadb' est introuvable dans le PATH."
fi
[[ -f "$SQL_CREATE" ]] || die "script SQL introuvable : $SQL_CREATE"
[[ -f "$SQL_LOAD"   ]] || die "script SQL introuvable : $SQL_LOAD"
[[ -f "$SQL_INSERT"   ]] || die "script SQL introuvable : $SQL_INSERT"

if [[ ! -f "$CSV_PATH" ]]; then
    die "taxi_zone_lookup.csv est introuvable.
       Emplacement attendu : $CSV_PATH
       Téléchargez le fichier via : https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
       Placez le fichier dans le répertoire 'data' à la racine du projet ($ROOT_DIR)."
fi
[[ -s "$CSV_PATH" ]] || die "le fichier CSV est vide : $CSV_PATH"
[[ -r "$CSV_PATH" ]] || die "le fichier CSV n'est pas lisible : $CSV_PATH"

# Le chemin est inséré entre apostrophes dans la requête SQL
if [[ "$CSV_PATH" == *"'"* ]]; then
    die "le chemin du CSV contient une apostrophe, ce qui casserait la requête SQL : $CSV_PATH"
fi

# ---------- Normalisation des fins de ligne du CSV ---------------------
# Le CSV peut être en CRLF (checkout Windows) ou LF (Linux) selon l'OS et le
# core.autocrlf de chacun. On charge toujours une COPIE normalisée en LF :
# load_dim_location.sql utilise LINES TERMINATED BY '\n' (fixe).
ORIG_CSV_PATH="$CSV_PATH"
TMP_CSV="$(mktemp "${TMPDIR:-/tmp}/taxi_zone_lookup_XXXXXX.csv")"
if grep -q $'\r' "$CSV_PATH"; then
    echo "INFO : fins de ligne CRLF détectées -> copie normalisée en LF ($TMP_CSV)."
    tr -d '\r' < "$CSV_PATH" > "$TMP_CSV"
else
    cp "$CSV_PATH" "$TMP_CSV"
fi
CSV_PATH="$TMP_CSV" # copie normalisée passée au LOAD DATA

echo "Racine du projet : $ROOT_DIR"
echo "CSV              : $ORIG_CSV_PATH (chargement de la copie LF : $TMP_CSV)"
echo "Base cible       : $DB_DATABASE sur $DB_HOST:$DB_PORT (utilisateur $DB_USER)"

# creation.sql exécute DROP DATABASE
if [[ $ASSUME_YES -ne 1 ]]; then
    echo
    echo "ATTENTION : $(basename "$SQL_CREATE") supprime et recrée la base '$DB_DATABASE'."
    read -r -p "Continuer ? [o/N] " answer
    [[ "$answer" =~ ^[oOyY]$ ]] || { echo "Abandon."; exit 0; }
fi

# ---------- Identifiants dans un fichier temporaire (hors ligne de commande)
CNF_FILE="$(mktemp)"
trap 'rm -f "$CNF_FILE" "$TMP_CSV"' EXIT
chmod 600 "$CNF_FILE"

pw="${DB_PASSWORD//\\/\\\\}"
pw="${pw//\"/\\\"}"
{
    echo "[client]"
    echo "host=$DB_HOST"
    echo "port=$DB_PORT"
    echo "user=$DB_USER"
    echo "password=\"$pw\""
    echo "local-infile=1"
    # Force TCP : avec host=localhost, le client mysql emprunte le socket Unix
    # (/run/mysqld/mysqld.sock) et se connecte à une éventuelle MySQL locale
    # au lieu du conteneur Docker, qui n'est joignable qu'en TCP (127.0.0.1:3307).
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
    "$MYSQL_BIN" --defaults-extra-file="$CNF_FILE" --local-infile=1 "$@"
}

# ---------- 1. Création du schéma -------------------------------------
echo
echo "[1/3] Exécution de $(basename "$SQL_CREATE")..."
run_mysql < "$SQL_CREATE"

# ---------- 2. Chargement de dim_location -----------------------------
# On remplace $CSV_PATH / ${CSV_PATH} par le chemin absolu dans le script SQL,
# puis on envoie le résultat à mysql (LOAD DATA n'accepte pas de variable).
echo "[2/3] Exécution de $(basename "$SQL_LOAD") (CSV : $CSV_PATH)..."

# Sous Git Bash/MSYS2 (Windows), convertir le chemin pour mysql.exe :
# cygpath -m produit des slashs avant (C:/...), compatibles avec la chaîne SQL
# MySQL (des backslashes seraient interprétés comme des caractères d'échappement).
# Sous WSL/Linux, uname vaut Linux : aucun changement.
case "$(uname -s)" in
    MINGW*|MSYS*|CYGWIN*) CSV_PATH="$(cygpath -m "$CSV_PATH")" ;;
esac
ESCAPED_PATH="$(printf '%s' "$CSV_PATH" | sed -e 's/[\\&|]/\\&/g')"

sed -e "s|\${CSV_PATH}|$ESCAPED_PATH|g" \
    -e "s|\$CSV_PATH|$ESCAPED_PATH|g" \
    "$SQL_LOAD" | run_mysql "$DB_DATABASE"

# ---------- 3. Insertion pour les autres tables -------------------------------------
echo
echo "[3/3] Exécution de $(basename "$SQL_INSERT")..."
run_mysql < "$SQL_INSERT"

# ---------- Contrôle --------------------------------------------------

# Vérifie le nombre de lignes d'une table.
# Paramètres :
#   $1 : nom de la table
#   $2 : nombre de lignes attendu
verifier_nombre_lignes() {
    local table="$1"
    local attendu="$2"
    local nb_lignes

    nb_lignes="$(run_mysql -N -e "SELECT COUNT(*) FROM \`$table\`" "$DB_DATABASE")" || {
        echo "ERREUR : impossible de compter les lignes de $table." >&2
        return 1
    }

    echo
    echo "OK : $table contient $nb_lignes ligne(s) (attendu : $attendu)."

    if [[ "$nb_lignes" != "$attendu" ]]; then
        echo "AVERTISSEMENT : le nombre d'entrées diffère de $attendu, vérifiez le CSV." >&2
        return 1
    fi

    return 0
}

verifier_nombre_lignes "dim_location" 265
verifier_nombre_lignes "dim_vendor" 4
verifier_nombre_lignes "dim_ratecode" 7
verifier_nombre_lignes "dim_payment_type" 7
verifier_nombre_lignes "dim_payment_type" 7
verifier_nombre_lignes "dim_time" 1440
verifier_nombre_lignes "dim_date" 6939