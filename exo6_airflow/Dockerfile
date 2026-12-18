FROM apache/airflow:3.4.1-python3.12

USER root

# La doc Airflow recommande de construire une image personnalisée pour ajouter des dépendances Python

# Dépendances système :
# - build-essential, pkg-config, default-libmysqlclient-dev : pour compiler mysqlclient
# - default-mysql-client : client mysql CLI (exo3 via init_db.sh dans les DAGs)
# - JDK + sbt : pour exécuter les exo Scala (exo1/exo2) directement depuis le code
#   source avec `sbt run`, sans passer par un artefact .jar.
#   L'image de base peut être bookworm (openjdk-17) ou trixie (openjdk-21) selon les
#   versions d'image Airflow : on prend openjdk-17 s'il existe, sinon le JDK par défaut
#   de la distro. Spark 4.x accepte Java 17 et 21 (la limite Java<=17 du sujet ne
#   concernait que Spark < 4.x). sbt 2.0.9 = version de project/build.properties.
RUN apt-get update && \
    if apt-cache show openjdk-17-jdk-headless >/dev/null 2>&1; then \
        JDK_PKG=openjdk-17-jdk-headless; \
    else \
        JDK_PKG=default-jdk-headless; \
    fi && \
    apt-get install -y --no-install-recommends \
    build-essential \
    pkg-config \
    default-libmysqlclient-dev \
    default-mysql-client \
    "$JDK_PKG" \
    curl \
    ca-certificates \
    ca-certificates-java \
    gzip \
    tar && \
    curl -fsSL https://github.com/sbt/sbt/releases/download/v2.0.9/sbt-2.0.9.tgz -o /tmp/sbt.tgz && \
    tar xzf /tmp/sbt.tgz -C /opt && \
    rm /tmp/sbt.tgz && \
    ln -s /opt/sbt/bin/sbt /usr/local/bin/sbt && \
    # Régénère /etc/ssl/certs (PEM, utilisés par curl) ...
    update-ca-certificates --fresh && \
    # ... puis le keystore JAVA (cacerts, JKS) explicitement : dans un build Docker, le
    # trigger dpkg de ca-certificates-java est sauté si aucun JRE n'est installé au
    # moment du postinst ("No JRE found. Skipping Java certificates setup.") -> cacerts
    # vide -> tout TLS Java échoue. On rejoue à la main ce que fait le postinst :
    # liste des PEM + jar UpdateCertificates du paquet.
    find /etc/ssl/certs -maxdepth 1 -type l -name '*.pem' -printf '+%p\n' | sort > /tmp/cacerts-fresh.list && \
    java -Xmx64m -jar /usr/share/ca-certificates-java/ca-certificates-java.jar -storepass changeit < /tmp/cacerts-fresh.list && \
    rm -f /tmp/cacerts-fresh.list && \
    echo "cacerts entries: $(keytool -list -cacerts -storepass changeit 2>/dev/null | grep -c trustedCertEntry)" && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

# Installation de uv + des dépendances Python EN ROOT :
# - le pip de l'image Airflow refuse de tourner en root (wrapper de sécurité), donc on
#   installe uv via son script officiel (binaire), pas via pip ;
# - dans l'image "hardened", /usr/python/lib/python3.12/site-packages appartient à root,
#   donc `uv pip install --system` doit aussi tourner en root (uv n'a pas ce garde-fou).
ARG AIRFLOW_VERSION=3.4.1
ARG PYTHON_VERSION=3.12

# mysqlclient + apache-airflow-providers-mysql : Airflow communique avec la base de métadonnées MySQL
# scikit-learn, pandas, pyarrow, joblib, python-dotenv : pour exécuter l'exo5 (entraînement du
# modèle) directement depuis le code source monté dans le conteneur
RUN curl -LsSf https://astral.sh/uv/install.sh | env UV_INSTALL_DIR=/usr/local/bin sh && \
    uv pip install --system \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt" \
    mysqlclient \
    apache-airflow-providers-mysql \
    scikit-learn \
    pandas \
    pyarrow \
    joblib \
    python-dotenv

# /opt/airflow (AIRFLOW_HOME) doit être inscriptible par n'importe quel UID :
# le compose lance le conteneur avec l'UID de l'utilisateur hôte et GID=0
# (user: "${HOST_UID}:0" — GID=0 exigé par l'entrypoint de l'image Airflow).
RUN chmod -R a+rwX /opt/airflow

USER airflow
