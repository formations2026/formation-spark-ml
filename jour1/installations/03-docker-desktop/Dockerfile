# Environnement complet de la formation dans un conteneur : Java 17, Python 3, Spark 4 (spark-shell), Git.
# Rien n'est installé sur le poste, à part Docker Desktop.
FROM eclipse-temurin:17-jdk-noble

RUN apt-get update \
 && apt-get install -y --no-install-recommends python3 python3-venv python3-pip git procps \
 && apt-get clean

# Les mêmes versions que les autres méthodes : requirements.txt du dépôt
COPY requirements.txt /tmp/requirements.txt
RUN python3 -m venv /opt/venv \
 && /opt/venv/bin/pip install --no-cache-dir --disable-pip-version-check -r /tmp/requirements.txt \
 && ln -s "$(/opt/venv/bin/python -c 'import pyspark, os; print(os.path.dirname(pyspark.__file__))')" /opt/spark

ENV PATH=/opt/venv/bin:$PATH \
    VIRTUAL_ENV=/opt/venv \
    SPARK_HOME=/opt/spark \
    PYSPARK_PYTHON=/opt/venv/bin/python \
    SPARK_LOCAL_HOSTNAME=localhost \
    LANG=C.UTF-8 \
    PYTHONIOENCODING=utf-8

# Le dépôt du poste est monté ici (voir docker-compose.yml) : vos fichiers restent sur votre machine.
WORKDIR /workspace
CMD ["bash"]
