# Image unique : Airflow + environnement Spark isolé (/opt/venv) + Java 17.
# Les dépendances d'Airflow et de Great Expectations/MLflow sont incompatibles : d'où le venv.
FROM apache/airflow:2.10.5-python3.11
USER root
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
 && rm -rf /var/lib/apt/lists/* \
 && mkdir -p /opt/venv /opt/jars /lakehouse /mlflow && chown -R airflow:0 /opt/venv /opt/jars /lakehouse /mlflow
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
USER airflow
COPY docker/pipeline/requirements.txt /tmp/requirements.txt
RUN python -m venv /opt/venv && /opt/venv/bin/pip install --no-cache-dir -r /tmp/requirements.txt
# Jars figés dans l'image : aucun téléchargement au démarrage
RUN set -e; cd /opt/venv/lib/python3.11/site-packages/pyspark/jars; M=https://repo1.maven.org/maven2; \
 for j in io/delta/delta-spark_2.12/3.3.1/delta-spark_2.12-3.3.1.jar \
          io/delta/delta-storage/3.3.1/delta-storage-3.3.1.jar \
          org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.5/spark-sql-kafka-0-10_2.12-3.5.5.jar \
          org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.5/spark-token-provider-kafka-0-10_2.12-3.5.5.jar \
          org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
          org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
          org/postgresql/postgresql/42.7.5/postgresql-42.7.5.jar; do curl -fsSLO $M/$j; done
ENV PYTHONPATH=/opt/project/src PYTHONUNBUFFERED=1 GIT_PYTHON_REFRESH=quiet
