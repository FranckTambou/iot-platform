# syntax=docker/dockerfile:1
# Image officielle Apache Spark avec Python. L'image apache/spark-py citée dans le sujet s'arrête
# à Spark 3.4 ; pour Spark 3.5 (exigé), le projet Apache publie apache/spark:<version>-python3.
FROM apache/spark:3.5.3-python3

ARG SPARK_VERSION=3.5.3
ARG MAVEN=https://repo1.maven.org/maven2

USER root

# Connecteur Kafka de Spark et ses dépendances, téléchargés une fois au build plutôt qu'à chaque
# démarrage avec --packages (pas de réseau ni de cache Ivy nécessaires au lancement)
ADD --chmod=644 ${MAVEN}/org/apache/spark/spark-sql-kafka-0-10_2.12/${SPARK_VERSION}/spark-sql-kafka-0-10_2.12-${SPARK_VERSION}.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/spark/spark-token-provider-kafka-0-10_2.12/${SPARK_VERSION}/spark-token-provider-kafka-0-10_2.12-${SPARK_VERSION}.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar /opt/spark/jars/

COPY requirements.txt /tmp/requirements.txt
RUN python3 -m pip install --no-cache-dir -r /tmp/requirements.txt \
    # le volume des checkpoints hérite de ce propriétaire : l'utilisateur spark (uid 185) peut y écrire
    && mkdir -p /checkpoints /opt/app \
    && chown 185:185 /checkpoints /opt/app

COPY --chown=185:185 jobs/ /opt/app/jobs/

# utilisateur non privilégié fourni par l'image (spark, uid 185)
USER 185
WORKDIR /opt/app

ENV PYSPARK_PYTHON=python3

CMD ["/opt/spark/bin/spark-submit", \
     "--master", "local[2]", \
     "--driver-memory", "1g", \
     "/opt/app/jobs/streaming.py"]
