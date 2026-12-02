# L'image officielle tourne déjà avec l'utilisateur airflow : on ne repasse jamais en root
FROM apache/airflow:2.9.3-python3.11

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.9.3/constraints-3.11.txt"

COPY --chown=airflow:root dags/ /opt/airflow/dags/
COPY --chown=airflow:root scripts/ /opt/airflow/scripts/

# le volume data-lake hérite de ce propriétaire (airflow)
RUN mkdir -p /opt/airflow/data-lake
