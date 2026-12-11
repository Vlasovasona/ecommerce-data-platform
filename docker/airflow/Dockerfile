FROM apache/airflow:3.1.7-python3.12

RUN pip install --no-cache-dir "apache-airflow==3.1.7" kaggle==1.8.3 confluent-kafka==2.12.2
RUN mkdir -p /opt/airflow/snapshots

COPY --chown=airflow:root dags /opt/airflow/dags
COPY --chown=airflow:root src/olist_pipeline /opt/airflow/src/olist_pipeline
ENV PYTHONPATH=/opt/airflow/src
