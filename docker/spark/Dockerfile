FROM apache/spark:3.5.7-scala2.12-java17-python3-ubuntu

USER root
RUN install -d -o spark -g spark /opt/spark/ivy /var/lib/spark/checkpoints
COPY docker/spark/spark-defaults.conf docker/spark/ivysettings.xml /opt/spark/conf/
COPY src/olist_pipeline/bronze.py /opt/pipeline/bronze.py

USER spark
RUN /opt/spark/bin/spark-sql --conf spark.sql.catalogImplementation=in-memory -e 'SELECT 1'
