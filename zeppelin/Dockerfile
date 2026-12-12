FROM apache/zeppelin:0.11.2
# Spark complet pour l'interpréteur %spark (Zeppelin n'en embarque pas de fonctionnel)
COPY --from=apache/spark:3.5.3-python3 /opt/spark /opt/spark
ENV SPARK_HOME=/opt/spark
