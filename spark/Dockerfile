FROM apache/spark:3.5.3-python3
USER root
RUN pip install --no-cache-dir numpy==1.24.4 pandas==2.0.3 happybase==1.2.0 pytest==8.3.3
# Connecteur Kafka intégré à l'image (évite la résolution --packages au lancement)
ARG M=https://repo1.maven.org/maven2
ADD $M/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar \
    $M/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar \
    $M/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
    $M/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar /opt/spark/jars/
RUN chmod 644 /opt/spark/jars/*.jar
USER spark
WORKDIR /app
ENV PATH=/opt/spark/bin:$PATH PYTHONPATH=/app:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip
