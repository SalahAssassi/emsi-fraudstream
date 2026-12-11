# Image Spark de FraudStream : Spark 4.0.0 (Scala 2.13, Java 17, Python 3.13)
# + Kafka, Delta Lake 4.0, S3A (MinIO), Great Expectations, MLflow.
# Base réutilisée (déjà présente sur la machine) pour économiser ~3 Go de disque.
FROM quay.io/jupyter/pyspark-notebook:spark-4.0.0

USER root
ARG MVN=https://repo1.maven.org/maven2
# Liste EXPLICITE des JAR (pas de résolution transitive) pour ne pas introduire
# de versions concurrentes des bibliothèques déjà livrées avec Spark.
RUN cd /usr/local/spark/jars && for j in \
      org/apache/spark/spark-sql-kafka-0-10_2.13/4.0.0/spark-sql-kafka-0-10_2.13-4.0.0.jar \
      org/apache/spark/spark-token-provider-kafka-0-10_2.13/4.0.0/spark-token-provider-kafka-0-10_2.13-4.0.0.jar \
      org/apache/kafka/kafka-clients/3.9.0/kafka-clients-3.9.0.jar \
      org/apache/commons/commons-pool2/2.12.0/commons-pool2-2.12.0.jar \
      io/delta/delta-spark_2.13/4.0.0/delta-spark_2.13-4.0.0.jar \
      io/delta/delta-storage/4.0.0/delta-storage-4.0.0.jar \
      org/apache/hadoop/hadoop-aws/3.4.1/hadoop-aws-3.4.1.jar \
      software/amazon/awssdk/bundle/2.24.6/bundle-2.24.6.jar \
    ; do curl -sfSLO "$MVN/$j" || exit 1; done

COPY spark-defaults.conf log4j2.properties /usr/local/spark/conf/

USER ${NB_UID}
# delta-spark sans dépendances : sinon pip réinstallerait PySpark (déjà dans SPARK_HOME)
RUN pip install --no-cache-dir --no-deps "delta-spark==4.0.0" \
 && pip install --no-cache-dir "great_expectations==1.11.3" "mlflow==3.1.1" "psycopg2-binary==2.9.10" "boto3==1.35.99"

WORKDIR /opt/fraudstream
# pyspark/py4j ajoutés : spark-submit les ajoute seul, mais pas le kernel Jupyter (notebooks)
ENV PYTHONPATH=/opt/fraudstream/src:/usr/local/spark/python:/usr/local/spark/python/lib/py4j-0.10.9.9-src.zip
