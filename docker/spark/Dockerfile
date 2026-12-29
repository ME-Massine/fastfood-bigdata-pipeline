# One image for the Spark Master, the two Workers and the Jupyter driver.
# Using the same image everywhere guarantees that the driver (Jupyter) and the
# executors run exactly the same Python and Spark versions.
FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu

USER root

# --- Python libraries (driver side: Jupyter, producer, admin tools) ----------
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt \
 && pip install --no-cache-dir --no-deps delta-spark==3.3.0 \
 && ln -sf /usr/bin/python3 /usr/bin/python

# --- Extra jars (loaded by every JVM: master, workers, driver) ---------------
#  * hadoop-aws + aws-java-sdk-bundle : S3A connector to read/write MinIO
#    (versions aligned with the Hadoop 3.3.4 client bundled in Spark 3.5)
#  * graphframes 0.8.3 for Spark 3.5 / Scala 2.12 (Part 4)
ARG MAVEN=https://repo.maven.apache.org/maven2
ARG SPARK_PACKAGES=https://repos.spark-packages.org
RUN cd /opt/spark/jars \
 && curl -fsSLO ${MAVEN}/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
 && curl -fsSLO ${MAVEN}/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar \
 && curl -fsSLO ${SPARK_PACKAGES}/graphframes/graphframes/0.8.3-spark3.5-s_2.12/graphframes-0.8.3-spark3.5-s_2.12.jar \
 && chmod 644 /opt/spark/jars/*.jar

# Connector runtime dependencies not already bundled with Spark 3.5.3.
# Spark supplies Scala, Hadoop, ANTLR, SLF4J, LZ4, Snappy and JSR305.
RUN cd /opt/spark/jars \
 && curl -fsSLO ${MAVEN}/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar \
 && curl -fsSLO ${MAVEN}/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar \
 && curl -fsSLO ${MAVEN}/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
 && curl -fsSLO ${MAVEN}/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
 && curl -fsSLO ${MAVEN}/io/delta/delta-spark_2.12/3.3.0/delta-spark_2.12-3.3.0.jar \
 && curl -fsSLO ${MAVEN}/io/delta/delta-storage/3.3.0/delta-storage-3.3.0.jar \
 && chmod 644 /opt/spark/jars/*.jar

COPY spark-defaults.conf /opt/spark/conf/spark-defaults.conf

# PySpark + py4j + the graphframes Python module (shipped inside the jar)
ENV SPARK_HOME=/opt/spark \
    PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3 \
    PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip:/opt/spark/jars/graphframes-0.8.3-spark3.5-s_2.12.jar \
    PATH=/opt/spark/bin:/opt/spark/sbin:$PATH

RUN mkdir -p /workspace /opt/spark/work /opt/spark/logs /home/spark \
 && chown -R spark:spark /workspace /opt/spark/work /opt/spark/logs /home/spark

USER spark
ENV HOME=/home/spark
WORKDIR /workspace
