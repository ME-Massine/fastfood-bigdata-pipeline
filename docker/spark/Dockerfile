# One image for the Spark Master, the two Workers and the Jupyter driver.
# Using the same image everywhere guarantees that the driver (Jupyter) and the
# executors run exactly the same Python and Spark versions.
FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu

USER root

# --- Python libraries (driver side: Jupyter, producer, admin tools) ----------
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt \
 && ln -sf /usr/bin/python3 /usr/bin/python

# --- Extra jars (loaded by every JVM: master, workers, driver) ---------------
#  * hadoop-aws + aws-java-sdk-bundle : S3A connector to read/write MinIO
#    (versions aligned with the Hadoop 3.3.4 client bundled in Spark 3.5)
#  * graphframes 0.8.3 for Spark 3.5 / Scala 2.12 (Part 4)
ARG MAVEN=https://repo1.maven.org/maven2
ARG SPARK_PACKAGES=https://repos.spark-packages.org
RUN cd /opt/spark/jars \
 && curl -fsSLO ${MAVEN}/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
 && curl -fsSLO ${MAVEN}/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar \
 && curl -fsSLO ${SPARK_PACKAGES}/graphframes/graphframes/0.8.3-spark3.5-s_2.12/graphframes-0.8.3-spark3.5-s_2.12.jar \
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
