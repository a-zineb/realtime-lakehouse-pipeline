# One image for Spark master, workers AND Jupyter (the driver),
# so driver and executors always run the same Python + Spark versions.
#
# Base: public Python 3.12 image + Java 17 (required by Spark) + JupyterLab,
# with PySpark 3.5.5 (the version required by the project).
FROM python:3.12-slim-bookworm

RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
 && rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir "pyspark==3.5.5" jupyterlab

# pip-installed PySpark contains the full Spark engine (jars + bin/spark-class)
ENV SPARK_HOME=/usr/local/lib/python3.12/site-packages/pyspark
ENV PATH="${SPARK_HOME}/bin:${PATH}"

# S3A connector for MinIO (s3a://). Must match Spark's bundled Hadoop (3.3.4).
# Jars in $SPARK_HOME/jars are on the classpath of driver AND executors.
ADD --chmod=644 https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar ${SPARK_HOME}/jars/
ADD --chmod=644 https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar ${SPARK_HOME}/jars/

# ---- Milestone 2 ------------------------------------------------------------
# Kafka source for Structured Streaming (Parts 4-5) + its runtime dependencies,
# at the versions Spark 3.5.5 is built against.
ADD --chmod=644 https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.5/spark-sql-kafka-0-10_2.12-3.5.5.jar ${SPARK_HOME}/jars/
ADD --chmod=644 https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.5/spark-token-provider-kafka-0-10_2.12-3.5.5.jar ${SPARK_HOME}/jars/
ADD --chmod=644 https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar ${SPARK_HOME}/jars/
ADD --chmod=644 https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar ${SPARK_HOME}/jars/

# Delta Lake 3.2 = the release line built for Spark 3.5 (Part 5, Gold layer)
ADD --chmod=644 https://repo1.maven.org/maven2/io/delta/delta-spark_2.12/3.2.1/delta-spark_2.12-3.2.1.jar ${SPARK_HOME}/jars/
ADD --chmod=644 https://repo1.maven.org/maven2/io/delta/delta-storage/3.2.1/delta-storage-3.2.1.jar ${SPARK_HOME}/jars/

# GraphFrames for Spark 3.5 / Scala 2.12 (Part 6). The jar also ships the Python
# module, so putting it on PYTHONPATH makes `from graphframes import GraphFrame` work.
ADD --chmod=644 https://repos.spark-packages.org/graphframes/graphframes/0.8.4-spark3.5-s_2.12/graphframes-0.8.4-spark3.5-s_2.12.jar ${SPARK_HOME}/jars/
ENV PYTHONPATH="${SPARK_HOME}/jars/graphframes-0.8.4-spark3.5-s_2.12.jar"

# Python side: Delta API, Kafka client for producer.py, graph plotting.
# setuptools: pyspark.ml (imported by GraphFrames) still imports `distutils`,
# removed from Python 3.12 -> setuptools provides a compatible shim. numpy: needed by pyspark.ml.
RUN pip install --no-cache-dir "delta-spark==3.2.1" "kafka-python>=2.1" matplotlib networkx setuptools numpy

WORKDIR /workspace
