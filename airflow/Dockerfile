FROM apache/airflow:2.9.3-python3.11

USER root
RUN apt-get update && apt-get install -y --no-install-recommends \
    openjdk-17-jre-headless curl ca-certificates \
    gcc g++ make libkrb5-dev krb5-user python3-dev libffi-dev \
 && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV SPARK_VERSION=3.5.1
RUN curl -fsSL -o /tmp/spark.tgz \
    https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop3.tgz \
 && tar -xzf /tmp/spark.tgz -C /opt \
 && ln -s /opt/spark-${SPARK_VERSION}-bin-hadoop3 /opt/spark \
 && rm /tmp/spark.tgz

ENV SPARK_HOME=/opt/spark
ENV SPARK_CONF_DIR=/opt/spark/conf
ENV PYSPARK_PYTHON=/usr/bin/python3
ENV PATH="$PATH:/opt/spark/bin"

RUN mkdir -p /opt/spark/conf && chown -R airflow:root /opt/spark
RUN mkdir -p /opt/jars \
 && curl -fL https://repo1.maven.org/maven2/mysql/mysql-connector-java/8.0.29/mysql-connector-java-8.0.29.jar \
      -o /opt/jars/mysql-connector-java-8.0.29.jar \
 && chown -R airflow:root /opt/jars

USER airflow
COPY --chown=airflow:root requirements.txt /requirements.txt
RUN pip install --no-cache-dir \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.9.3/constraints-3.11.txt" \
  -r /requirements.txt
