FROM debian:12-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
    openjdk-17-jre-headless curl ca-certificates bash tini procps netcat-traditional python3 python3-pip \
 && pip install --break-system-packages requests \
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
ENV PATH=/opt/spark/bin:$PATH

RUN mkdir -p /opt/spark/apps /opt/spark/conf

WORKDIR /opt/spark
ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["bash"]
