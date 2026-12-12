# Flink 2.2 with both table-format connectors. Jars come from Maven Central and are
# checked against the published SHA-1 files.
FROM docker.io/apache/flink:2.2.2-java17

ARG MAVEN=https://repo1.maven.org/maven2
ARG PAIMON_VERSION=2.1.1
ARG ICEBERG_VERSION=1.12.0
ARG KAFKA_CONNECTOR_VERSION=5.1.0-2.2
ARG HADOOP_VERSION=3.4.3

USER root
RUN set -eux; \
    fetch() { \
      url="$1"; out="/opt/flink/lib/$(basename "$url")"; \
      curl -fsSL "$url" -o "$out"; \
      echo "$(curl -fsSL "$url.sha1")  $out" | sha1sum -c -; \
    }; \
    fetch "$MAVEN/org/apache/paimon/paimon-flink-2.2/$PAIMON_VERSION/paimon-flink-2.2-$PAIMON_VERSION.jar"; \
    fetch "$MAVEN/org/apache/paimon/paimon-s3/$PAIMON_VERSION/paimon-s3-$PAIMON_VERSION.jar"; \
    fetch "$MAVEN/org/apache/paimon/paimon-iceberg/$PAIMON_VERSION/paimon-iceberg-$PAIMON_VERSION.jar"; \
    fetch "$MAVEN/org/apache/iceberg/iceberg-flink-runtime-2.2/$ICEBERG_VERSION/iceberg-flink-runtime-2.2-$ICEBERG_VERSION.jar"; \
    fetch "$MAVEN/org/apache/iceberg/iceberg-aws-bundle/$ICEBERG_VERSION/iceberg-aws-bundle-$ICEBERG_VERSION.jar"; \
    fetch "$MAVEN/org/apache/flink/flink-sql-connector-kafka/$KAFKA_CONNECTOR_VERSION/flink-sql-connector-kafka-$KAFKA_CONNECTOR_VERSION.jar"; \
    fetch "$MAVEN/org/apache/hadoop/hadoop-client-api/$HADOOP_VERSION/hadoop-client-api-$HADOOP_VERSION.jar"; \
    fetch "$MAVEN/org/apache/hadoop/hadoop-client-runtime/$HADOOP_VERSION/hadoop-client-runtime-$HADOOP_VERSION.jar"; \
    mkdir -p /flink-state /opt/pib && chown -R flink:flink /flink-state /opt/pib /opt/flink/lib
USER flink
