# Spark is used only to run Iceberg table maintenance (rewrite_data_files, expire_snapshots,
# remove_orphan_files) on variant C, because Flink SQL has no Iceberg maintenance procedures.
# It is started on demand (compose profile "maintenance") and is not part of any write measurement.
FROM docker.io/apache/spark:4.0.5-scala2.13-java17-python3-ubuntu

ARG MAVEN=https://repo1.maven.org/maven2
ARG ICEBERG_VERSION=1.12.0

USER root
RUN set -eux; \
    fetch() { \
      url="$1"; out="/opt/spark/jars/$(basename "$url")"; \
      curl -fsSL "$url" -o "$out"; \
      echo "$(curl -fsSL "$url.sha1")  $out" | sha1sum -c -; \
    }; \
    fetch "$MAVEN/org/apache/iceberg/iceberg-spark-runtime-4.0_2.13/$ICEBERG_VERSION/iceberg-spark-runtime-4.0_2.13-$ICEBERG_VERSION.jar"; \
    fetch "$MAVEN/org/apache/iceberg/iceberg-aws-bundle/$ICEBERG_VERSION/iceberg-aws-bundle-$ICEBERG_VERSION.jar"
USER spark
