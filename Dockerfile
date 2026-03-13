FROM apache/spark:4.1.1-python3

ENV DELTA_VERSION=4.1.0
ENV ICEBERG_VERSION=1.10.1
ENV UC_VERSION=0.4.0
ENV SCALA_VERSION=2.13
ENV SPARK_VERSION=4.1.1
ENV COMMONS_POOL_VERSION=2.13.1
ENV KAFKA_CLIENTS_VERSION=4.1.1

ENV PYTHONHASHSEED=1

# Switch to root for installation tasks
USER root

# Download required JARs for Delta, Iceberg, Kafka and Unity Catalog
RUN curl -fsSL https://repo1.maven.org/maven2/io/delta/delta-spark_${SCALA_VERSION}/${DELTA_VERSION}/delta-spark_${SCALA_VERSION}-${DELTA_VERSION}.jar \
    -o ${SPARK_HOME}/jars/delta-spark_${SCALA_VERSION}-${DELTA_VERSION}.jar && \
    curl -fsSL https://repo1.maven.org/maven2/io/delta/delta-storage/${DELTA_VERSION}/delta-storage-${DELTA_VERSION}.jar \
    -o ${SPARK_HOME}/jars/delta-storage-${DELTA_VERSION}.jar && \
    curl -fsSL https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-4.0_${SCALA_VERSION}/${ICEBERG_VERSION}/iceberg-spark-runtime-4.0_${SCALA_VERSION}-${ICEBERG_VERSION}.jar \
    -o ${SPARK_HOME}/jars/iceberg-spark-runtime-4.0_${SCALA_VERSION}-${ICEBERG_VERSION}.jar && \
    curl -fsSL https://repo1.maven.org/maven2/io/unitycatalog/unitycatalog-spark_${SCALA_VERSION}/${UC_VERSION}/unitycatalog-spark_${SCALA_VERSION}-${UC_VERSION}.jar \
    -o ${SPARK_HOME}/jars/unitycatalog-spark_${SCALA_VERSION}-${UC_VERSION}.jar && \
    curl -fsSL https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/${COMMONS_POOL_VERSION}/commons-pool2-${COMMONS_POOL_VERSION}.jar \
    -o ${SPARK_HOME}/jars/commons-pool2-${COMMONS_POOL_VERSION}.jar && \
    curl -fsSL https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/${KAFKA_CLIENTS_VERSION}/kafka-clients-${KAFKA_CLIENTS_VERSION}.jar \
    -o ${SPARK_HOME}/jars/kafka-clients-${KAFKA_CLIENTS_VERSION}.jar && \
    curl -fsSL https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_${SCALA_VERSION}/${SPARK_VERSION}/spark-token-provider-kafka-0-10_${SCALA_VERSION}-${SPARK_VERSION}.jar \
    -o ${SPARK_HOME}/jars/spark-token-provider-kafka-0-10_${SCALA_VERSION}-${SPARK_VERSION}.jar && \
    curl -fsSL https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_${SCALA_VERSION}/${SPARK_VERSION}/spark-sql-kafka-0-10_${SCALA_VERSION}-${SPARK_VERSION}.jar \
    -o ${SPARK_HOME}/jars/spark-sql-kafka-0-10_${SCALA_VERSION}-${SPARK_VERSION}.jar && \
    curl -fsSL https://repo1.maven.org/maven2/org/apache/spark/spark-hive_${SCALA_VERSION}/${SPARK_VERSION}/spark-hive_${SCALA_VERSION}-${SPARK_VERSION}.jar \
    -o ${SPARK_HOME}/jars/spark-hive_${SCALA_VERSION}-${SPARK_VERSION}.jar

# Install Python dependencies using uv with locked versions
COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv
COPY pyproject.toml uv.lock /tmp/
RUN uv pip install --system --no-cache -r /tmp/pyproject.toml && \
    rm /tmp/pyproject.toml /tmp/uv.lock

# Create necessary directories and set permissions
RUN mkdir -p /data/warehouse \
    /data/catalogs \
    /tests \
    ${SPARK_HOME}/logs && \
    chown -R spark:spark /data /tests ${SPARK_HOME}/work-dir ${SPARK_HOME}/logs

# Switch back to spark user for runtime
USER spark

# Set working directory
WORKDIR /opt/spark/work-dir

# Use the official image's entrypoint
# ENTRYPOINT and CMD are inherited from the base image
