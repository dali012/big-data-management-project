FROM eclipse-temurin:11-jre

ARG FLUME_VERSION=1.11.0
ARG HADOOP_VERSION=3.3.6

ENV FLUME_HOME=/opt/flume \
    HADOOP_HOME=/opt/hadoop \
    PATH=/opt/flume/bin:/opt/hadoop/bin:$PATH

RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    gettext-base \
    netcat-openbsd \
    procps \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

RUN curl -fsSL "https://downloads.apache.org/flume/${FLUME_VERSION}/apache-flume-${FLUME_VERSION}-bin.tar.gz" \
    | tar -xz -C /opt \
    && mv "/opt/apache-flume-${FLUME_VERSION}-bin" "$FLUME_HOME"

RUN curl -fsSL "https://downloads.apache.org/hadoop/common/hadoop-${HADOOP_VERSION}/hadoop-${HADOOP_VERSION}.tar.gz" \
    | tar -xz -C /opt \
    && mv "/opt/hadoop-${HADOOP_VERSION}" "$HADOOP_HOME"

COPY conf/flume-kafka-hdfs.conf.template /opt/flume/conf/flume-kafka-hdfs.conf.template
COPY entrypoint.sh /entrypoint.sh

RUN chmod +x /entrypoint.sh

ENTRYPOINT ["/entrypoint.sh"]
