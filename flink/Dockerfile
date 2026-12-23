# Flink 1.20 + PyFlink + Kafka SQL connector
FROM flink:1.20.0-scala_2.12-java11

RUN apt-get update -y \
 && apt-get install -y --no-install-recommends python3 python3-pip python3-dev curl \
 && rm -rf /var/lib/apt/lists/* \
 && ln -sf /usr/bin/python3 /usr/bin/python

RUN pip3 install --no-cache-dir apache-flink==1.20.0 redis==5.2.1

# Kafka connector for the Table/SQL and DataStream APIs
RUN curl -fsSL -o /opt/flink/lib/flink-sql-connector-kafka-3.3.0-1.20.jar \
    https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.3.0-1.20/flink-sql-connector-kafka-3.3.0-1.20.jar

# /opt/flink/checkpoints is the mount point of the flink-checkpoints volume; owned by flink so the job can write
RUN mkdir -p /opt/flink/jobs /opt/flink/checkpoints \
 && chown -R flink:flink /opt/flink/jobs /opt/flink/checkpoints
