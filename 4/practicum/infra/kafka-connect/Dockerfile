FROM confluentinc/cp-kafka-connect:7.6.0

USER root

RUN microdnf install -y curl tar gzip && microdnf clean all

ENV DEBEZIUM_VERSION=2.7.3.Final
RUN mkdir -p /usr/share/confluent-hub-components/debezium-connector-postgres && \
    curl -sSL https://repo1.maven.org/maven2/io/debezium/debezium-connector-postgres/${DEBEZIUM_VERSION}/debezium-connector-postgres-${DEBEZIUM_VERSION}-plugin.tar.gz \
    | tar xz -C /usr/share/confluent-hub-components/debezium-connector-postgres --strip-components=1

COPY jmx_prometheus_javaagent-0.15.0.jar /opt/
COPY kafka-connect.yml /opt/

USER appuser
