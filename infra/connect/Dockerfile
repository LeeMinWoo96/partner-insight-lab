# syntax=docker/dockerfile:1
# Debezium Connect 이미지(Kafka Connect + Debezium 커넥터)에 JMX exporter 에이전트만 추가한다.
ARG DEBEZIUM_VERSION=3.7.1.Final
FROM quay.io/debezium/connect:${DEBEZIUM_VERSION}
USER root
ADD --chmod=644 --checksum=sha256:0ad843261c567d1924a017d542e14c40f2afff523d940c25ee000742fde4b3a9 \
    https://github.com/prometheus/jmx_exporter/releases/download/1.7.0/jmx_prometheus_javaagent-1.7.0.jar \
    /opt/jmx/jmx_prometheus_javaagent.jar
USER kafka
