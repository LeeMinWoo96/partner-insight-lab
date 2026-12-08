# syntax=docker/dockerfile:1
# 공식 Apache Kafka 이미지에 Prometheus JMX exporter 에이전트만 추가한다.
ARG KAFKA_VERSION=4.4.0
FROM apache/kafka:${KAFKA_VERSION}
ADD --chmod=644 --checksum=sha256:0ad843261c567d1924a017d542e14c40f2afff523d940c25ee000742fde4b3a9 \
    https://github.com/prometheus/jmx_exporter/releases/download/1.7.0/jmx_prometheus_javaagent-1.7.0.jar \
    /opt/jmx/jmx_prometheus_javaagent.jar
