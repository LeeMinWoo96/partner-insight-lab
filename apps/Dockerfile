# syntax=docker/dockerfile:1
FROM gradle:9.9.3-jdk21-noble AS build
WORKDIR /src
COPY settings.gradle.kts build.gradle.kts ./
RUN --mount=type=cache,target=/home/gradle/.gradle gradle --no-daemon -q dependencies > /dev/null
COPY src ./src
RUN --mount=type=cache,target=/home/gradle/.gradle gradle --no-daemon -q installDist

FROM eclipse-temurin:21-jre-noble
ADD --chmod=644 --checksum=sha256:0ad843261c567d1924a017d542e14c40f2afff523d940c25ee000742fde4b3a9 \
    https://github.com/prometheus/jmx_exporter/releases/download/1.7.0/jmx_prometheus_javaagent-1.7.0.jar \
    /opt/jmx/jmx_prometheus_javaagent.jar
COPY --from=build /src/build/install/app /opt/app
COPY entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh
# 9404: JMX exporter (Kafka 클라이언트 + JVM 지표), 9405: 앱 지표
EXPOSE 9404 9405
ENTRYPOINT ["/entrypoint.sh"]
