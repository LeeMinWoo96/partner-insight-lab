#!/bin/sh
# 사용법: generator | aggregator | verify
set -e
MODE=${1:-generator}
AGENT=""
if [ "$MODE" != "verify" ]; then
  AGENT="-javaagent:/opt/jmx/jmx_prometheus_javaagent.jar=9404:/etc/jmx/kafka-client.yml"
fi
export JAVA_OPTS="$AGENT ${JAVA_OPTS:-}"
exec /opt/app/bin/app "$MODE"
