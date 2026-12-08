#!/bin/bash
# 실습 토픽을 만든다. 값의 이유는 docs/config.md "토픽" 절 참고.
# 형식: 토픽 파티션수 retention.bytes(파티션당)
set -euo pipefail
BOOTSTRAP=${BOOTSTRAP:-kafka-1:9092,kafka-2:9092,kafka-3:9092}
KT=/opt/kafka/bin/kafka-topics.sh

RF=${TOPIC_REPLICATION_FACTOR:-3}
RETENTION_MS=${TOPIC_RETENTION_MS:-3600000}      # 1시간
SEGMENT_BYTES=${TOPIC_SEGMENT_BYTES:-8388608}   # 8MiB
MB=1048576

# 파티션당 용량 상한. 집계기가 읽는 토픽(orders.cdc, pos.sales)만 크게 둔다.
# 브로커당 최대 ≈ 6×(32×3 + 64 + 128)MB ≈ 1.7GB, 3대 ≈ 5.2GB (docs/config.md "디스크 예산")
topics=(
  "app.events     6 $((32*MB))"
  "pos.sales      6 $((64*MB))"
  "ads.events     6 $((32*MB))"
  "orders.cdc     6 $((128*MB))"
  "inventory.cdc  6 $((32*MB))"
)

for line in "${topics[@]}"; do
  read -r name partitions retention_bytes <<<"$line"
  $KT --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
    --topic "$name" --partitions "$partitions" --replication-factor "$RF" \
    --config retention.ms="$RETENTION_MS" \
    --config retention.bytes="$retention_bytes" \
    --config segment.bytes="$SEGMENT_BYTES"
done
$KT --bootstrap-server "$BOOTSTRAP" --describe --topic 'app.events|pos.sales|ads.events|orders.cdc|inventory.cdc' | grep -v '^\s*Topic: .*Partition:' || true
