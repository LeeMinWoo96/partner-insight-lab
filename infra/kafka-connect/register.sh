#!/bin/sh
# Connect REST가 뜨길 기다렸다가 Debezium 커넥터를 등록(또는 설정 갱신)한다.
set -eu
CONNECT=${CONNECT_URL:-http://kafka-connect:8083}
FILE=${CONNECTOR_FILE:-/connector/shop-connector.json}
until curl -sf "$CONNECT/connectors" >/dev/null; do echo "waiting for connect..."; sleep 3; done
name=$(sed -n 's/.*"name": *"\([^"]*\)".*/\1/p' "$FILE" | head -1)
# config 부분만 PUT 하면 생성/갱신이 모두 된다
config=$(tr -d '\n' < "$FILE" | sed 's/.*"config": *\({.*}\) *}[[:space:]]*$/\1/')
echo "$config" | curl -sf -X PUT -H 'Content-Type: application/json' --data @- "$CONNECT/connectors/$name/config"
echo
sleep 5
curl -s "$CONNECT/connectors/$name/status"; echo
