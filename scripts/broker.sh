#!/usr/bin/env bash
# 브로커 1대 정지·재시작 (O2, O7용)
#   scripts/broker.sh stop 2            # SIGTERM 정상 종료
#   scripts/broker.sh kill 2            # SIGKILL 강제 종료 (장애 모사)
#   scripts/broker.sh start 2
#   scripts/broker.sh restart 2 [초]    # 정지 → N초(기본 30) 대기 → 시작
#   scripts/broker.sh bounce 2 [초]     # 강제 종료 → N초 대기 → 시작
set -euo pipefail
cmd=${1:?usage: broker.sh stop|kill|start|restart|bounce N [seconds]}
n=${2:?broker number 1-3}
wait=${3:-30}
svc="kafka-$n"
ts() { date '+%H:%M:%S'; }
case "$cmd" in
  stop)    echo "$(ts) stop $svc";  docker compose stop "$svc" ;;
  kill)    echo "$(ts) kill $svc";  docker compose kill -s SIGKILL "$svc" ;;
  start)   echo "$(ts) start $svc"; docker compose start "$svc" ;;
  restart) echo "$(ts) stop $svc";  docker compose stop "$svc"; sleep "$wait"; echo "$(ts) start $svc"; docker compose start "$svc" ;;
  bounce)  echo "$(ts) kill $svc";  docker compose kill -s SIGKILL "$svc"; sleep "$wait"; echo "$(ts) start $svc"; docker compose start "$svc" ;;
  *) echo "unknown command $cmd" >&2; exit 2 ;;
esac
