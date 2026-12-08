# 기준선: normal · peak (튜닝 없음)

모든 Kafka·클라이언트 설정은 기본값이다. 기본값에서 바꾼 값은 [docs/config.md](../docs/config.md) 에 있다.
측정은 `python3 scripts/snapshot.py --window <구간>` 으로 했다(Prometheus 질의, 5초 스크레이프).

## 조건

- 측정일: 2026-12-08 (UTC 06:18–06:32)
- 환경: MacBook Apple M2 (8코어, 16GB), Docker Desktop 4.x (엔진 24.0.6)
- **Docker 할당: 메모리 8GB, CPU 4개.** 브리프에서 계획한 10GB/6CPU 보다 작다. 할당을 바꾸면 다시 측정한다
- 구성: Kafka 4.4.0 3노드(combined KRaft, 힙 1GB), 토픽 6파티션·RF 3, 컨슈머 1대, 깨끗한 상태(`make clean` 후 기동)
- 메시지 크기: app 약 190B, ads·pos 약 230B, orders.cdc 약 4.5KB, inventory.cdc 약 3.7KB (CDC 는 메시지마다 스키마 포함)

| 프로필 | 측정 구간 |
|---|---|
| normal | 기동 3분 뒤부터 5분 (06:18–06:23) |
| peak | 피크 유지 구간 4분 (06:28–06:32). 피크 유량 = README 표의 피크 가정값 |

## 결과

### 처리량 (건/초)

| 스트림 | normal 목표 | normal 실제 | peak 목표 | peak 실제 |
|---|---|---|---|---|
| app.events | 5,000 | 5,000 | 30,000 | 30,002 |
| ads.events | 2,000 | 2,000 | 10,000 | 10,001 |
| pos.sales | 300 | 300 | 3,000 | 3,000 |
| orders (DB → orders.cdc) | 50 | 50 | 1,000 | 1,000 |
| inventory (DB → inventory.cdc) | 200 | 200 | 2,000 | 2,000 |
| **합계** | 7,550 | 7,550 | 46,000 | 46,003 |
| 브로커 유입 (리더 기준) | | 7,554 msg/s, 2.5 MB/s | | 45,857 msg/s, 19.6 MB/s |
| 집계기 처리 | | 352 건/s | | 3,991 건/s |

생성기는 두 프로필 모두 목표를 따라갔다: 버림 0, 발행 실패 0, 생성기 CPU 0.14 → 0.45 코어. **생성기는 병목이 아니다.**

### 종단 지연 (event time → 결과 DB 커밋)

| 채널 | normal p50 | normal p99 | peak p50 | peak p99 | peak 1분 p99 최대 |
|---|---|---|---|---|---|
| pos (Kafka 직행) | 7 ms | 75 ms | 50 ms | 1.32 s | 1.86 s |
| online (DB → Debezium → Kafka) | 552 ms | 992 ms | **13.75 s** | **29.68 s** | 29.80 s |

### CPU (코어, 구간 평균 / 30초 최대)

| 컨테이너 | normal | peak |
|---|---|---|
| kafka-1 / 2 / 3 | 0.34 / 0.34 / 0.34 (최대 0.40) | 0.58 / 0.59 / 0.59 (최대 0.64) |
| aggregator (컨슈머) | 0.07 (0.09) | 0.18 (0.21) |
| generator | 0.14 (0.19) | 0.45 (0.58) |
| connect (Debezium) | 0.05 | 0.37 (0.42) |
| postgres | 0.09 | 0.40 (0.48) |
| 전체 합계 | 1.42 | 3.22 (할당 4코어 중) |

### 그 밖의 신호

| 신호 | normal | peak |
|---|---|---|
| 요청 핸들러 유휴율 최소 | 99% | 97% |
| 네트워크 프로세서 유휴율 최소 | 100% | 100% |
| Produce TotalTime p99 최대 | 24 ms | 87 ms |
| UnderReplicatedPartitions 최대 | 0 | 0 |
| 컨슈머 lag 합계 최대 | 533 | 5,072 |
| 컨슈머 poll-idle-ratio 최소 | 40% | 12% |
| 싱크 쓰기 p99 | 5 ms | 24 ms |
| Debezium MilliSecondsBehindSource 최대 | 228 ms | 21,870 ms |
| 브로커 데이터 디렉터리 (실사용) | - | 피크 직후 약 3.0 GB/브로커 |

정합성 검사(`make verify`, 피크가 끝난 뒤 06:35 이전 구간): online·pos 모두 2,000개 브랜드 일치 (online qty 1,716,668, pos qty 1,978,306).

## 관찰: 이 노트북에서 처음 막히는 지점 (튜닝하지 않음)

1. **CDC 경로가 먼저 밀린다.** 피크에서 Debezium 이 원천보다 최대 22초 뒤처졌고, online 종단 지연 p99 가 30초까지 늘었다. 같은 시점 Kafka 직행 POS 경로는 p99 1.3초였다. Connect CPU 는 0.37 코어, Postgres 는 0.40 코어로 CPU 를 다 쓰지 않았다. 브로커도 한가했다(핸들러 유휴 97%). 그래서 Debezium 커넥터 하나의 처리 방식(태스크 1개, 기본 `max.batch.size`·`poll.interval.ms`·큐 크기)이나 스키마 포함 JSON 변환 비용 쪽이 의심된다. 원인은 아직 확인하지 않았다.
2. **컨슈머 1대는 여유가 거의 없다.** 피크에서 poll-idle-ratio 가 12% 까지 내려갔다. 처리 시간 대부분이 싱크 트랜잭션 대기다(CPU 0.18 코어, 싱크 p99 24ms). 유량이 조금만 더 늘거나 싱크가 느려지면 lag 이 쌓일 것으로 보인다.
3. **브로커는 README 피크 유량에서 여유가 있다.** 브로커당 0.6 코어, 유휴율 97% 이상, URP 0 이었다. 다만 전체 CPU 합계가 할당 4코어 중 3.2코어라, `MULTIPLIER` 를 올리면 브로커보다 Docker VM CPU 가 먼저 찰 가능성이 크다.
4. **디스크.** 보존 1시간은 사실상 적용되지 않고, 파티션당 용량 상한이 보존 기간을 정한다. 지운 세그먼트는 `log.segment.delete.delay.ms`(기본 60초) 동안 남는다. 그래서 피크 때 실사용량이 상한 합계(약 1.7GB/브로커)를 넘어 약 3GB/브로커까지 갔다. 큰 메시지 실험(O8)은 `MULTIPLIER`·`STREAMS` 로 유량을 줄여야 한다. 그대로 두면 디스크를 빠르게 채운다(10KB × 5,000/s = 50MB/s).

## 부수 관찰 (기능 점검 중)

- 브로커 2 를 40초 정지 후 재시작(`make broker-restart N=2 WAIT=40`): URP 최대 80, 재시작 약 10초 뒤 0. 생성기 발행 실패 0 (기본 `acks=all`, `min.insync.replicas=1`). 재시작 직후 리더 수가 kafka-1 45 / kafka-2 12 / kafka-3 54 로 치우쳤다. 기본 `leader.imbalance.check.interval.seconds=300` 이 지나면 다시 고르게 될 것으로 보이는데, 아직 확인하지 않았다.
- online 지연 p50 이 평소에도 약 0.55초인 것은 Debezium 기본 `poll.interval.ms=500` 과 맞아 보인다. 이것도 아직 확인하지 않았다.

## 다음에 다시 측정할 때

- Docker 할당을 10GB/6CPU 로 바꾼 뒤 같은 조건으로 재측정
- 피크를 더 길게(`PEAK_HOLD_SEC=900`) 걸어 CDC 지연이 수렴하는지, 계속 늘어나는지 확인
