# 기준선: normal · peak (튜닝 없음)

모든 Kafka·클라이언트 설정은 기본값이다. 기본값에서 바꾼 값은 [docs/config.md](../docs/config.md) 에 있다.
측정은 `python3 scripts/snapshot.py --window <구간>` 으로 했다(Prometheus 질의, 5초 스크레이프).

기준선은 두 번 쟀다. **앞으로 실험의 비교 대상은 2회차(Docker CPU 6개)다.** 1회차(CPU 4개)는 아래 [1회차](#1회차-docker-cpu-4개-2026-12-08)에 그대로 남긴다.

## 2회차: Docker CPU 6개 (2026-12-09)

### 조건

- 환경: MacBook Apple M2 (8코어, 16GB). **Docker 할당 메모리 8GB, CPU 6개**
- 구성: 1회차와 같다. Kafka 4.4.0 3노드(combined KRaft, 힙 1GB), 토픽 6파티션·RF 3, 컨슈머 1대, `make clean` 후 기동, 컨테이너 제한 없음
- 측정 구간
  - normal: 07:16–07:21 UTC (기동 3분 뒤부터 5분)
  - peak 유지: 07:28:45 이전 3분. 07:29 에 Docker VM 전체가 몇 초 멈춰서([아래](#0729-멈춤)) 그 뒤 구간은 따로 적었다

### 결과

| 항목 | normal | peak 유지 (멈춤 전 3분) | peak 유지 4분 (멈춤 포함) |
|---|---|---|---|
| 목표 / 실제 합계 (건/s) | 7,550 / 7,550 | 46,000 / 45,961 | 46,000 / 46,000 |
| 브로커 유입 (리더 기준) | 7,559 msg/s, 2.5 MB/s | | 46,057 msg/s, 20.4 MB/s |
| 집계기 처리 (건/s) | 352 | | 4,048 |
| 생성기 버림 / 발행 실패 | 0 / 0 | 0 / 0 | 0 / 0 |
| **pos 종단 지연 p50 / p99** | 7 ms / 72 ms | 11 ms / 449 ms | 16 ms / 3.79 s |
| **online 종단 지연 p50 / p99** | 537 ms / 994 ms | 751 ms / **3.50 s** | 812 ms / 9.19 s |
| Debezium ms behind source 최대 | 94 ms | **1,286 ms** | 4,164 ms |
| 브로커 CPU (코어, 3대 각각) | 0.41 / 0.40 / 0.43 | 0.67 / 0.69 / 0.71 | 0.71 / 0.71 / 0.73 |
| generator / kafka-connect / postgres / aggregator CPU | 0.16 / 0.06 / 0.10 / 0.08 | 0.34 / 0.32 / 0.37 / 0.18 | 0.39 / 0.38 / 0.39 / 0.19 |
| 전체 CPU 합계 | 1.72 | 3.34 (할당 6코어 중) | 3.58 |
| 요청 핸들러 유휴율 최소 | 99% | 98% | 95% |
| Produce TotalTime p99 최대 | 22 ms | 37 ms | 44 ms |
| UnderReplicatedPartitions 최대 | 0 | 0 | 0 |
| 컨슈머 lag 합계 최대 | 603 | 5,960 | 18,050 |
| 컨슈머 poll-idle-ratio 최소 | 42% | 19% | 15% |
| 싱크 쓰기 p99 | 5 ms | 13 ms | 18 ms |

- 브로커 데이터 디렉터리: 피크 직후 브로커당 약 2.96 GB (1회차와 같음)
- 정합성 검사(`make verify`, 07:34 이전 구간): online·pos 모두 2,000개 브랜드 일치 (online qty 1,725,136, pos qty 2,003,736)

### 1회차(CPU 4개)와 비교

| 항목 (peak 유지) | CPU 4개 | CPU 6개 (멈춤 전) |
|---|---|---|
| online p99 | 29.68 s | 3.50 s |
| Debezium ms behind source 최대 | 21,870 ms | 1,286 ms |
| pos p99 | 1.32 s | 449 ms |
| kafka-connect / postgres CPU | 0.37 / 0.40 | 0.32 / 0.37 |
| 전체 CPU 합계 / 할당 | 3.22 / 4 | 3.34 / 6 |

**CPU 를 늘리자 CDC 지연이 약 10분의 1로 줄었다.** kafka-connect·postgres 가 쓰는 CPU 는 거의 같았다. 1회차의 30초 지연은 Debezium 자체의 한계라기보다, 할당 4코어 중 3.2코어가 쓰이던 상황의 CPU 경합(Debezium 스레드가 제때 실행되지 못함) 때문이었을 가능성이 크다. 1회차 관찰 1번의 "Debezium 처리 방식이 의심된다"는 이 결과로 약해졌다. 다만 원인을 직접 확인하지는 않았다. 확인은 [O9](O9-cpu-contention.md) 실험으로 한다.

그래도 online 은 여전히 pos 보다 수 초 느리다(p99 3.5 s vs 0.45 s). 평소에도 약 0.5초 차이가 나는데, Debezium 기본 `poll.interval.ms=500` 과 맞는다(확인 안 함).

### 07:29 멈춤

피크 유지 중 07:29:00 에 여러 JVM 이 동시에 멈췄다.

| 컨테이너 | 그 15초 동안 GC 시간 |
|---|---|
| generator | 7.22 s (G1 Young) |
| kafka-connect | 2.77 s |
| kafka-1 | 0.65 s |

- 영향: 생성기 일정이 9만 건 넘게 밀렸다가 따라잡았다(버림 0). 그 여파로 lag 18,050, pos p99 최대 8.2 s, online p99 최대 9.8 s 까지 튀었다. 대시보드에서 07:29 의 튀는 지점이 이것이다.
- 원인 추정: 서로 다른 JVM 이 같은 순간 멈춘 것으로 보아 각 앱이 아니라 Docker VM 전체가 멈춘 것으로 보인다. 측정 직후 맥 스왑이 5.1GB 중 4.3GB 사용 중이었다. 호스트 메모리 압박으로 VM 메모리가 스왑된 것으로 추정하지만 확인하지 않았다.
- 실험 때 주의: 이 노트북에서는 이런 멈춤이 실험 결과에 섞일 수 있다. 다른 앱(IDE 등)을 닫고 재고, GC 시간 패널로 멈춤 여부를 먼저 확인한다.

### 관찰 (2회차 기준, 튜닝하지 않음)

1. **CDC 경로가 여전히 가장 느리다.** 다만 CPU 6개에서는 피크에도 p99 3.5 초 수준으로 따라간다.
2. **컨슈머 1대는 여유가 적다.** poll-idle-ratio 19%, 멈춤 한 번에 lag 이 18,000 까지 쌓였다가 피크가 끝나서야 빠졌다.
3. **브로커는 여유가 있다.** 브로커당 0.7 코어, 핸들러 유휴율 95% 이상, URP 0.
4. **디스크**는 1회차와 같다(아래 1회차 관찰 4).

### 기능 점검

- `make consumers N=3`: 컨슈머 3대가 12개 파티션(두 토픽 × 6)을 4개씩 나눠 맡았다. `make consumers N=1` 로 되돌렸다.
- `docker-compose.limits.yml` 병합(`docker compose -f docker-compose.yml -f docker-compose.limits.yml up -d`): 제한이 적용되고, normal 부하에서 3분 동안 OOM·재시작 없이 흐름이 이어졌다. **피크에서는 아직 돌려 보지 않았다.** Grafana 가 평소 300MiB 남짓을 써서 제한 384MiB 에 가깝다.

---

## 1회차: Docker CPU 4개 (2026-12-08)

### 조건

- 측정일: 2026-12-08 (UTC 06:18–06:32)
- 환경: MacBook Apple M2 (8코어, 16GB), Docker Desktop 4.x (엔진 24.0.6)
- **Docker 할당: 메모리 8GB, CPU 4개.**
- 구성: Kafka 4.4.0 3노드(combined KRaft, 힙 1GB), 토픽 6파티션·RF 3, 컨슈머 1대, 깨끗한 상태(`make clean` 후 기동)
- 메시지 크기: app 약 190B, ads·pos 약 230B, orders.cdc 약 4.5KB, inventory.cdc 약 3.7KB (CDC 는 메시지마다 스키마 포함)

| 프로필 | 측정 구간 |
|---|---|
| normal | 기동 3분 뒤부터 5분 (06:18–06:23) |
| peak | 피크 유지 구간 4분 (06:28–06:32). 피크 유량 = README 표의 피크 가정값 |

### 결과

#### 처리량 (건/초)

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

#### 종단 지연 (event time → 결과 DB 커밋)

| 채널 | normal p50 | normal p99 | peak p50 | peak p99 | peak 1분 p99 최대 |
|---|---|---|---|---|---|
| pos (Kafka 직행) | 7 ms | 75 ms | 50 ms | 1.32 s | 1.86 s |
| online (DB → Debezium → Kafka) | 552 ms | 992 ms | **13.75 s** | **29.68 s** | 29.80 s |

#### CPU (코어, 구간 평균 / 30초 최대)

| 컨테이너 | normal | peak |
|---|---|---|
| kafka-1 / 2 / 3 | 0.34 / 0.34 / 0.34 (최대 0.40) | 0.58 / 0.59 / 0.59 (최대 0.64) |
| aggregator (컨슈머) | 0.07 (0.09) | 0.18 (0.21) |
| generator | 0.14 (0.19) | 0.45 (0.58) |
| kafka-connect (Debezium) | 0.05 | 0.37 (0.42) |
| postgres | 0.09 | 0.40 (0.48) |
| 전체 합계 | 1.42 | 3.22 (할당 4코어 중) |

#### 그 밖의 신호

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

### 관찰: 이 노트북에서 처음 막히는 지점 (튜닝하지 않음)

1. **CDC 경로가 먼저 밀린다.** 피크에서 Debezium 이 원천보다 최대 22초 뒤처졌고, online 종단 지연 p99 가 30초까지 늘었다. 같은 시점 Kafka 직행 POS 경로는 p99 1.3초였다. Connect CPU 는 0.37 코어, Postgres 는 0.40 코어로 CPU 를 다 쓰지 않았다. 브로커도 한가했다(핸들러 유휴 97%). 그래서 Debezium 커넥터 하나의 처리 방식(태스크 1개, 기본 `max.batch.size`·`poll.interval.ms`·큐 크기)이나 스키마 포함 JSON 변환 비용 쪽이 의심된다. 원인은 아직 확인하지 않았다.
2. **컨슈머 1대는 여유가 거의 없다.** 피크에서 poll-idle-ratio 가 12% 까지 내려갔다. 처리 시간 대부분이 싱크 트랜잭션 대기다(CPU 0.18 코어, 싱크 p99 24ms). 유량이 조금만 더 늘거나 싱크가 느려지면 lag 이 쌓일 것으로 보인다.
3. **브로커는 README 피크 유량에서 여유가 있다.** 브로커당 0.6 코어, 유휴율 97% 이상, URP 0 이었다. 다만 전체 CPU 합계가 할당 4코어 중 3.2코어라, `MULTIPLIER` 를 올리면 브로커보다 Docker VM CPU 가 먼저 찰 가능성이 크다.
4. **디스크.** 보존 1시간은 사실상 적용되지 않고, 파티션당 용량 상한이 보존 기간을 정한다. 지운 세그먼트는 `log.segment.delete.delay.ms`(기본 60초) 동안 남는다. 그래서 피크 때 실사용량이 상한 합계(약 1.7GB/브로커)를 넘어 약 3GB/브로커까지 갔다. 큰 메시지 실험(O8)은 `MULTIPLIER`·`STREAMS` 로 유량을 줄여야 한다. 그대로 두면 디스크를 빠르게 채운다(10KB × 5,000/s = 50MB/s).

### 부수 관찰 (기능 점검 중)

- 브로커 2 를 40초 정지 후 재시작(`make broker-restart N=2 WAIT=40`): URP 최대 80, 재시작 약 10초 뒤 0. 생성기 발행 실패 0 (기본 `acks=all`, `min.insync.replicas=1`). 재시작 직후 리더 수가 kafka-1 45 / kafka-2 12 / kafka-3 54 로 치우쳤다. 기본 `leader.imbalance.check.interval.seconds=300` 이 지나면 다시 고르게 될 것으로 보이는데, 아직 확인하지 않았다.
- online 지연 p50 이 평소에도 약 0.55초인 것은 Debezium 기본 `poll.interval.ms=500` 과 맞아 보인다. 이것도 아직 확인하지 않았다.

## 다음에 다시 측정할 때

- 다른 앱을 닫고, 피크를 더 길게(`PEAK_HOLD_SEC=900`) 걸어 CDC 지연이 수렴하는지 확인
- 제한 파일을 병합한 상태로 피크 한 번
