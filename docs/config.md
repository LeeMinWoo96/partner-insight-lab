# 설정 기록: 기본값에서 바꾼 값

원칙: **기본값으로 시작한다.** 바꿔야만 돌아가는 값만 바꾸고, 바꾼 값은 여기 전부 남긴다.
여기 없는 Kafka·클라이언트 설정은 모두 기본값이다. 실험에서 바꾼 값은 각 `experiments/O#.md` 에 남기고, 끝나면 되돌린다.

버전: Kafka 4.4.0 (브로커·`kafka-clients` 같은 버전), Debezium 3.7.1.Final, Postgres 17.12, Prometheus 3.16.0, Grafana 13.3.2, JMX exporter 1.7.0, kafka-exporter 1.12.0, cAdvisor 0.61.1, Java 21

## 1. 브로커 (`docker-compose.yml` 의 `x-kafka-env`)

| 설정 | 값 | 이유 | 기본값 | 대안 |
|---|---|---|---|---|
| `process.roles` | `broker,controller` | KRaft 필수 값. 메모리 예산(약 10GB) 안에서 3노드를 돌리려고 브로커와 컨트롤러를 한 프로세스에 둔다(combined) | 없음 (필수) | 컨트롤러 3대 분리: 컨테이너 3개, 메모리 약 1.5GB 추가. 컨트롤러 부하가 브로커 지표에 섞이지 않는다 |
| `node.id` | 1, 2, 3 | KRaft 필수 | 없음 | - |
| `controller.quorum.voters` | `1@kafka-1:9093,...` | 정적 쿼럼. 노드가 고정이라 가장 단순하다 | 없음 | `controller.quorum.bootstrap.servers` (동적 쿼럼, 컨트롤러 추가·제거 가능) |
| `listeners` / `advertised.listeners` / `listener.security.protocol.map` | INTERNAL :9092, CONTROLLER :9093, EXTERNAL :9094 → 호스트 19092/29092/39092 | 컨테이너 사이(INTERNAL)와 맥 호스트(EXTERNAL)에서 모두 접속하려면 주소가 달라야 한다. 모두 PLAINTEXT | `PLAINTEXT://:9092` | 실습이라 TLS·인증 없음 |
| `controller.listener.names` | `CONTROLLER` | KRaft 필수 | 없음 | - |
| `inter.broker.listener.name` | `INTERNAL` | 리스너 이름을 바꿨으므로 지정 | `PLAINTEXT` | - |
| `log.dirs` | `/var/lib/kafka/data` | 이름 있는 볼륨에 두어 재시작해도 남게 | `/tmp/kraft-combined-logs` (이미지) | - |
| `log.retention.check.interval.ms` | `30000` | 디스크 여유가 작다. 피크 때 브로커당 약 20MB/s 가 들어오는데 기본 5분 주기면 용량 상한을 넘어 최대 약 6GB 가 더 쌓인다. 30초면 약 0.6GB | `300000` | 상한을 더 낮추거나, 디스크가 넉넉하면 기본값 |
| 힙 | `-Xmx1G -Xms1G` | 브리프 요구값이 `kafka-server-start.sh` 기본값과 같아서 따로 지정하지 않는다. `KAFKA_HEAP_OPTS` 를 환경 변수로 두면 컨테이너 안 CLI 도 1GB 를 잡는다 | 같음 | - |
| JMX exporter | `EXTRA_ARGS` 로 `-javaagent` | 지표 수집. `KAFKA_OPTS` 에 넣으면 `kafka-topics.sh` 같은 CLI 도 9404 포트에 에이전트를 띄우려다 실패한다 | 없음 | 원격 JMX 포트 + 별도 exporter 컨테이너 |
| `CLUSTER_ID` | 고정 문자열 | 3대가 같은 ID 로 저장소를 포맷해야 한다 | 없음 | - |

바꾸지 않았지만 실험에서 자주 볼 기본값 (`kafka-configs.sh --describe --all` 로 확인): `num.io.threads=8`, `num.network.threads=3`, `num.replica.fetchers=1`, `min.insync.replicas=1`, `default.replication.factor=1`, `num.partitions=1`, `auto.create.topics.enable=true`, `replica.lag.time.max.ms=30000`, `message.max.bytes=1048588`, `compression.type=producer`, `unclean.leader.election.enable=false`, `group.coordinator.rebalance.protocols=classic,consumer,streams`

## 2. 토픽 (`infra/kafka/create-topics.sh`)

| 설정 | 값 | 이유 | 기본값 | 대안 |
|---|---|---|---|---|
| 파티션 수 | 6 (모든 토픽) | 생성할 때 꼭 정해야 하는 값. 브로커 3대에 리더가 2개씩 고르게 가고, 컨슈머를 6대까지 늘려 볼 수 있다(O4) | `num.partitions=1` | 토픽 유량에 맞춰 다르게 (O4 에서 측정) |
| 복제 계수 | 3 | 브로커 1대 장애 실험(O2, O7)과 `acks=all` 의미가 있으려면 3 | `default.replication.factor=1` | 1 (O7 비교군) |
| `retention.ms` | `3600000` (1시간) | 브리프: 디스크 여유가 작아 짧게 | 7일 | - |
| `retention.bytes` (파티션당) | orders.cdc 128MiB, pos.sales 64MiB, 나머지 32MiB | 시간 보존만으로는 디스크가 버티지 못한다(아래 디스크 예산). 집계기가 읽는 토픽만 크게 둔다 | `-1` (무제한) | 디스크가 넉넉하면 늘린다 |
| `segment.bytes` | 8MiB | 보존은 세그먼트 단위로 지워진다. 32MiB 상한에서 1GiB 세그먼트는 지워지지 않는다 | 1GiB | 16MiB: 파일 수는 줄지만 상한 근처에서 덜 정확 |

`min.insync.replicas` 는 토픽에서도 기본값 1 그대로다(O2 에서 바꾼다).

### 디스크 예산

- 측정한 메시지 크기: app.events 약 190B, ads.events 약 230B, pos.sales 약 230B, **orders.cdc 약 4.5KB, inventory.cdc 약 3.7KB** (Debezium JsonConverter 가 메시지마다 스키마를 함께 싣는다)
- 피크 유입(README 가정) ≈ 21MB/s, 복제 3배면 디스크 쓰기 ≈ 62MB/s. 1시간 보존이면 220GB 라 불가능하다
- 용량 상한 합계: 브로커당 6×(32+32+32+64+128)MiB ≈ 1.7GiB, 3대 ≈ 5.2GiB. 여기에 보존 검사 사이에 쌓이는 양(30초)이 더해진다
- **그래서 실제 보존 기간은 1시간이 아니라 용량 상한이 정한다.** 피크 때 orders.cdc 는 파티션당 약 0.75MB/s 라 **약 3분치만 남는다.** 집계기가 3분 넘게 밀리면 읽기 전에 지워진다. 이때 컨슈머 기본값 `auto.offset.reset=latest` 때문에 **조용히 건너뛰므로**, 정합성 검사에서 차이로 드러난다
- 평소 유량에서는 orders.cdc 약 1시간, pos.sales 약 30분을 남긴다

## 3. Debezium / Kafka Connect

| 설정 | 값 | 이유 | 기본값 | 대안 |
|---|---|---|---|---|
| `plugin.name` | `pgoutput` | 공식 Postgres 이미지에는 decoderbufs 플러그인이 없다. pgoutput 은 Postgres 10+ 내장 | `decoderbufs` | decoderbufs 가 설치된 Postgres 이미지 |
| `topic.prefix` | `shop` | 필수 값 | 없음 | - |
| `table.include.list` | `public.orders,public.inventory` | 생성기의 POS 발행 기록 테이블(`pos_publish_log`)까지 캡처하지 않으려고 | 모든 테이블 | - |
| `transforms.route` (RegexRouter) | `shop.public.(.*)` → `$1.cdc` | 토픽 이름을 README 표(`orders.cdc`, `inventory.cdc`)에 맞춘다 | `<prefix>.<schema>.<table>` | 토픽 이름을 기본 규칙대로 쓰기 |
| `database.*` | postgres 슈퍼유저 | 실습 단순화. 슈퍼유저라 publication·slot 을 자동으로 만든다 | - | 복제 권한만 가진 전용 계정 |
| Connect 힙 | `-Xms512m -Xmx1g` (`HEAP_OPTS`) | 메모리 예산 | `connect-distributed.sh` 기본 `-Xms256M -Xmx2G` | - |
| 변환기 | JsonConverter, `schemas.enable=true` | **기본값 유지** (사용자 결정). 메시지가 4KB 안팎으로 커지는 것 자체가 실험 거리 | 같음 | `schemas.enable=false`: CDC 메시지 약 1/4, 디스크·네트워크 감소 |

바꾸지 않은 Debezium 기본값 중 지연에 직접 영향을 주는 것: `poll.interval.ms=500`, `max.batch.size=2048`, `max.queue.size=8192`. 기준선에서 online 채널 종단 지연 p50 이 약 0.5초로 나오는 것과 관련이 있어 보인다(관찰만).

## 4. Postgres

| 설정 | 값 | 이유 | 기본값 | 대안 |
|---|---|---|---|---|
| `wal_level` | `logical` | Debezium 필수 | `replica` | - |
| DB 구성 | 한 인스턴스에 `shop`(원천), `insights`(결과) | 메모리 절약. 사용자 결정 | - | 인스턴스 분리: 원천 쓰기와 결과 쓰기의 부하가 섞이지 않는다 |
| 호스트 포트 | 15432 | 맥에 설치된 Postgres(5432)와 겹치지 않게 | 5432 | - |

`shared_buffers`, `max_wal_senders`, `max_replication_slots` 등은 기본값이다.
**주의:** Connect 가 멈춰 있으면 복제 슬롯이 WAL 을 붙잡아 Postgres 볼륨이 계속 커진다.

## 5. 클라이언트 (생성기 프로듀서 · 집계 컨슈머)

코드에 넣은 값은 실행에 꼭 필요한 것뿐이다. 나머지(`acks`, `linger.ms`, `batch.size`, `compression.type`, `enable.idempotence`, `fetch.*`, `max.poll.records`, `enable.auto.commit` ...)는 모두 kafka-clients 4.4 기본값이다.

| 대상 | 설정 | 값 | 이유 |
|---|---|---|---|
| 프로듀서 | `bootstrap.servers` | kafka-1,2,3:9092 | 필수 |
| 프로듀서 | `client.id` | `gen-app`, `gen-pos`, `gen-ads` | 스트림별 지표(`client_id` 라벨)를 나눠 보려고. 실제처럼 발행 주체(앱 서버, 매장 서버, 광고 서버)마다 프로듀서를 따로 둔다 |
| 프로듀서 | 직렬화기 | key String, value byte[] | 값은 생성기가 Jackson 으로 JSON 직렬화 |
| 컨슈머 | `group.id` | `sales-aggregator` | 필수 |
| 컨슈머 | `client.id` | `aggregator-<호스트명>` | 컨슈머 여러 대일 때 지표 구분 |
| 컨슈머 | 역직렬화기 | key String, value byte[] | - |

바꾸는 방법 (코드 수정 없음): `config/clients/README.md` 참고.

- 파일: `config/clients/producer.properties`, `producer.<app|pos|ads>.properties`, `consumer.properties`
- 환경 변수: `PRODUCER_LINGER_MS=20`, `PRODUCER_POS__COMPRESSION_TYPE=lz4`, `CONSUMER_MAX_POLL_RECORDS=100`
- `docker-compose.override.yml` (예시: `docker-compose.override.example.yml`) 또는 `COMPOSE_FILE` 로 다른 파일 병합

### 앱 동작 값 (Kafka 설정이 아님)

| 값 | 기본 | 의미 |
|---|---|---|
| 생성기 틱 | Kafka 스트림 5ms, DB 스트림 50ms | 목표 유량을 시간에 따라 적분해 틱마다 밀린 만큼 발행 |
| 생성기 밀림 상한 | 5초치 | 생성기가 멈췄다 돌아와도 한꺼번에 쏟아내지 않도록. 넘친 양은 `generator_skipped_total` |
| POS 발행 기록 flush | 5초 | ack 받은 POS 판매를 브랜드·분 단위로 `shop.pos_publish_log` 에 더한다 |
| 집계기 poll 타임아웃 | 1000ms (`POLL_TIMEOUT_MS`) | `poll(Duration)` 인자. 설정값이 아니라 API 인자 |
| 집계기 처리 순서 | poll → 집계 → 싱크 한 트랜잭션 → 다음 poll | 오프셋은 기본값인 자동 커밋(5초)을 따른다. 중복 제거 같은 방어 코드는 넣지 않았다 |
| 싱크 실패 | 성공할 때까지 1초 간격 재시도 | 실패한 배치를 건너뛰면 다음 poll 의 자동 커밋으로 유실된다 |
| 카탈로그 | 브랜드 2,000 / 상품 30,000 / 매장 1,000, 브랜드 인기도 지프 s=1.0 | 브리프. `CATALOG_*` 환경 변수로 변경 |
| JVM 힙 | 생성기 `-Xmx768m`, 집계기 `-Xmx512m` | 지정하지 않으면 JVM 이 Docker VM 메모리의 1/4 을 잡는다 |

## 6. 모니터링

| 설정 | 값 | 이유 | 기본값 | 대안 |
|---|---|---|---|---|
| Prometheus `scrape_interval` | 5s | 수 분짜리 실험에서 변화를 보려고 | 1m | 15s: 스크레이프 부하 감소, 짧은 스파이크는 놓친다 |
| Prometheus 보존 | 3일 또는 2GB | 디스크 | 15일 | - |
| JMX exporter | 대시보드에 쓰는 MBean 만 포함(`includeObjectNames`) | 브로커 스크레이프 비용 감소(약 0.15초/회) | 모든 MBean | - |
| JMX exporter 이름 규칙 | Kafka 지표 이름 그대로 (`batch-size-avg` → `..._batch_size_avg`) | 공식 문서와 대조하기 쉽게. 단, `*-total` 은 끝의 `_total` 이 떨어진다(`rebalance-total` → `..._rebalance`) | - | - |
| kafka-exporter `--kafka.version` | 3.9.0 | 클라이언트 라이브러리(sarama)가 4.x 버전 문자열을 모른다. 3.9 프로토콜로 4.4 브로커와 통신된다 | 2.0.0 | 컨슈머 JMX `records-lag` 만 쓰기 |
| kafka-exporter `--group.filter` | `^sales-aggregator$` | Connect 그룹(`connect-cluster`)의 할당 정보는 컨슈머 형식이 아니라 디코딩 오류가 난다 | 전체 | - |
| cAdvisor | `--docker_only`, `--housekeeping_interval=5s`, 컴포즈 서비스 라벨만 저장 | 수집 주기를 스크레이프와 맞추고 계열 수를 줄인다 | 1s, 모든 라벨 | - |
| Grafana | 익명 Admin, 로그인 폼 끔 | 로컬 실습 | 로그인 필요 | - |

## 7. 컨테이너 자원

기본 구성에는 컨테이너별 제한이 없다(브로커 힙 1GB 와 JVM 힙만 고정). 제한을 걸 때는 `docker-compose.limits.yml` 을 병합한다(메모리 합계 약 7.6GB, Docker 할당 8GB 기준).
