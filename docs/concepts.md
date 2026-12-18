# 개념 정리

이 저장소를 만들면서 헷갈렸던 지점만 모았다. 동작 확인 명령은 [walkthrough.md](walkthrough.md).

## Kafka 구성 요소

Apache Kafka 배포판에는 서로 다른 프로그램이 들어 있다.

| 이름 | 종류 | 이 저장소 |
|---|---|---|
| 브로커 (`kafka-server-start.sh`) | 서버. 메시지 저장 | `kafka-1,2,3` |
| Kafka Connect (`connect-distributed.sh`) | 서버. 외부 시스템 ↔ Kafka 커넥터 실행기 | `kafka-connect` |
| CLI (`kafka-topics.sh` 등) | 관리 도구 | `kafka-init` |
| kafka-clients | 라이브러리. produce/consume | `generator`, `aggregator` |

## Kafka Connect 와 Debezium

- **Kafka Connect:** Kafka 와 임의의 외부 시스템(DB, S3, Elasticsearch, ...)을 잇는 서버 프로그램(실행기). 재시작, offset 저장, REST, 직렬화(Converter), 토픽 이름 변경(SMT), Kafka produce 를 맡는다.
- **커넥터:** Kafka Connect 가 정한 인터페이스(`SourceConnector`/`SinkConnector`)를 구현한 jar 플러그인. 실행 중 REST 로 등록·변경한다.
- **Debezium:** 로그 기반 CDC 커넥터를 만드는 **프로젝트 이름**. 이 저장소가 쓰는 건 그중 Debezium Postgres 커넥터 jar 하나다. Debezium 이라는 별도 프로세스는 없다.
  - 커넥터 이름 앞부분이 연결 대상일 수도("S3 커넥터"), 만든 곳일 수도("Debezium 커넥터") 있어 헷갈린다. Debezium Postgres 커넥터의 연결 대상은 Postgres 다.
  - JDBC 드라이버와 같은 관계: PostgreSQL 커뮤니티가 만들지만(별도 프로젝트) 내 Java 앱 안에서 돈다(플러그인).
  - Debezium 엔진은 다른 형태로도 배포된다: Debezium Server(단독 실행), Debezium Engine(내 앱에 내장).

```
Postgres ◀── [Kafka Connect 프로세스 (worker)] ──▶ Kafka 브로커
               └ Debezium Postgres 커넥터: Postgres 접속, WAL 수신, 이벤트 생성
```

- **worker 기동 설정**(Kafka 주소, 내부 토픽)과 **커넥터 등록 설정**(Postgres 접속, 테이블)은 분리돼 있다. Kafka 는 worker 의 저장소(`connect.configs`/`offsets`/`status`)라 기동 시 필요하고, Postgres 는 맡은 "일"의 대상이라 등록 시 정한다.
- 용어: worker = Connect 프로세스, connector = 등록된 일, task = 실제로 데이터를 옮기는 스레드. Postgres 커넥터는 slot 하나를 순서대로 읽어야 해서 task 가 항상 1개다.

## Debezium 커넥터가 하는 일

1. **준비:** `wal_level` 확인, publication·replication slot 생성
2. **초기 스냅숏:** 기존 row 를 `op=r` 로 전송, slot 생성 시점과 맞춰 스트리밍으로 이어 붙임(누락·중복 없이)
3. **스트리밍·변환:** `pgoutput` 메시지 → `before/after/op/source` 이벤트, 타입 변환(jsonb → string 등), key = PK, DELETE 뒤 tombstone
4. **위치 관리:** LSN 을 Connect offset 에 기록, Kafka 저장이 확인된 지점까지만 slot 에 confirm. 재시작 시 이어 읽기라 at-least-once(장애 후 중복 가능)
5. **내부 큐:** `max.queue.size`, `max.batch.size`, `poll.interval.ms` (지연·처리량 튜닝 지점)
6. **지표:** `MilliSecondsBehindSource`, `QueueRemainingCapacity`

## 로그 기반 CDC

- **트랜잭션 로그 = 로그 파일.** 테이블이 아니라 SELECT 로 조회할 수 없다. DB 가 장애 복구·복제용으로 쓰는 로그를 CDC 가 빌려 읽는다.
  - Postgres: `pg_wal/` 의 16MB 세그먼트. 물리 로그(페이지 변경)라 logical decoding(`wal_level=logical` + output plugin `pgoutput`)으로 row 변경으로 풀어 읽는다.
  - MySQL: binlog. 처음부터 row 단위 논리 로그.
- **역할 분담:** 로그를 바깥에서 읽게 하는 기능은 DB 가(logical decoding, slot, binlog), 그것을 이벤트로 만들어 Kafka 로 보내는 건 커넥터가 한다.
- **스트리밍:** Debezium 이 Postgres 에 replication 모드로 TCP 연결 하나를 열고 `START_REPLICATION SLOT ...` 을 한 번 보내면, 이후 커밋마다 Postgres 가 같은 연결로 변경을 밀어 준다. Debezium 은 주기적으로 받은 LSN 을 보고한다. Postgres 입장에서는 논리 복제 서버가 하나 붙은 것이다(`pg_stat_replication` 에 보임).
- **LSN 보고와 WAL 정리는 Postgres 내장이다.** replication 연결의 모든 클라이언트(읽기 복제본, SUBSCRIPTION, `pg_recvlogical`, Debezium)가 Standby Status Update 로 write/flush/apply LSN 을 보고한다. slot 이 있으면 slot 위치가 그만큼 전진하고, 체크포인트 때 그 이전 WAL 이 삭제·재활용된다.
  - Debezium 의 차이는 보고 시점뿐: Kafka 저장 + offset 커밋(`offset.flush.interval.ms`, 기본 60초) 뒤에 보고한다. 그래서 slot `behind` 가 평소에도 수 MB 남는다.
- **slot 은 소비자마다 하나, WAL 은 가장 뒤처진 slot 기준으로 지운다.** 읽기 복제본이 앞서 보고해도 자기 slot 만 전진하고, Debezium slot 이 아직 못 받은 WAL 은 남는다. 대가로 멈춘 slot 하나가 모두의 WAL 을 붙잡는다(slot 은 소비자가 죽어도 남는다).
  - slot 없는 physical 복제본은 `wal_keep_size` 만큼만 보호받는다. 더 뒤처지면 `requested WAL segment has already been removed` 로 복제가 끊긴다. logical 복제는 slot 필수.
  - `max_slot_wal_keep_size`(PG 13+, 기본 -1 무제한): slot 이 붙잡는 WAL 상한. 넘으면 slot 이 무효화(`wal_status=lost`)되고 Debezium 은 재스냅숏해야 한다. DB 디스크를 지키는 대신 CDC 를 깨뜨리는 선택.
  - 확인: `SELECT slot_name, slot_type, active, restart_lsn, confirmed_flush_lsn, wal_status FROM pg_replication_slots;`
- **polling 과의 차이:** JDBC source 커넥터 같은 polling 방식(`WHERE updated_at > ?` 반복)은 DELETE 와 조회 사이의 중간 상태를 놓친다.
- **운영 위험이 반대:** Postgres 는 slot 이 WAL 을 붙잡아 커넥터가 멈추면 **DB 디스크가 찬다.** MySQL 은 binlog 가 보존 기간 뒤 지워져 커넥터가 오래 멈추면 **읽던 위치가 사라진다**(재스냅숏).

## 토픽

- **토픽 생성과 발행은 별개다.** 생성(파티션 수, RF, retention)은 `kafka-init` 의 [create-topics.sh](../infra/kafka/create-topics.sh) 가 기동 시 1회, 발행(produce)은 생성기·Kafka Connect 가 계속 한다. DB 의 `CREATE TABLE` 과 `INSERT` 관계.
- **토픽에는 스키마가 없다.** 브로커에게 메시지는 key 바이트 + value 바이트다. 형식은 프로듀서가 정하고 맞춰야 하는 건 컨슈머다(강제하려면 Schema Registry, 이것도 클라이언트 쪽 검사).
- **이름은 문자열로만 맞물린다.** 없는 토픽에 쓰면 `auto.create.topics.enable=true`(기본, 이 저장소) 브로커가 파티션 1·RF 1 로 조용히 만든다. 끄면 producer 가 60초 뒤 `TimeoutException`, Connect task 는 FAILED.
- **CDC 토픽은 테이블당 하나.** 이름은 Debezium 기본 `<topic.prefix>.<schema>.<table>`(`shop.public.orders`)을 RegexRouter SMT 가 `orders.cdc` 로 바꾼 것.

## 파티션·복제

- **key → 파티션:** `hash(key) % 파티션 수`. 같은 key 는 같은 파티션이라 key 단위 순서가 보장된다. key 가 없으면 producer 가 고르게 뿌린다(순서 보장 없음).
- **부하 분산 = 파티션, 장애 대비 = replica.** 파티션별 read/write 는 leader 브로커만 처리한다. 파티션 leader 를 브로커에 흩어 놓아 부하가 나뉜다. replica 는 읽기 분산용이 아니다(DB read replica 와 다름).
  - 특정 key 에 트래픽이 몰리면(hot partition) 그 leader 브로커만 바빠지고 replica 를 늘려도 해결되지 않는다.
- **ISR:** 파티션별로 leader 와 동기화된 replica 목록. `replica.lag.time.max.ms`(30초) 안에 못 따라오면 빠진다. 브로커가 살아 있어도 빠질 수 있다.
  - `acks=all` 은 ISR 전원 기록 후 ack. `min.insync.replicas` 는 쓰기를 허용하는 최소 ISR 크기.
  - URP = ISR < RF 인 파티션 수.
- **leader 선출:** active controller(KRaft)가 heartbeat 가 끊긴 브로커(9초)를 fence 하고, 그 브로커가 leader 이던 파티션마다 ISR 안의 replica 를 새 leader 로 정해 metadata log 에 기록한다. 클라이언트는 `NOT_LEADER` 에러 → 메타데이터 갱신 → 재시도.
  - SIGTERM 은 controlled shutdown 이라 미리 leader 를 넘긴다. SIGKILL 은 9초 감지 지연이 생긴다.
  - ISR 이 모두 죽으면 기본(`unclean.leader.election.enable=false`) 파티션 offline. 유실보다 중단을 택한다.
  - 돌아온 브로커는 follower 로 따라잡은 뒤, 최대 5분 뒤 preferred leader 로 복귀한다.

## 통신

- 모든 통신은 클라이언트 요청 → 브로커 응답이다. 브로커가 먼저 보내지 않는다.
- producer 가 받는 응답은 ack(저장된 파티션·offset 또는 에러)뿐이다. 컨슈머가 처리했는지는 모른다. producer 와 consumer 는 서로를 모른다.
- consumer 는 pull(Fetch 요청)이다. 그래서 느리면 브로커에 쌓이고, 그게 lag 이다.
- 용어: 일반 pub/sub 의 publish/subscribe 를 Kafka API·지표는 produce/consume 으로 부른다.
- **구간별 push/pull** (CDC 경로):

  | 구간 | 방식 | 누가 움직이나 |
  |---|---|---|
  | Postgres → Debezium | push | 커밋하면 walsender 가 깨어나 열린 replication 연결로 변경을 보낸다 |
  | Debezium → Connect 워커 | pull | 스트리밍 스레드가 내부 큐에 넣고, 워커가 `task.poll()` 로 꺼낸다(`poll.interval.ms` 간격) |
  | Connect 워커 → Kafka | push | 워커 안의 producer 가 produce, ack 를 받는다 |
  | Kafka → 컨슈머 | pull | 컨슈머가 Fetch 요청 |

  Kafka 는 저장소라 Postgres 를 직접 보지 않는다. Postgres 쪽이 이벤트 방식이고, Kafka 앞뒤는 클라이언트가 요청하는 구조다.

## 더 파볼 것: CDC 유실·중복

- slot 무효화(`wal_status=lost`) 뒤 복구: `snapshot.mode`, incremental snapshot(signal 테이블)으로 구간 메우기
- slot 모니터링: `pg_replication_slots` 의 `wal_status`(reserved → extended → unreserved → lost), behind 크기 알람
- 변경 없는 slot 의 WAL 보존: publication 밖 테이블만 바뀌면 slot 이 전진하지 않는다. `heartbeat.interval.ms`, `heartbeat.action.query`
- offset 과 slot 불일치: offset 토픽 유실, 커넥터 이름 변경 시 재스냅숏 또는 중복
- 전달 보장: 기본 at-least-once. 재시작 시 중복이 나므로 컨슈머 멱등 처리. Connect `exactly.once.source.support`
- primary failover: slot 이 standby 로 안 넘어가면 유실. PG 17 failover slot(`failover`, `sync_replication_slots`)
- 큰 트랜잭션: `logical_decoding_work_mem` 초과 시 디스크 spill, 커밋 시점에 몰아서 전송
