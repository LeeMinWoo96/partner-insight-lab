# 데이터 한 건 따라가기

**POS 판매 한 건**과 **온라인 주문 한 건**의 경로를 명령어로 직접 따라간다(약 30분). 개념 설명은 [concepts.md](concepts.md).
출력은 2026-12-09 실제 실행 결과다.

```bash
make up      # 1~2분 뒤 부하 시작
```

명령은 저장소 루트에서 실행. Kafka CLI 는 브로커 컨테이너 안에 있어 `docker compose exec kafka-1 ...` 으로 호출한다.

---

## 0. 큰 그림

```
[부하 생성기] ──① Kafka로 직접──────────────────────────▶ pos.sales  ─┐
      │                                                               ├─▶ [집계 컨슈머] ─▶ insights.brand_sales_minute
      └──② DB에 INSERT──▶ shop.orders ──WAL──▶ [Debezium] ─▶ orders.cdc ┘
```

- 생성기(`generator`): Java 앱. ① `KafkaProducer.send()` 로 토픽에 produce, ② JDBC 로 Postgres 에 write.
- ② 경로에서 생성기는 Kafka 를 모른다. DB 변경분은 Debezium 이 CDC 로 Kafka 에 옮긴다.
- 집계 컨슈머(`aggregator`): 두 토픽을 consume 해 (브랜드, 상품, 분) 단위로 합산.

---

## 1. 경로 ①: POS 판매 한 건 (Kafka 직행)

### 1-1. 어디서 만들어지나

[`KafkaEmitter.java`](../apps/src/main/java/lab/insight/generator/KafkaEmitter.java) 의 `case POS` 가 판매 한 건을 만든다.

1. 매장·브랜드·상품·수량 생성 (브랜드는 Zipf 분포)
2. `Events.PosSale` → JSON 직렬화
3. `producer.send(new ProducerRecord<>("pos.sales", storeId, json), callback)`

- **key = 매장 ID, value = 판매 JSON.** 파티션은 `hash(key) % 6` 이라 같은 매장은 항상 같은 파티션으로 가고, 매장 단위 순서가 보장된다. 파티션 하나에 매장 약 170곳이 섞인다.
- **콜백:** 브로커 ack 수신 시 호출. ack 받은 건만 발행 기록(`PosLedger`)에 더한다.

### 1-2. Kafka 에서 메시지 보기

```bash
docker compose exec kafka-1 /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka-1:9092 --topic pos.sales --max-messages 2 \
  --formatter-property print.key=true --formatter-property print.partition=true \
  --formatter-property print.offset=true --formatter-property print.timestamp=true
```

```
CreateTime:1796801970140  Partition:2  Offset:281057  910  {"event_id":"50470441-...","event_time":1796801970140,"store_id":910,"brand_id":5,"product_id":14005,"qty":2,"unit_price":5900,"amount":11800}
CreateTime:1796801970135  Partition:5  Offset:283022  827  {"event_id":"1997e921-...","event_time":1796801970135,"store_id":827,"brand_id":65,"product_id":16065,"qty":3,"unit_price":38000,"amount":114000}
```

| 필드 | 설명 |
|---|---|
| `CreateTime` | 레코드 timestamp (producer 생성 시각, epoch ms) |
| `Partition:2` | `hash(key="910") % 6` |
| `Offset:281057` | 파티션 내 순번. 컨슈머 커밋 위치도 이 값 |
| `910` | key (매장 ID) |
| JSON | value. 모든 이벤트에 `event_id`, `event_time` 포함 |

`--max-messages` 를 빼면 tail 처럼 계속 출력된다. 다른 토픽 예:

```
app.events: {"event_id":"76c60daf-...","event_time":1796801975523,"session_id":"s-21891","user_id":3548334,"type":"view","brand_id":117,"product_id":117}
ads.events: {"event_id":"e60b24b4-...","event_time":1796801980607,"brand_id":1212,"campaign_id":12126,"ad_id":5626,"type":"impression","session_id":"s-169409","placement":"product_detail","cost":2}
```

### 1-3. 토픽이 브로커에 어떻게 놓여 있나

```bash
docker compose exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:9092 --describe --topic pos.sales
```

```
Topic: pos.sales  PartitionCount: 6  ReplicationFactor: 3  Configs: min.insync.replicas=1,segment.bytes=8388608,retention.ms=3600000,retention.bytes=67108864
  Partition: 0  Leader: 1  Replicas: 1,2,3  Isr: 1,2,3
  Partition: 1  Leader: 2  Replicas: 2,3,1  Isr: 2,3,1
  Partition: 2  Leader: 3  Replicas: 3,1,2  Isr: 3,1,2
  ...
```

- **Leader:** 해당 파티션 read/write 담당 브로커. 브로커당 2개씩 분산.
- **Replicas:** RF 3 이라 모든 브로커가 모든 파티션 replica 보유.
- **Isr (In-Sync Replicas):** 파티션별로 leader 와 동기화된 replica 목록(leader 포함). follower 가 `replica.lag.time.max.ms`(기본 30초) 안에 leader 를 따라잡지 못하면 빠진다. 브로커가 살아 있어도 복제가 밀리면 빠질 수 있다.
  - `acks=all` 은 ISR 전원 기록 후 ack, `min.insync.replicas` 는 쓰기를 허용하는 최소 ISR 크기, leader 장애 시 새 leader 는 ISR 에서 선출.
  - `make broker-stop N=2` 하면 ISR 에서 2가 빠지고 URP(ISR < RF 인 파티션 수)가 오른다.
- **Configs:** 기본값에서 바꾼 토픽 설정. 이유는 [config.md](config.md) 2절.

### 1-4. 발행 기록 (정합성 검사의 원천)

```bash
docker compose exec postgres psql -U postgres -d shop -c \
  "SELECT * FROM pos_publish_log WHERE brand_id = 5 ORDER BY minute DESC LIMIT 3;"
```

ack 받은 POS 판매를 메모리에서 (브랜드, 분) 단위로 집계해 5초마다 upsert. `make verify` 가 이 합계를 결과 DB `channel='pos'` 합계와 비교한다.

---

## 2. 경로 ②: 온라인 주문 한 건 (DB → CDC → Kafka)

### 2-1. 어디서 만들어지나

[`OrdersEmitter.java`](../apps/src/main/java/lab/insight/generator/OrdersEmitter.java): 50ms 틱마다 batch INSERT (틱당 1 트랜잭션).

```sql
INSERT INTO orders (order_id, user_id, status, items, total_amount, created_at, event_id, event_time)
VALUES (?, ?, 'PAID', ?::jsonb, ?, ?, ?, ?)
```

- `items` (jsonb): 주문당 1~4개 품목
- 3% 는 5~60초 뒤 `CANCELLED`, 2% 는 30~180초 뒤 `REFUNDED` 로 UPDATE

### 2-2. Kafka 에 나온 CDC 메시지

```bash
docker compose exec kafka-1 /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka-1:9092 --topic orders.cdc --max-messages 1 \
  --formatter-property print.key=true --formatter-property print.timestamp=true
```

메시지 하나가 4KB 이상이다. 구조만 추리면:

```jsonc
// key
{"schema": {...}, "payload": {"order_id": "a66ca9a0-527f-4fb4-aac6-2f726f719341"}}

// value
{
  "schema": { ... 필드 타입 설명 약 3KB ... },
  "payload": {
    "op": "c",                    // c=INSERT, u=UPDATE, d=DELETE, r=snapshot
    "before": null,               // 변경 전 row
    "after": {                    // 변경 후 row
      "order_id": "a66ca9a0-527f-4fb4-aac6-2f726f719341",
      "user_id": 4087209,
      "status": "PAID",
      "items": "[{\"qty\": 1, \"amount\": 9900, \"brand_id\": 1, \"product_id\": 2001, ...}, {\"qty\": 2, \"amount\": 27000, \"brand_id\": 1, \"product_id\": 10001, ...}]",
      "total_amount": 36900,
      "created_at": "2026-12-09T07:39:12.750000Z",
      "event_time": "2026-12-09T07:39:12.750000Z", ...
    },
    "source": {"connector": "postgresql", "db": "shop", "table": "orders", "lsn": 1734436856, "txId": 504144, "ts_ms": 1796801952762},
    "ts_ms": 1796801952944        // Debezium 처리 시각
  }
}
```

- **크기:** value 4,116B 중 `payload` 는 904B. 나머지는 매 메시지에 붙는 `schema` 다(JsonConverter 기본 `schemas.enable=true`, [config.md](config.md) 3절).
- **`items`:** jsonb 컬럼은 CDC 에서 string 으로 온다. 컨슈머가 한 번 더 파싱한다.
- **`before`:** UPDATE 에서도 null. `REPLICA IDENTITY DEFAULT` 에서는 PK 외 이전 값을 보내지 않는다.

**타임라인** (메시지 안의 timestamp):

| 시각 | 경과 | 단계 |
|---|---|---|
| 07:39:12.750 | 0 | 주문 생성 (`event_time`) |
| 07:39:12.762 | +12 ms | Postgres commit (`source.ts_ms`) |
| 07:39:12.944 | +194 ms | Debezium 처리 (`payload.ts_ms`) |
| 07:39:13.321 | +571 ms | Kafka 레코드 생성 (`CreateTime`) |

POS 직행 경로는 이 구간이 수 ms 다. online e2e 지연이 평소에도 약 0.5초 긴 이유.

### 2-3. Kafka Connect 와 Debezium

`kafka-connect` 컨테이너는 **Kafka Connect** 프로그램이다. Apache Kafka 배포판에 브로커와 함께 들어 있는 별도 서버 프로그램(`bin/connect-distributed.sh`)으로, 외부 시스템 ↔ Kafka 데이터 이동용 커넥터 플러그인을 실행한다. **Debezium** 은 그 위에 올린 CDC 커넥터 플러그인이다.

```
kafka-connect 컨테이너 (JVM 1개 = Connect worker)
 └─ Kafka Connect   : REST(:8083), 재시작, offset 저장(connect.offsets), SMT, Converter, Kafka produce
     └─ Debezium PostgresConnector (connector "shop-cdc", task 1개)
                    : Postgres 접속, WAL 수신, before/after/op 레코드 생성
```

| 단계 | 설정 위치 | 내용 |
|---|---|---|
| worker 기동 | `docker-compose.yml` `kafka-connect` | Kafka 주소, `group.id`, 내부 토픽. Postgres 정보 없음 |
| connector 등록 | `kafka-connect-init` → `PUT /connectors/shop-cdc/config` | [`shop-connector.json`](../infra/kafka-connect/shop-connector.json): `connector.class`(Debezium), Postgres 접속, 테이블, 토픽 이름 규칙 |

등록된 설정은 `connect.configs` 토픽에 저장되므로 worker 를 재시작해도 커넥터가 다시 뜬다.

```bash
curl -s localhost:8083/connector-plugins   # 설치된 플러그인 (Debezium 포함)
curl -s localhost:8083/connectors          # 등록된 커넥터: ["shop-cdc"]
```

### 2-4. Debezium 은 DB 를 어떻게 읽나

```bash
docker compose exec postgres psql -U postgres -d shop \
  -c "SHOW wal_level;" \
  -c "SELECT slot_name, plugin, active, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)) AS behind FROM pg_replication_slots;" \
  -c "SELECT pubname, puballtables FROM pg_publication;"
```

```
 wal_level
-----------
 logical

 slot_name |  plugin  | active | behind
-----------+----------+--------+---------
 debezium  | pgoutput | t      | 3283 kB

     pubname     | puballtables
-----------------+--------------
 dbz_publication | t
```

1. **`wal_level=logical`:** WAL 을 row 단위 변경으로 디코딩할 수 있게 한다.
2. **publication `dbz_publication`:** 변경을 내보낼 테이블 범위. Debezium 이 기동 시 생성(지금은 전체 테이블).
3. **replication slot `debezium`:** Debezium 이 confirm 한 LSN 을 Postgres 가 보관. `behind` = 아직 소비 안 된 WAL 양.
   - Debezium 이 멈추면 slot 이 WAL 을 붙잡아 디스크가 계속 찬다. CDC 운영의 대표적인 사고.
4. **Debezium:** logical replication 으로 slot 을 구독해 변경 1건 → Kafka 레코드 1건. RegexRouter 로 `shop.public.orders` → `orders.cdc`.

커넥터 상태·설정:

```bash
curl -s localhost:8083/connectors/shop-cdc/status    # connector·task 모두 RUNNING
cat infra/kafka-connect/shop-connector.json
```

---

## 3. 집계 컨슈머: 두 경로가 만나는 곳

### 3-1. 무엇을 하나

[`AggregatorMain.java`](../apps/src/main/java/lab/insight/aggregator/AggregatorMain.java) 루프:

1. `poll()`: `pos.sales`, `orders.cdc` 구독
2. 레코드 해석
   - POS: `+qty, +amount`
   - CDC: `op=c` & `PAID` → 품목별 가산, `op=u` & `CANCELLED`/`REFUNDED` → 차감
3. (브랜드, 상품, 분, 채널) 키로 배치 내 집계
4. [`SinkWriter.java`](../apps/src/main/java/lab/insight/aggregator/SinkWriter.java): 1 트랜잭션 upsert (`ON CONFLICT DO UPDATE SET qty = qty + ...`)
5. 오프셋은 기본값 auto commit (5초 주기)

### 3-2. 결과 확인

위 주문 품목(브랜드 1, 상품 2001·10001)의 07:39 행:

```bash
docker compose exec postgres psql -U postgres -d insights -c \
  "SELECT brand_id, product_id, minute, channel, qty, amount, updated_at FROM brand_sales_minute
   WHERE brand_id = 1 AND product_id IN (2001, 10001) AND minute = '2026-12-09 07:39:00+00' ORDER BY product_id, channel;"
```

```
 brand_id | product_id |         minute         | channel | qty | amount |      updated_at
----------+------------+------------------------+---------+-----+--------+---------------------
        1 |       2001 | 2026-12-09 07:39:00+00 | online  |  15 | 148500 | 07:39:19.433
        1 |       2001 | 2026-12-09 07:39:00+00 | pos     |  66 | 653400 | 07:39:19.638
        1 |      10001 | 2026-12-09 07:39:00+00 | online  |  24 | 324000 | 07:39:19.426
        1 |      10001 | 2026-12-09 07:39:00+00 | pos     |  49 | 661500 | 07:39:19.413
```

같은 (브랜드, 상품, 분) 에 online·pos 가 별도 row 로 쌓인다. 위 주문 수량(1, 2)도 포함. 분이 끝날 때까지 `updated_at` 이 갱신된다. 데이터 상품 1 "브랜드 실시간 판매 현황"의 실체.

### 3-3. 컨슈머가 어디까지 읽었나

```bash
make lag    # = kafka-consumer-groups.sh --describe --group sales-aggregator
```

```
GROUP            TOPIC       PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG  CLIENT-ID
sales-aggregator orders.cdc  0          93358           93358           0    aggregator-b35cc0ed61f1
sales-aggregator orders.cdc  1          94126           94126           0    aggregator-b35cc0ed61f1
...
```

- `LAG` = `LOG-END-OFFSET` − `CURRENT-OFFSET`(커밋 오프셋).
- 컨슈머 1대가 12개 파티션(2 토픽 × 6)을 전부 할당받은 상태. `make consumers N=3` 이면 리밸런싱 후 4개씩 나뉜다.

---

## 4. 맞는지 확인: 정합성 검사

```bash
make verify
```

```
[online (orders DB  vs 결과)]
  원천 qty=1,725,136 amount=43,467,070,400
  결과 qty=1,725,136 amount=43,467,070,400
  차이 qty=0 amount=0, 불일치 브랜드 0 / 2000
[pos    (POS 발행 기록 vs 결과)]
  ...
결과: 일치
```

now − 2분(grace) 이전 구간에서 원천과 결과를 브랜드별로 비교한다. 원천은 online = `orders` 의 PAID − 취소·환불, pos = 발행 기록. 유실·중복이 있으면 diff 가 생긴다.

---

## 5. 같은 흐름을 대시보드에서 보기

http://localhost:3000 "계층별" 대시보드의 row 가 위 흐름 순서다.

| row | 절 | 먼저 볼 것 |
|---|---|---|
| 부하 생성기 | 1-1, 2-1 | 목표 vs 실제 유량 |
| 프로듀서 | 1-1 `send()` | `batch-size-avg`, `record-queue-time-avg` |
| 브로커 | 1-3 | 브로커별 BytesIn, 요청 핸들러 유휴율, URP |
| 컨슈머 | 3-3 | 파티션별 lag, poll 간격 |
| 싱크 | 3-1 ④ | 쓰기 지연 |
| 종단 지연 | 2-2 타임라인 | online vs pos p99, Debezium ms behind source |

---

## 6. 해 볼 것 (각 5분, 끝나면 원복)

1. **컨슈머 정지:** `docker compose stop aggregator` → 1분 뒤 `make lag` 에서 LAG 증가 → `start` 후 따라잡는지, `make verify` 가 여전히 일치하는지.
2. **Kafka Connect 정지:** `docker compose stop kafka-connect` → 2-4 slot 쿼리에서 `behind` 증가, Grafana 에서 online 만 멈추고 pos 는 정상 → `start`.
3. **브로커 정지:** `make broker-stop N=2` → 1-3 `--describe` 에서 ISR 축소·리더 이동 확인 → `make broker-start N=2`.

## 코드 지도

| 단계 | 파일 |
|---|---|
| 유량 제어 | [`generator/RateLoop.java`](../apps/src/main/java/lab/insight/generator/RateLoop.java), [`LoadProfile.java`](../apps/src/main/java/lab/insight/generator/LoadProfile.java) |
| Kafka produce (app·pos·ads) | [`generator/KafkaEmitter.java`](../apps/src/main/java/lab/insight/generator/KafkaEmitter.java) |
| DB write (orders·inventory) | [`generator/OrdersEmitter.java`](../apps/src/main/java/lab/insight/generator/OrdersEmitter.java), [`InventoryEmitter.java`](../apps/src/main/java/lab/insight/generator/InventoryEmitter.java) |
| POS 발행 기록 | [`generator/PosLedger.java`](../apps/src/main/java/lab/insight/generator/PosLedger.java) |
| 클라이언트 설정 주입 | [`common/Config.java`](../apps/src/main/java/lab/insight/common/Config.java), [`common/Kafka.java`](../apps/src/main/java/lab/insight/common/Kafka.java) |
| 집계·sink | [`aggregator/AggregatorMain.java`](../apps/src/main/java/lab/insight/aggregator/AggregatorMain.java), [`SinkWriter.java`](../apps/src/main/java/lab/insight/aggregator/SinkWriter.java) |
| 정합성 검사 | [`verify/VerifyMain.java`](../apps/src/main/java/lab/insight/verify/VerifyMain.java) |
| DB 스키마 | [`infra/postgres/init.sql`](../infra/postgres/init.sql) |
| Debezium 커넥터 | [`infra/kafka-connect/shop-connector.json`](../infra/kafka-connect/shop-connector.json) |
| 토픽 생성 | [`infra/kafka/create-topics.sh`](../infra/kafka/create-topics.sh) |
