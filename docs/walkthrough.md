# 데이터 한 건 따라가기

스택을 띄워 놓고 **POS 판매 한 건**과 **온라인 주문 한 건**이 어디서 생겨서 어디를 거쳐 어디에 쌓이는지 명령어로 직접 확인한다. 30분 정도 걸린다.
아래 출력은 2026-12-09 에 실제로 실행한 결과다(값은 실행할 때마다 다르다).

```bash
make up      # 이미 떠 있으면 생략. 1~2분 뒤 부하가 흐르기 시작한다
```

명령어는 모두 맥 터미널에서 저장소 폴더 기준으로 실행한다. Kafka CLI 는 브로커 컨테이너 안에 있으므로 `docker compose exec kafka-1 ...` 으로 부른다.

---

## 0. 큰 그림

```
[부하 생성기] ──① Kafka로 직접──────────────────────────▶ pos.sales  ─┐
      │                                                               ├─▶ [집계 컨슈머] ─▶ insights.brand_sales_minute
      └──② DB에 INSERT──▶ shop.orders ──WAL──▶ [Debezium] ─▶ orders.cdc ┘
```

- 부하 생성기(`generator` 컨테이너)는 Java 프로그램이다. 두 가지 방법으로 데이터를 넣는다.
  - ① `KafkaProducer.send()` 로 Kafka 토픽에 직접 넣는다.
  - ② JDBC 로 Postgres 에 SQL 을 쓴다.
- ② 경로에서 생성기는 Kafka 를 모른다. DB 에 쓰기만 하면 Debezium 이 변경분을 Kafka 로 옮긴다. 이것이 CDC(Change Data Capture)다.
- 집계 컨슈머(`aggregator` 컨테이너)는 두 토픽을 읽어 브랜드·상품·분 단위로 합산한다.

---

## 1. 경로 ①: POS 판매 한 건 (Kafka 직행)

### 1-1. 어디서 만들어지나

[`KafkaEmitter.java`](../apps/src/main/java/lab/insight/generator/KafkaEmitter.java) 의 `case POS` 가 판매 한 건을 만든다.

1. 매장·브랜드·상품·수량을 뽑는다. 브랜드는 인기 순 롱테일 분포다.
2. `Events.PosSale` 객체를 JSON 으로 바꾼다.
3. `producer.send(new ProducerRecord<>("pos.sales", 매장ID, JSON), 콜백)` 으로 보낸다.

- **키:** 매장 ID. 같은 키는 항상 같은 파티션으로 간다. 그래서 같은 매장의 판매는 순서가 지켜진다.
- **콜백:** Kafka 가 "저장했다"(ack)고 답하면 호출된다. 그때 판매 금액을 발행 기록(`PosLedger`)에 더한다.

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

| 칸 | 뜻 |
|---|---|
| `CreateTime` | 프로듀서가 메시지를 만든 시각(epoch ms) |
| `Partition:2` | 6개 파티션 중 2번에 저장됨. 키(`910`)의 해시로 정해진다 |
| `Offset:281057` | 그 파티션 안에서의 순번. 파티션마다 0부터 1씩 증가하고, 컨슈머는 "어디까지 읽었나"를 이 번호로 기억한다 |
| `910` | 키 = 매장 ID |
| JSON | 값. `event_id`(고유 ID), `event_time`(판매 시각) 이 모든 이벤트에 들어 있다 |

`--max-messages` 없이 실행하면 새 메시지가 계속 흘러가는 것이 보인다(Ctrl+C 로 종료). 다른 토픽도 같은 방법으로 볼 수 있다.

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

- **Leader:** 그 파티션의 읽기·쓰기를 맡은 브로커. 6개 파티션의 리더가 브로커 1·2·3 에 2개씩 나뉘어 있다.
- **Replicas:** 복사본을 가진 브로커. 복제 3이라 모든 브로커가 모든 파티션을 갖는다.
- **Isr (In-Sync Replicas):** 리더를 제때 따라오고 있는 복사본. 브로커 하나를 멈추면(`make broker-stop N=2`) 여기서 2가 빠진다. 그러면 Grafana 의 UnderReplicatedPartitions 가 올라간다.
- **Configs:** 우리가 바꾼 토픽 설정이다. 이유는 [config.md](config.md) 2절에 있다.

### 1-4. 발행 기록 (정합성 검사의 원천)

```bash
docker compose exec postgres psql -U postgres -d shop -c \
  "SELECT * FROM pos_publish_log WHERE brand_id = 5 ORDER BY minute DESC LIMIT 3;"
```

생성기는 ack 받은 POS 판매를 브랜드·분 단위로 모았다가 5초마다 이 테이블에 더한다. `make verify` 는 이 합계와 결과 DB 의 `channel='pos'` 합계를 비교한다.

---

## 2. 경로 ②: 온라인 주문 한 건 (DB → CDC → Kafka)

### 2-1. 어디서 만들어지나

[`OrdersEmitter.java`](../apps/src/main/java/lab/insight/generator/OrdersEmitter.java) 가 50ms 마다 주문 여러 건을 한 트랜잭션으로 `INSERT` 한다.

```sql
INSERT INTO orders (order_id, user_id, status, items, total_amount, created_at, event_id, event_time)
VALUES (?, ?, 'PAID', ?::jsonb, ?, ?, ?, ?)
```

- **품목:** 주문 하나에 1~4개 품목이 `items`(jsonb) 컬럼에 들어간다.
- **취소·환불:** 3% 는 5~60초 뒤 `CANCELLED` 로, 2% 는 30~180초 뒤 `REFUNDED` 로 `UPDATE` 된다.

### 2-2. Kafka 에 나온 CDC 메시지

```bash
docker compose exec kafka-1 /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka-1:9092 --topic orders.cdc --max-messages 1 \
  --formatter-property print.key=true --formatter-property print.timestamp=true
```

한 줄이 4KB 가 넘는다. 구조만 추리면 이렇다.

```jsonc
// 키
{"schema": {...}, "payload": {"order_id": "a66ca9a0-527f-4fb4-aac6-2f726f719341"}}

// 값
{
  "schema": { ... 필드 타입 설명 약 3KB ... },
  "payload": {
    "op": "c",                    // c=생성(INSERT), u=수정(UPDATE), d=삭제, r=초기 스냅숏
    "before": null,               // 바뀌기 전 행. INSERT 라 없음
    "after": {                    // 바뀐 뒤 행 = 방금 INSERT 한 그대로
      "order_id": "a66ca9a0-527f-4fb4-aac6-2f726f719341",
      "user_id": 4087209,
      "status": "PAID",
      "items": "[{\"qty\": 1, \"amount\": 9900, \"brand_id\": 1, \"product_id\": 2001, ...}, {\"qty\": 2, \"amount\": 27000, \"brand_id\": 1, \"product_id\": 10001, ...}]",
      "total_amount": 36900,
      "created_at": "2026-12-09T07:39:12.750000Z",
      "event_time": "2026-12-09T07:39:12.750000Z", ...
    },
    "source": {"connector": "postgresql", "db": "shop", "table": "orders", "lsn": 1734436856, "txId": 504144, "ts_ms": 1796801952762},
    "ts_ms": 1796801952944        // Debezium 이 이 변경을 처리한 시각
  }
}
```

- **크기:** 값 4,116 바이트 중 실제 데이터(`payload`)는 904 바이트다. 나머지는 `schema`, 즉 필드 타입 설명이 메시지마다 반복된 것이다. JsonConverter 기본값(`schemas.enable=true`)을 유지한 결과다([config.md](config.md) 3절).
- **`items`:** DB 에서는 jsonb 지만 CDC 메시지에서는 문자열로 온다. 그래서 컨슈머가 한 번 더 JSON 으로 파싱한다.
- **`before`:** UPDATE 때도 `before` 는 비어 있다. Postgres 기본 설정(`REPLICA IDENTITY DEFAULT`)에서는 바뀌기 전 값을 보내지 않기 때문이다.

**이 주문의 시간표** (같은 메시지 안의 시각들):

| 시각 | 경과 | 일 |
|---|---|---|
| 07:39:12.750 | 0 | 생성기가 주문을 만듦 (`event_time`) |
| 07:39:12.762 | +12 ms | Postgres 트랜잭션 커밋 (`source.ts_ms`) |
| 07:39:12.944 | +194 ms | Debezium 이 WAL 에서 읽어 처리 (`payload.ts_ms`) |
| 07:39:13.321 | +571 ms | Kafka 에 기록 (`CreateTime`) |

Kafka 직행인 POS 는 이 구간이 수 ms 다. 온라인 주문의 종단 지연이 평소에도 약 0.5초 더 긴 이유가 여기서 보인다.

### 2-3. Debezium 은 DB 를 어떻게 읽나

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

1. **WAL:** Postgres 는 모든 변경을 먼저 WAL(Write-Ahead Log)에 적는다. `wal_level=logical` 이면 이 로그를 "어느 테이블의 어느 행이 어떻게 바뀌었나"로 풀어 읽을 수 있다.
2. **publication:** `dbz_publication` 은 어떤 테이블의 변경을 내보낼지 정한다. 지금은 모든 테이블이고, Debezium 이 처음 시작할 때 만들었다.
3. **replication slot:** `debezium` 은 "Debezium 이 어디까지 받아 갔나"를 Postgres 쪽에 기억시키는 표시다. `behind` 는 아직 받아 가지 않은 WAL 양이다.
   - Debezium(Connect)이 멈추면 `behind` 가 계속 늘고, Postgres 는 그만큼 WAL 을 지우지 못해 디스크가 찬다. CDC 운영에서 가장 흔한 사고 중 하나다.
4. **Debezium:** Postgres 에 복제본처럼 접속해 이 슬롯으로 변경을 받는다. 변경 하나를 Kafka 메시지 하나로 바꾸고, 주소 규칙(`shop.public.orders` → `orders.cdc`)에 따라 토픽에 넣는다.

커넥터 상태와 설정:

```bash
curl -s localhost:8083/connectors/shop-cdc/status    # RUNNING 이어야 한다
cat infra/connect/shop-connector.json                # 등록한 설정
```

---

## 3. 집계 컨슈머: 두 경로가 만나는 곳

### 3-1. 무엇을 하나

[`AggregatorMain.java`](../apps/src/main/java/lab/insight/aggregator/AggregatorMain.java) 가 다음을 반복한다.

1. `consumer.poll()`: `pos.sales` 와 `orders.cdc` 에서 메시지 묶음을 받는다.
2. 메시지마다 해석한다.
   - POS 는 그대로 `+수량, +금액`.
   - CDC 는 `op=c` 이고 `PAID` 면 품목마다 더한다. `op=u` 이고 `CANCELLED`/`REFUNDED` 면 뺀다.
3. (브랜드, 상품, 분, 채널) 별로 합친다.
4. [`SinkWriter.java`](../apps/src/main/java/lab/insight/aggregator/SinkWriter.java) 가 `insights.brand_sales_minute` 에 한 트랜잭션으로 더한다(`INSERT ... ON CONFLICT DO UPDATE SET qty = qty + ...`).
5. 다음 `poll()`. 읽은 위치(오프셋)는 Kafka 기본값인 자동 커밋이 5초마다 저장한다.

### 3-2. 결과 확인

위 주문의 품목(브랜드 1, 상품 2001·10001)이 들어간 07:39 분 행:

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

같은 브랜드·상품·분에 온라인(주문 DB 경로)과 매장(POS 경로) 판매가 나란히 쌓인다. 위 주문의 수량(1개, 2개)도 이 합계에 들어 있다. 그 분이 끝날 때까지 `updated_at` 이 계속 바뀐다. 이것이 데이터 상품 1 "브랜드 실시간 판매 현황"이다.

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

| 칸 | 뜻 |
|---|---|
| `LOG-END-OFFSET` | 파티션에 마지막으로 들어온 메시지 번호 |
| `CURRENT-OFFSET` | 컨슈머가 커밋한(다 처리했다고 저장한) 위치 |
| `LAG` | 둘의 차이 = 아직 처리 못 한 메시지 수. 컨슈머가 따라가지 못하면 늘어난다 |

컨슈머가 1대라 12개 파티션(두 토픽 × 6)을 모두 맡고 있다. `make consumers N=3` 으로 늘리면 파티션이 나뉘어 `CLIENT-ID` 가 세 종류로 보인다(리밸런싱).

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

2분 전까지 구간에서 원천 합계와 결과 합계를 비교한다. 원천은 주문 DB 의 결제 품목에서 취소·환불을 뺀 값과 POS 발행 기록이다. 메시지가 빠지거나(유실) 두 번 처리되면(중복) 여기서 차이가 난다.

---

## 5. 같은 흐름을 대시보드에서 보기

http://localhost:3000 의 "계층별" 대시보드는 위 흐름 순서대로 줄이 놓여 있다.

| 대시보드 줄 | 이 문서의 단계 | 먼저 볼 것 |
|---|---|---|
| 부하 생성기 | 1-1, 2-1 | 목표 vs 실제 유량이 겹치는가 |
| 프로듀서 | 1-1 `send()` | `batch-size-avg`, `record-queue-time-avg` |
| 브로커 | 1-3 | 브로커별 BytesIn, 요청 핸들러 유휴율, URP |
| 컨슈머 | 3-3 | 파티션별 lag, poll 간격 |
| 싱크 | 3-1 ④ | 쓰기 지연 |
| 종단 지연 | 2-2 시간표 전체 | online vs pos p99, Debezium 지연 |

---

## 6. 직접 해 보기 (각 5분, 끝나면 원래대로)

1. **컨슈머를 멈추면:** `docker compose stop aggregator` 를 실행하고 1분 뒤 `make lag` 를 본다. LAG 가 쌓인다. `docker compose start aggregator` 로 다시 켜면 CURRENT-OFFSET 이 따라잡는다. 그 뒤 `make verify` 가 여전히 일치하는지 확인한다.
2. **Debezium 을 멈추면:** `docker compose stop connect` 를 실행하고 2-3 의 슬롯 쿼리에서 `behind` 가 늘어나는 것을 본다. Grafana 종단 지연에서는 online 만 멈추고 pos 는 그대로다. `docker compose start connect` 로 다시 켠다.
3. **브로커 하나를 멈추면:** `make broker-stop N=2` 를 실행하고 1-3 의 `--describe` 에서 Isr 에 2가 빠진 것과 리더가 옮겨 간 것을 본다. `make broker-start N=2`.

## 코드 지도

| 단계 | 파일 |
|---|---|
| 유량 제어 (몇 건 보낼지) | [`generator/RateLoop.java`](../apps/src/main/java/lab/insight/generator/RateLoop.java), [`LoadProfile.java`](../apps/src/main/java/lab/insight/generator/LoadProfile.java) |
| Kafka 로 보내기 (앱·POS·광고) | [`generator/KafkaEmitter.java`](../apps/src/main/java/lab/insight/generator/KafkaEmitter.java) |
| DB 에 쓰기 (주문·재고) | [`generator/OrdersEmitter.java`](../apps/src/main/java/lab/insight/generator/OrdersEmitter.java), [`InventoryEmitter.java`](../apps/src/main/java/lab/insight/generator/InventoryEmitter.java) |
| POS 발행 기록 | [`generator/PosLedger.java`](../apps/src/main/java/lab/insight/generator/PosLedger.java) |
| 클라이언트 설정 주입 | [`common/Config.java`](../apps/src/main/java/lab/insight/common/Config.java), [`common/Kafka.java`](../apps/src/main/java/lab/insight/common/Kafka.java) |
| 집계 · 결과 쓰기 | [`aggregator/AggregatorMain.java`](../apps/src/main/java/lab/insight/aggregator/AggregatorMain.java), [`SinkWriter.java`](../apps/src/main/java/lab/insight/aggregator/SinkWriter.java) |
| 정합성 검사 | [`verify/VerifyMain.java`](../apps/src/main/java/lab/insight/verify/VerifyMain.java) |
| DB 스키마 | [`infra/postgres/init.sql`](../infra/postgres/init.sql) |
| Debezium 커넥터 | [`infra/connect/shop-connector.json`](../infra/connect/shop-connector.json) |
| 토픽 생성 | [`infra/kafka/create-topics.sh`](../infra/kafka/create-topics.sh) |
