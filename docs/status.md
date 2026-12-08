# 진행 현황 (2026-12-08 기준)

## 어디까지 됐나

| 날 | 할 일 | 상태 |
|---|---|---|
| D0 | 저장소 뼈대, 첫 커밋 | 완료 (GitHub push) |
| D1–2 | 기반 구축 | **완료.** "기반 완료 기준" 6개 모두 확인, 기준선 `experiments/baseline.md` |
| D3–5 | 공개 실험 O1–O8 | 다음 할 일 |

남은 확인 사항:
- 지금 Docker 할당은 8GB, CPU 4개다. 10GB/6CPU 로 올리면 기준선을 다시 측정한다
- Mac 디스크 여유는 약 13GB 다. 실험 전에 `docker system df` 로 확인한다

## 파이프라인 흐름

```mermaid
flowchart LR
  subgraph GEN[부하 생성기 generator]
    G1[앱 이벤트]
    G2[POS 판매]
    G3[광고 이벤트]
    G4[주문·취소·환불]
    G5[재고 변동]
  end

  subgraph PG[(Postgres)]
    SHOP[(shop: orders, inventory,<br/>pos_publish_log)]
    INS[(insights: brand_sales_minute)]
  end

  G1 -->|gen-app| T1[app.events]
  G2 -->|gen-pos| T2[pos.sales]
  G3 -->|gen-ads| T3[ads.events]
  G4 -->|INSERT/UPDATE| SHOP
  G5 -->|UPSERT| SHOP
  G2 -. ack 받은 판매 합계 .-> SHOP

  SHOP -->|WAL pgoutput| DBZ[Debezium<br/>Kafka Connect]
  DBZ --> T4[orders.cdc]
  DBZ --> T5[inventory.cdc]

  subgraph K[Kafka 3대 KRaft · 토픽 6파티션 RF3]
    T1
    T2
    T3
    T4
    T5
  end

  T2 --> AGG[집계 컨슈머<br/>sales-aggregator]
  T4 --> AGG
  AGG -->|브랜드·상품·분·채널 upsert| INS

  VER[make verify] -. 원천 합계 .-> SHOP
  VER -. 결과 합계 .-> INS
```

1. **생성기**는 스트림마다 스레드 하나로 목표 유량을 따라간다.
   - 앱·POS·광고는 Kafka 로 직접 보낸다(프로듀서 `gen-app`, `gen-pos`, `gen-ads`).
   - 주문·재고는 Postgres `shop` 에 쓴다.
   - POS 는 Kafka ack 를 받은 판매만 `pos_publish_log` 에 브랜드·분 단위로 적는다. 정합성 검사의 원천이다.
2. **Debezium** 이 `shop` 의 WAL 을 읽어 `orders.cdc`, `inventory.cdc` 로 보낸다. JSON 에 스키마를 함께 싣기 때문에 메시지가 건당 약 4KB 다.
3. **집계 컨슈머**는 `pos.sales` 와 `orders.cdc` 를 읽는다. poll 한 번 분량을 브랜드·상품·분·채널로 모아 `insights.brand_sales_minute` 에 한 트랜잭션으로 더한다.
   - 결제(PAID) 는 더하고, 취소(CANCELLED)·환불(REFUNDED) 은 뺀다.
   - 오프셋은 기본값인 자동 커밋을 따른다.
4. **종단 지연**은 이벤트의 event time 부터 결과 DB 커밋 시각까지를 레코드마다 잰다.
5. `app.events`, `ads.events`, `inventory.cdc` 는 아직 읽는 곳이 없다. 부하로만 쓰이고, 데이터 상품 2·3 과 D10 Flink 단계에서 쓸 예정이다.

## 모니터링 흐름

- 브로커·Connect·생성기·집계기: JMX exporter(:9404) 가 Kafka 공식 지표 이름 그대로 내보낸다. 생성기·집계기의 앱 지표(목표 유량, 종단 지연, 싱크)는 :9405 로 나간다.
- 컨슈머 lag 은 kafka-exporter, 컨테이너 CPU·메모리·디스크는 cAdvisor 가 낸다.
- Prometheus 가 5초마다 수집하고, Grafana 대시보드 "계층별"(홈) 로 본다.

## 다시 시작할 때

```bash
make up                                   # 데이터가 남아 있으면 이어서 뜬다
make clean && make up                     # 깨끗하게 다시 시작
python3 scripts/snapshot.py --window 5m   # 측정 요약
```

## 파일 안내

| 경로 | 내용 |
|---|---|
| `docker-compose.yml` | 전체 구성 |
| `infra/` | Kafka 이미지·토픽 생성, Postgres 스키마, Debezium 커넥터, JMX 규칙 |
| `apps/` | Java 21 생성기·집계기·정합성 검사 (`lab.insight.*`) |
| `config/clients/` | 프로듀서·컨슈머 설정 파일 (기본은 비어 있음 = Kafka 기본값) |
| `monitoring/` | Prometheus 설정, Grafana 대시보드(`gen_dashboard.py` 로 생성) |
| `scripts/` | 브로커 정지·재시작, 측정 요약 |
| `docs/config.md` | 기본값에서 바꾼 모든 값과 이유 |
| `experiments/baseline.md` | 기준선 측정과 관찰 |
