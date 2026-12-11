# 브랜드 파트너 실시간 인사이트 플랫폼: 스트리밍 튜닝·장애 대응 실습

> 가상의 H&B 리테일러를 무대로, 협력 브랜드에게 실시간 판매·재고·광고 성과를 제공하는 스트리밍 파이프라인을 만들고
> **부하를 걸고, 설정을 바꿔 측정하고, 모르는 상태로 주입된 장애를 진단한 기록**이다.
> 기능 구현보다 `experiments/`와 `incidents/`가 이 저장소의 본체다.

## 한눈에 보기

```mermaid
flowchart LR
  GEN["부하 생성기<br/>(가짜 데이터, Java)"]

  subgraph SRC["원천"]
    SHOP[("Postgres shop<br/>orders · inventory")]
  end

  DBZ["Debezium<br/>(Kafka Connect)"]

  subgraph K["Kafka 3대 · KRaft · 토픽 6파티션 · 복제 3"]
    APP["app.events"]
    ADS["ads.events"]
    POS["pos.sales"]
    ORD["orders.cdc"]
    INV["inventory.cdc"]
  end

  AGG["집계 컨슈머<br/>sales-aggregator"]
  INS[("Postgres insights<br/>brand_sales_minute")]
  FL["Flink 세션·전환 집계<br/>(D10 예정)"]

  GEN -- "① DB에 쓰기<br/>주문·취소·환불, 재고" --> SHOP
  SHOP -- "WAL 변경분 (CDC)" --> DBZ
  DBZ --> ORD
  DBZ --> INV
  GEN -- "② Kafka로 직접<br/>앱·POS·광고" --> APP
  GEN --> ADS
  GEN --> POS
  POS --> AGG
  ORD --> AGG
  AGG -- "브랜드·상품·분 합산" --> INS
  APP -.-> FL
  ADS -.-> FL

  classDef used fill:#E1F5EE,stroke:#0F6E56,color:#085041
  classDef idle fill:#F1EFE8,stroke:#888780,color:#444441
  classDef db fill:#EEEDFE,stroke:#534AB7,color:#3C3489
  classDef plan fill:#fff,stroke:#888780,stroke-dasharray:4 3,color:#5F5E5A
  class POS,ORD,AGG used
  class APP,ADS,INV idle
  class SHOP,INS db
  class FL plan
```

- **데이터는 모두 부하 생성기가 만든다.** 두 경로로 Kafka 에 들어온다: ① 주문·재고는 DB 에 쓰고 Debezium 이 변경분을 옮긴다(CDC), ② 앱·POS·광고는 Kafka 로 바로 보낸다.
- **집계 컨슈머**는 초록색 두 토픽(`pos.sales`, `orders.cdc`)을 읽어 브랜드별 실시간 판매 현황(데이터 상품 1)을 `insights` DB 에 쌓는다. 회색 토픽은 아직 부하로만 쓰인다.
- **전부 로컬 Docker 컨테이너다.** `make up` 한 번에 뜨고, http://localhost:3000 (Grafana) 에서 계층별 지표를 본다. 실행 방법은 [아래](#실행-방법), 바꾼 설정은 [docs/config.md](docs/config.md).
- **데이터 한 건이 실제로 어떻게 흐르는지**는 [docs/walkthrough.md](docs/walkthrough.md) 에서 명령어로 직접 따라가 본다.
- 헷갈리기 쉬운 개념(Kafka Connect 와 Debezium, 로그 기반 CDC, ISR·leader 선출)은 [docs/concepts.md](docs/concepts.md) 에 정리했다.

| 단계 | 상태 |
|---|---|
| 기반 구축 (D1–2) | 완료 · 기준선 [experiments/baseline.md](experiments/baseline.md) |
| 공개 실험 O1–O9 (D3–5) | 다음 |
| 블라인드 장애 B1–B10 | 예정 |

### 대시보드 (기준선: 평소 → 행사 피크 → 평소)

Grafana "계층별" 대시보드에서 `make load PROFILE=peak` 를 한 번 돌린 24분 구간이다. 평소 초당 7,550건으로 시작해, 3분에 걸쳐 46,000건까지 올리고 5분 유지한 뒤 다시 내린다.

**부하 생성기:** 목표 유량(계단 모양)을 실제 발행이 그대로 따라가는지 먼저 본다. 07:29 의 튀는 지점은 Docker VM 전체가 몇 초 멈춘 순간이다(생성기 GC 7초, 맥 스왑 영향으로 추정). [experiments/baseline.md](experiments/baseline.md) 참고.

![부하 생성기](docs/images/grafana-overview.png)

**브로커:** 브로커 3대에 유입이 고르게 나뉘고, 요청 핸들러·네트워크 유휴율은 피크에서도 95% 이상이다. 브로커는 아직 한가하다.

![브로커](docs/images/grafana-broker.png)

**컨슈머:** 피크에서 파티션별 lag 이 쌓이기 시작하고, 07:29 멈춤 뒤에 몰린 메시지로 크게 튀었다가 피크가 끝나며 빠진다.

![컨슈머](docs/images/grafana-consumer.png)

**종단 지연:** 판매 발생 시각부터 결과 DB 반영까지. online(주문 DB → Debezium) 이 pos(Kafka 직행) 보다 늘 느리다. 피크에서 Debezium 처리량이 초당 약 3,000건까지 올라간다.

![종단 지연](docs/images/grafana-e2e.png)

## 왜 만들었나

<!-- 직접 쓰기: 개념은 알지만 부하·튜닝·환경별 설정 경험이 부족했던 점, 그래서 무엇을 목표로 했는지 3~4줄 -->

## 도메인

가상 리테일러 설정 (부하 모델의 근거, 실제 회사와 무관한 가정값)

- 온라인몰 + 오프라인 매장 1,000곳, 협력 브랜드 약 2,000곳
- 평소와 대형 할인 행사 피크를 구분해 부하를 건다

| 원천 | 토픽 | 수집 방식 | 키 | 평소 유량 (가정) | 피크 유량 (가정) |
|---|---|---|---|---|---|
| 주문 DB (주문·취소·환불) | `orders.cdc` | Debezium CDC | 주문 ID | 50/s | 1,000/s |
| 앱 행동 이벤트 | `app.events` | 앱 → 프로듀서 | 세션 ID | 5,000/s | 30,000/s |
| 매장 POS 판매 | `pos.sales` | 매장 서버 → 프로듀서 | 매장 ID | 300/s | 3,000/s |
| 재고 변동 | `inventory.cdc` | Debezium CDC | 상품×매장 | 200/s | 2,000/s |
| 광고 노출·클릭 | `ads.events` | 광고 서버 → 프로듀서 | 브랜드 ID | 2,000/s | 10,000/s |

## 데이터 상품

| # | 상품 | 내용 | 상태 |
|---|---|---|---|
| 1 | 브랜드 실시간 판매 현황 | 온라인 + 매장 합산, 브랜드·상품별 | 필수 |
| 2 | 재고 품절 임박 알림 | 판매 속도와 현재 재고로 매장별 품절 예상 시점 | 2·3 중 택1 |
| 3 | 광고 전환 성과 | 광고 클릭 후 일정 시간 내 구매 연결 | 2·3 중 택1 |
| 4 | 카테고리 벤치마크 | 카테고리 내 순위, 경쟁 브랜드는 묶은 값만 | 여유 시 |

## 구성 요소

모두 `docker-compose.yml` 의 컨테이너다.

| 컨테이너 | 역할 | 주소 (호스트) |
|---|---|---|
| `kafka-1` · `kafka-2` · `kafka-3` | Kafka 4.4 브로커 겸 컨트롤러 (KRaft combined) | `localhost:19092` · `29092` · `39092` |
| `postgres` | Postgres 17. `shop`(원천, `wal_level=logical`) 과 `insights`(결과) DB | `localhost:15432` |
| `kafka-connect` | Kafka Connect 워커. 그 위에서 Debezium 3.7 Postgres 커넥터 `shop-cdc` 가 돈다 | http://localhost:8083 |
| `generator` | 부하 생성기 (Java 21, 순수 `kafka-clients`) | 지표 :9404 / :9405 |
| `aggregator` | 집계 컨슈머 (Java 21). `make consumers N=3` 으로 늘린다 | 지표 :9404 / :9405 |
| `prometheus` · `grafana` | 지표 수집(5초) · 대시보드 | http://localhost:9090 · http://localhost:3000 |
| `kafka-exporter` · `cadvisor` | 컨슈머 lag · 컨테이너 CPU/메모리/디스크 | - |
| `kafka-init` · `kafka-connect-init` | 토픽 생성 · 커넥터 등록 (한 번 실행 후 종료) | - |

지표 흐름: 브로커·Connect·Java 앱은 JMX exporter 가 Kafka 공식 지표 이름 그대로 내보내고, Prometheus 가 모아 Grafana "계층별" 대시보드(생성기 → 프로듀서 → 브로커 → 컨슈머 → 싱크 → 종단 지연 → 컨테이너)로 보여준다.

## 실행 방법

필요한 것: Docker Desktop (메모리 약 10GB, CPU 6개 할당 권장), `make`, `python3`(측정 요약용). JDK 는 필요 없다(이미지 안에서 빌드).

```bash
make up          # = docker compose up -d --build. 부하 생성기는 normal 프로필로 바로 시작
```

| 주소 | 내용 |
|---|---|
| http://localhost:3000 | Grafana. 홈이 계층별 대시보드(요약 → 생성기 → 프로듀서 → 브로커 → 컨슈머 → 싱크 → 종단 지연 → 컨테이너) |
| http://localhost:9090 | Prometheus |
| http://localhost:8083/connectors/shop-cdc/status | Debezium 커넥터 상태 |
| `localhost:19092,29092,39092` | Kafka (호스트에서 접속) |
| `localhost:15432` | Postgres (`postgres`/`postgres`, DB `shop`, `insights`) |

### 부하 프로필

```bash
make load PROFILE=normal                    # 평소 유량 (README 도메인 표)
make load PROFILE=peak                      # 1분 평소 → 3분 동안 피크까지 증가 → 5분 유지 → 3분 감소 → 평소
make load PROFILE=hot-brand                 # 유량 2배, 늘어난 만큼 브랜드 101~103 에 집중
make load PROFILE=peak MULTIPLIER=0.5 PEAK_HOLD_SEC=600 MESSAGE_SIZE_BYTES=10240
make load-stop
```

| 인자 | 기본 | 의미 |
|---|---|---|
| `MULTIPLIER` | 1 | 모든 유량에 곱하는 배수 |
| `DURATION_SEC` | 0 | 이 시간 뒤 목표 유량 0 (0 = 끝없이) |
| `MESSAGE_SIZE_BYTES` | 0 | 앱·POS·광고 메시지를 이 크기로 채운다(O8, 1024~102400). 0 = 원래 크기(약 200B). **디스크 주의:** 10KB × 평소 유량이면 약 75MB/s 라 `MULTIPLIER`·`STREAMS` 로 줄여서 쓴다 |
| `PEAK_FACTOR` | (없음) | 주면 피크 = 평소 × 이 값. 없으면 README 표의 피크 가정값 |
| `PEAK_WARMUP_SEC` / `PEAK_RAMP_SEC` / `PEAK_HOLD_SEC` | 60 / 180 / 300 | 피크 모양 |
| `HOT_BRANDS` / `HOT_BRAND_IDS` / `HOT_SHARE` / `HOT_RATE_FACTOR` | 3 / (101,102,103) / 0.5 / 2 | 핫 브랜드 수·ID, 핫 브랜드로 가는 비율, 유량 배수 |
| `STREAMS` | app,pos,ads,orders,inventory | 켤 스트림 |

### 실험 지원

```bash
make delay US=500                 # 컨슈머 레코드당 처리 지연 500µs (O5). US=0 으로 해제
make consumers N=3                # 컨슈머 3대 (O4). 파티션은 토픽당 6개
make broker-stop N=2              # 브로커 2 정상 종료 (O2, O7). broker-kill 은 SIGKILL
make broker-start N=2
make broker-restart N=2 WAIT=60   # 정지 → 60초 → 시작
make verify                       # 정합성 검사 (아래)
make topics / make lag            # 토픽 리더 분포 / 컨슈머 그룹 lag
python3 scripts/snapshot.py --window 5m   # 측정 구간 요약표 (처리량, 종단 지연, CPU)
```

- 클라이언트 설정 변경: `config/clients/README.md` (파일 또는 `PRODUCER_*`/`CONSUMER_*` 환경 변수, 코드 수정 없음)
- 컨테이너 CPU·메모리 제한: `COMPOSE_FILE=docker-compose.yml:docker-compose.limits.yml make up`
- 기본값에서 바꾼 모든 설정과 이유: [docs/config.md](docs/config.md)

### 정합성 검사

`make verify` 는 기준 시각(지금 - 2분, 분 단위 내림) 이전 구간에서 브랜드별로 비교한다.

- online: 주문 DB 의 결제 품목 합계 - 취소·환불 품목 합계 vs 결과 DB `channel='online'`
- pos: 생성기의 POS 발행 기록(`shop.pos_publish_log`, Kafka ack 기준) vs 결과 DB `channel='pos'`

차이가 있으면 상위 10개 브랜드와 컨슈머 lag 을 함께 출력하고 종료 코드 1 을 낸다. 부하를 멈추고 lag 이 빠진 뒤 돌리면 가장 엄격하다.

### 정리

```bash
make down        # 멈춤 (데이터 유지)
make clean       # 멈춤 + 토픽·DB·지표 삭제
```

## 실험 결과

| # | 실험 | 변수 | 결론 (한 줄) | 기록 |
|---|---|---|---|---|
| O1 | 배치 | `linger.ms` × `batch.size` | | |
| O2 | 내구성 | `acks` × `min.insync.replicas` + 브로커 종료 | | |
| O3 | 압축 | 압축 방식 × 데이터 유형 | | |
| O4 | 병렬도 | 파티션 수 × 컨슈머 수 | | |
| O5 | 컨슈머 poll | `max.poll.records` 등 | | |
| O6 | 정확성 비용 | 멱등 프로듀서, 트랜잭션 on/off | | |
| O7 | 복제 | 복제 계수 1 vs 3 + 브로커 장애 | | |
| O8 | 메시지 크기 | 1KB vs 100KB | | |
| O9 | CPU 할당 | Docker CPU 4 vs 6, CDC 지연이 비례하지 않는 이유 | | [가설](experiments/O9-cpu-contention.md) |

## 장애 대응 기록

증상만 보고 블라인드로 진단했다. 근본 원인은 진단을 마친 뒤 채운다.

| # | 사건 (증상) | 진단 소요 | 근본 원인 | 기록 |
|---|---|---|---|---|
| B1 | 신규 매장 POS 연동 후 판매 집계가 밀림 | | | |
| B2 | 단독 특가 시작 후 일부 브랜드 현황만 지연 | | | |
| B3 | 광고 전환 처리가 쌓였다 풀리기를 반복 | | | |
| B4 | 파트너 문의: 브랜드 매출 리포트가 주문 원장보다 많음 | | | |
| B5 | 대형 할인 행사 직후 판매 현황판 수십 분 지연 | | | |
| B6 | 라이브커머스 중 판매 수량이 수 초 늦게 반영 | | | |
| B7 | 앱 이벤트 수집 처리량 급감 | | | |
| B8 | 정기 점검 후 재시작했더니 한 브로커만 바쁨 | | | |
| B9 | 주문 이벤트 발행 간헐적 타임아웃 | | | |
| B10 | 장바구니→구매 전환 집계 작업 체크포인트 실패 | | | |

## 로컬 vs 클라우드

<!-- 같은 실험을 노트북(Docker)과 클라우드 다중 노드에서 돌린 결과 비교 -->

## 튜닝 플레이북

증상 → 확인할 지표 → 원인 → 조치: [playbook.md](playbook.md)

## 배운 것

<!-- 마지막 날 직접 쓰기 -->
