# 기반 구축 지시문 (D1–2)

이 저장소의 목적은 기능 구현이 아니라 **부하 실험과 장애 진단 기록**이다. README.md와 docs/plan.md를 먼저 읽고, 아래 기준으로 실습 기반을 만들어 줘.

## 원칙

1. **기본값으로 시작한다.** Kafka·클라이언트 설정을 미리 튜닝하지 마. 실험할 여지를 남겨야 한다. 바꿔야만 돌아가는 값만 바꾸고, 바꾼 값은 전부 `docs/config.md`에 "값 / 이유 / 기본값 / 대안" 표로 남겨.
2. **모든 클라이언트 설정은 코드 수정 없이 바꿀 수 있어야 한다.** 프로듀서·컨슈머·싱크 설정은 설정 파일이나 환경 변수로 주입하고, `docker-compose.override.yml`이나 별도 설정 파일로 덮어쓸 수 있게 해.
3. **부하 생성기가 병목이 되면 안 된다.** 목표 유량과 실제 발행 유량, 생성기 CPU를 대시보드에서 비교할 수 있게 해.
4. 큰 결정(언어, 이미지, 스키마 형식)은 진행 전에 나에게 확인해. 작은 단위로 커밋해.

## 환경 제약

- MacBook Apple M2, RAM 16GB, 8코어, 디스크 여유 약 27GB
- Docker Desktop에 메모리 약 10GB, CPU 6개 정도를 할당할 예정. 전체 구성이 이 안에 들어와야 한다
- 토픽 보존은 짧게 (`retention.ms` 1시간 내외, 세그먼트도 작게)

## 구성 요소

| 구성 | 내용 |
|---|---|
| Kafka | 최신 안정 4.x, KRaft, 3노드(combined 모드 가능). 브로커당 힙 1GB 내외. 컨슈머 그룹 프로토콜은 기본값 유지 |
| Postgres | 주문·재고 원천 DB(`wal_level=logical`), 인사이트 결과 DB(별도 DB 또는 스키마) |
| Debezium | Kafka Connect + Debezium Postgres 커넥터로 `orders.cdc`, `inventory.cdc` 생성 |
| 부하 생성기 | 앱 이벤트, POS 판매, 광고 이벤트는 Kafka로 직접 발행. 주문·재고는 Postgres에 써서 CDC로 흘러가게 |
| 컨슈머 집계 | 데이터 상품 1번(브랜드 실시간 판매 현황): 온라인 주문 + POS 판매를 브랜드·상품·분 단위로 집계해 결과 DB에 저장 |
| 모니터링 | Prometheus + Grafana. 브로커·Connect·Java 클라이언트는 JMX exporter, 컨슈머 lag은 kafka-exporter 등 |

**클라이언트 언어 제안: Java 21 + 순수 `kafka-clients` (Spring 없이).** 공식 문서와 같은 설정 의미와 지표 이름(`batch-size-avg`, `records-lag-max` 등)을 그대로 쓰기 위해서야. 프레임워크가 설정을 가리지 않게 순수 클라이언트를 쓴다. 다른 선택을 하려면 이유와 함께 먼저 제안해 줘.

## 도메인 데이터

- README의 토픽 표(키, 평소·피크 유량 가정)를 따른다
- 브랜드 약 2,000개, 매장 1,000곳, 상품 수만 개. 브랜드 인기도는 롱테일 분포
- 모든 이벤트에 고유 이벤트 ID와 발생 시각(event time)을 넣는다
- 형식은 우선 JSON (스키마 레지스트리는 나중에 필요하면)

## 부하 프로필

명령 한 줄로 전환할 수 있게 해 줘 (예: `make load PROFILE=peak`).

- `normal`: 평소 유량
- `peak`: 대형 할인 행사. 수 분에 걸쳐 평소의 5~10배까지 올라감
- `hot-brand`: 특정 브랜드 단독 특가. 일부 브랜드에 트래픽 집중
- 유량 배수, 지속 시간, 메시지 크기는 인자로 조절

## 실험 지원 기능

- 컨슈머의 레코드당 처리 지연을 인위적으로 넣는 옵션 (O5용)
- 메시지 크기를 1KB~100KB로 바꾸는 옵션 (O8용)
- 브로커 1대 정지·재시작 스크립트 (O2, O7용)
- 컨테이너별 CPU·메모리 제한을 override 파일로 걸 수 있게

## 대시보드

계층별로 한 화면에 볼 수 있게 해 줘.

- **부하 생성기**: 목표 유량 vs 실제 발행 유량, CPU
- **프로듀서**: `record-send-rate`, `batch-size-avg`, `record-queue-time-avg`, `request-latency-avg`, `compression-rate-avg`, `record-error-rate`, `record-retry-rate`
- **브로커**: 브로커별 BytesIn/Out, 리더 파티션 수, 요청 핸들러·네트워크 프로세서 유휴율, UnderReplicatedPartitions, IsrShrinks/Expands, 요청 유형별 처리 시간
- **컨슈머**: 파티션별 lag, `records-consumed-rate`, `fetch-latency-avg`, 리밸런싱 횟수, poll 간격
- **싱크**: 쓰기 지연, 초당 쓰기 수
- **종단 지연**: event time에서 결과 DB 반영까지 p50/p99
- **컨테이너**: CPU, 메모리, 디스크 I/O

## 정합성 검사

`make verify` 한 번으로 원천 합계(주문 DB + POS 발행 기록)와 결과 DB 합계를 브랜드별로 비교하고, 차이가 있으면 출력하게 해 줘.

## 완료 기준

docs/plan.md의 "기반 완료 기준"을 전부 통과하고, `experiments/baseline.md`에 다음을 남기면 끝이다.

- `normal`, `peak` 프로필에서 처리량, 종단 지연 p50/p99, 브로커·컨슈머 CPU
- 이 노트북에서 처음 막히는 지점이 어디로 보이는지 (관찰만, 튜닝은 하지 않음)

## 하지 말 것

- 실제 회사명, 내부 시스템명 사용
- 미리 튜닝 (특히 배치, 압축, fetch, poll 관련 값)
- 장애 시나리오나 정답을 추측해서 대비 코드 넣기
