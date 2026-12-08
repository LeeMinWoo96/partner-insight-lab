# 클라이언트 설정 파일

이 폴더는 생성기·집계기 컨테이너의 `/config` 에 마운트된다. 파일이 없거나 비어 있으면 **Kafka 클라이언트 기본값**을 그대로 쓴다.

| 파일 | 적용 대상 |
|---|---|
| `producer.properties` | 생성기의 모든 프로듀서 (gen-app, gen-pos, gen-ads) |
| `producer.<stream>.properties` | 특정 스트림 프로듀서만. stream = `app`, `pos`, `ads` |
| `consumer.properties` | 집계 컨슈머 (sales-aggregator) |

우선순위 (아래가 이김): `producer.properties` → `producer.<stream>.properties` → 환경 변수 `PRODUCER_*` → `PRODUCER_<STREAM>__*`

예: `producer.pos.properties`

```properties
linger.ms=20
compression.type=lz4
```

바꾼 뒤 `make load PROFILE=...` (생성기) 또는 `docker compose up -d --force-recreate aggregator` 로 다시 띄운다.
적용된 값은 시작 로그의 `producer[pos] overrides ...` 줄과 Kafka 가 찍는 `ProducerConfig values` 로 확인한다.
실험이 끝나면 되돌려서 기본값 상태로 둔다.
