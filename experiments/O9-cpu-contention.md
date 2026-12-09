# O9: CPU 할당과 CDC 지연

## 질문

Docker CPU 를 4개에서 6개로 늘리자 피크에서 online(주문 DB → Debezium → Kafka) 종단 지연 p99 가 29.7초에서 3.5초로 줄었다([baseline.md](baseline.md)).
CPU 는 1.5배 늘었을 뿐인데 지연이 10분의 1이 된 이유가 정말 CPU 경합인가?

## 가설 (측정 전에 쓴다)

1. **원인은 CPU 경합이다.** CPU 4개에서는 평균 사용률이 약 80%(3.2/4 코어)였다. 순간적으로는 꽉 차서 Debezium 스레드가 CPU 를 기다렸다.
2. **지연이 비례하지 않는 이유는 밀림이 누적되기 때문이다.** Debezium 처리 속도가 유입(초당 약 3,000건)보다 몇 %만 모자라도, 밀린 건수가 피크 유지 시간 동안 계속 쌓인다. 그래서 지연은 몇 초가 아니라 몇십 초로 커진다.
3. **확인 방법:** 가설 1이 맞다면 CPU 4개에서 다음이 Debezium 뒤처짐과 같은 시점에 함께 오른다.
   - CPU 대기 시간: VM 의 `/proc/pressure/cpu`, 컨테이너별 cgroup `cpu.pressure`
   - Debezium 의 처리량 부족: 유입과 처리량의 차이

틀릴 수 있는 지점:
- 두 기준선은 다른 날, 맥의 다른 상태(스왑 사용량, 다른 앱)에서 한 번씩만 쟀다. 차이의 일부가 호스트 상태 탓일 수 있다.

## 조건

- 환경: 로컬 Docker (MacBook M2 8코어 16GB), Docker 메모리 8GB
- 고정한 변수: 모든 Kafka·Debezium 설정 기본값, 컨슈머 1대, `PROFILE=peak`, 다른 앱 종료, `make clean` 후 기동
- 바꾼 변수와 값: Docker CPU 4 / 6 (각 2회 이상)
- 부하 프로필: peak (유지 300초)
- 추가 수집:
  - CPU 압력(PSI), cAdvisor `container_cpu_cfs_throttled_seconds_total`
  - Debezium `MilliSecondsBehindSource`, `QueueRemainingCapacity`
  - 맥 스왑 사용량 (측정 전후)

## 결과

(측정 후 채운다)

## 결론

- 가설과 달랐던 점:
- 이 환경에서의 권장 설정:
- 다른 환경이면 달라질 것:
