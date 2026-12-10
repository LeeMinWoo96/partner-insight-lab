# 자주 쓰는 명령. 자세한 설명은 README "실행 방법" 과 docs/load-profiles.md
SHELL := /bin/bash
COMPOSE := docker compose

# 부하 프로필 인자 (make load PROFILE=peak MULTIPLIER=0.5 ...)
PROFILE ?= normal
MULTIPLIER ?= 1
DURATION_SEC ?= 0
MESSAGE_SIZE_BYTES ?= 0
LOAD_VARS = PROFILE MULTIPLIER DURATION_SEC MESSAGE_SIZE_BYTES PEAK_FACTOR PEAK_WARMUP_SEC PEAK_RAMP_SEC \
            PEAK_HOLD_SEC HOT_BRANDS HOT_BRAND_IDS HOT_SHARE HOT_RATE_FACTOR STREAMS
export $(LOAD_VARS) PROCESSING_DELAY_US

.PHONY: up down clean ps logs build load load-stop delay consumers verify broker-stop broker-kill broker-start \
        broker-restart topics lag dashboard urls

up: ## 전체 기동 (부하 생성기는 normal 로 시작)
	$(COMPOSE) up -d --build
	@$(MAKE) --no-print-directory urls

down: ## 정지 (데이터 유지)
	$(COMPOSE) down

clean: ## 정지 + 볼륨(토픽·DB·지표) 삭제
	$(COMPOSE) down -v

ps:
	$(COMPOSE) ps -a

logs: ## make logs S=aggregator
	$(COMPOSE) logs -f --tail=100 $(S)

build:
	$(COMPOSE) build

load: ## 부하 프로필 전환: make load PROFILE=peak|normal|hot-brand [MULTIPLIER= DURATION_SEC= MESSAGE_SIZE_BYTES= ...]
	@echo "PROFILE=$(PROFILE) MULTIPLIER=$(MULTIPLIER) DURATION_SEC=$(DURATION_SEC) MESSAGE_SIZE_BYTES=$(MESSAGE_SIZE_BYTES)"
	$(COMPOSE) up -d --no-deps --force-recreate generator

load-stop: ## 부하 생성 중지
	$(COMPOSE) stop generator

delay: ## 컨슈머 레코드당 처리 지연(O5): make delay US=500
	PROCESSING_DELAY_US=$(US) $(COMPOSE) up -d --no-deps --force-recreate aggregator

consumers: ## 컨슈머 수 변경(O4): make consumers N=3
	$(COMPOSE) up -d --no-deps --scale aggregator=$(N) aggregator

verify: ## 정합성 검사: 원천 합계 vs 결과 DB 합계 (브랜드별)
	$(COMPOSE) run --rm --no-deps verify

broker-stop: ## make broker-stop N=2
	scripts/broker.sh stop $(N)
broker-kill:
	scripts/broker.sh kill $(N)
broker-start:
	scripts/broker.sh start $(N)
broker-restart: ## make broker-restart N=2 WAIT=30
	scripts/broker.sh restart $(N) $(or $(WAIT),30)

topics: ## 토픽 설정·리더 분포
	$(COMPOSE) exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:9092 --describe \
	  --topic 'app.events|pos.sales|ads.events|orders.cdc|inventory.cdc'

lag: ## 컨슈머 그룹 lag
	$(COMPOSE) exec kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka-1:9092 \
	  --describe --group sales-aggregator

dashboard: ## 대시보드 JSON 다시 생성
	python3 monitoring/grafana/gen_dashboard.py

urls:
	@echo "Grafana    http://localhost:3000  (계층별 대시보드가 홈)"
	@echo "Prometheus http://localhost:9090"
	@echo "Debezium   http://localhost:8083/connectors/shop-cdc/status"
	@echo "Kafka      localhost:19092,localhost:29092,localhost:39092 / Postgres localhost:15432 (postgres/postgres)"
