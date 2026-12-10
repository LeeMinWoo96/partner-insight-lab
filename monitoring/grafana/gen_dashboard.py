#!/usr/bin/env python3
"""계층별 대시보드(lab-layers.json)를 만든다.

참고: JMX exporter 는 Kafka 의 *-total 지표 이름에서 _total 을 뗀다 (rebalance-total → ..._rebalance).

패널을 고치면 이 파일을 고치고 다시 생성한다:
    python3 monitoring/grafana/gen_dashboard.py
Grafana UI 에서 고친 것은 저장되지만 이 파일로 다시 만들면 덮어쓴다.
"""
import json
import pathlib

OUT = pathlib.Path(__file__).parent / "dashboards" / "lab-layers.json"
DS = {"type": "prometheus", "uid": "prometheus"}

panels = []
_id = 0
_y = 0
_x = 0
_row_h = 0


def _next_id():
    global _id
    _id += 1
    return _id


def row(title):
    global _y, _x, _row_h
    _y += _row_h
    _x, _row_h = 0, 0
    panels.append({"type": "row", "title": title, "id": _next_id(), "collapsed": False,
                   "gridPos": {"h": 1, "w": 24, "x": 0, "y": _y}, "panels": []})
    _y += 1


def _place(w, h):
    global _x, _y, _row_h
    if _x + w > 24:
        _y += _row_h
        _x, _row_h = 0, 0
    pos = {"h": h, "w": w, "x": _x, "y": _y}
    _x += w
    _row_h = max(_row_h, h)
    return pos


def ts(title, targets, unit="short", w=8, h=8, desc=None, min0=True, stack=False):
    """targets: [(expr, legend), ...]"""
    p = {
        "type": "timeseries", "title": title, "id": _next_id(), "datasource": DS,
        "gridPos": _place(w, h),
        "fieldConfig": {"defaults": {
            "unit": unit,
            "custom": {"lineWidth": 1, "fillOpacity": 10 if stack else 0, "showPoints": "never",
                       "stacking": {"mode": "normal" if stack else "none"}},
            **({"min": 0} if min0 else {}),
        }, "overrides": []},
        "options": {"legend": {"displayMode": "table", "placement": "right" if w >= 12 else "bottom", "calcs": ["lastNotNull", "max"]},
                    "tooltip": {"mode": "multi", "sort": "desc"}},
        "targets": [{"datasource": DS, "expr": e, "legendFormat": l, "refId": chr(65 + i)}
                    for i, (e, l) in enumerate(targets)],
    }
    if desc:
        p["description"] = desc
    panels.append(p)


def stat(title, expr, unit="short", w=4, h=4, desc=None, thresholds=None):
    p = {
        "type": "stat", "title": title, "id": _next_id(), "datasource": DS,
        "gridPos": _place(w, h),
        "fieldConfig": {"defaults": {"unit": unit, "thresholds": {
            "mode": "absolute",
            "steps": thresholds or [{"color": "green", "value": None}]}}, "overrides": []},
        "options": {"reduceOptions": {"calcs": ["lastNotNull"]}, "colorMode": "value", "graphMode": "area"},
        "targets": [{"datasource": DS, "expr": expr, "refId": "A"}],
    }
    if desc:
        p["description"] = desc
    panels.append(p)


R = "[30s]"   # 순간 유량
R1 = "[1m]"   # 분위수·유휴율
PROD = 'job=~"generator|kafka-connect"'
CONS = 'job="aggregator"'
GROUP = 'consumergroup="sales-aggregator"'

# ---------------------------------------------------------------- 요약
row("요약")
stat("목표 유량 (생성기 합계)", "sum(generator_target_rate)", "short")
stat("실제 발행 유량", f"sum(rate(generator_published_total{R}))", "short")
stat("종단 지연 p99", f"histogram_quantile(0.99, sum by (le) (rate(e2e_latency_seconds_bucket{R1})))", "s",
     thresholds=[{"color": "green", "value": None}, {"color": "orange", "value": 5}, {"color": "red", "value": 30}])
stat("컨슈머 lag 합계", f"sum(kafka_consumergroup_lag{{{GROUP}}})", "short",
     thresholds=[{"color": "green", "value": None}, {"color": "orange", "value": 10000}, {"color": "red", "value": 100000}])
stat("UnderReplicatedPartitions", "sum(kafka_server_replicamanager_underreplicatedpartitions)", "short",
     thresholds=[{"color": "green", "value": None}, {"color": "red", "value": 1}])
stat("살아있는 브로커", 'sum(up{job="kafka"})', "short",
     thresholds=[{"color": "red", "value": None}, {"color": "orange", "value": 2}, {"color": "green", "value": 3}])

# ---------------------------------------------------------------- 부하 생성기
row("부하 생성기 — 생성기가 병목이 아닌지 먼저 확인")
ts("목표 vs 실제 발행 유량 (건/초)", [
    ("sum by (stream) (generator_target_rate)", "{{stream}} 목표"),
    (f"sum by (stream) (rate(generator_published_total{R}))", "{{stream}} 실제"),
], w=12, desc="실제가 목표보다 낮으면 생성기 또는 그 뒤가 따라오지 못하는 것. 밀림·버림 패널과 함께 본다.")
ts("생성기 CPU (코어)", [
    (f'rate(process_cpu_seconds_total{{job="generator"}}{R})', "JVM 프로세스"),
    (f'sum(rate(container_cpu_usage_seconds_total{{service="generator"}}{R}))', "컨테이너(cAdvisor)"),
], w=6)
ts("일정 밀림 / 버림 / 실패", [
    ("sum by (stream) (generator_schedule_backlog)", "{{stream}} 밀린 건수"),
    (f"sum by (stream) (rate(generator_skipped_total{R}))", "{{stream}} 버림/s"),
    (f"sum by (stream) (rate(generator_failed_total{R}))", "{{stream}} 실패/s"),
], w=6, desc="밀린 건수가 계속 늘거나 버림이 생기면 생성기(또는 send 블로킹)가 목표를 못 따라감")
ts("틱당 발행 호출 시간 p99", [
    (f"histogram_quantile(0.99, sum by (le, stream) (rate(generator_emit_seconds_bucket{R1})))", "{{stream}}"),
], unit="s", w=8, desc="Kafka 스트림은 send() 블로킹(buffer 가득 등), DB 스트림은 트랜잭션 시간")
ts("발행 바이트 (value)", [
    (f"sum by (stream) (rate(generator_payload_bytes_total{R}))", "{{stream}}"),
], unit="Bps", w=8)
ts("생성기 힙 / GC", [
    ('sum(jvm_memory_used_bytes{job="generator",area="heap"})', "heap used"),
    (f'sum(rate(jvm_gc_collection_seconds_sum{{job="generator"}}{R}))', "GC 시간 비율"),
], w=8)

# ---------------------------------------------------------------- 프로듀서
row("프로듀서 (client_id: gen-app, gen-pos, gen-ads, connector-producer-*)")
for metric, title, unit in [
    ("record_send_rate", "record-send-rate", "short"),
    ("batch_size_avg", "batch-size-avg", "bytes"),
    ("record_queue_time_avg", "record-queue-time-avg", "ms"),
    ("request_latency_avg", "request-latency-avg", "ms"),
    ("compression_rate_avg", "compression-rate-avg (압축 후/전)", "percentunit"),
    ("records_per_request_avg", "records-per-request-avg", "short"),
    ("record_error_rate", "record-error-rate", "short"),
    ("record_retry_rate", "record-retry-rate", "short"),
    ("bufferpool_wait_ratio", "bufferpool-wait-ratio", "percentunit"),
]:
    ts(title, [(f"kafka_producer_producer_metrics_{metric}{{{PROD}}}", "{{client_id}}")], unit=unit, w=8)

# ---------------------------------------------------------------- 브로커
row("브로커")
ts("BytesIn (브로커별)", [
    (f'rate(kafka_server_brokertopicmetrics_bytesinpersec_total{{topic=""}}{R})', "{{instance}}"),
], unit="Bps", w=8)
ts("BytesOut (브로커별)", [
    (f'rate(kafka_server_brokertopicmetrics_bytesoutpersec_total{{topic=""}}{R})', "{{instance}}"),
], unit="Bps", w=8)
ts("MessagesIn (토픽별)", [
    (f'sum by (topic) (rate(kafka_server_brokertopicmetrics_messagesinpersec_total{{topic!=""}}{R}))', "{{topic}}"),
], w=8)
ts("리더 파티션 수 / 파티션 수", [
    ("kafka_server_replicamanager_leadercount", "{{instance}} 리더"),
    ("kafka_server_replicamanager_partitioncount", "{{instance}} 전체"),
], w=8)
ts("요청 핸들러 유휴율", [
    (f"rate(kafka_server_requesthandler_idle_ns_total{R1}) / 1e9", "{{instance}}"),
], unit="percentunit", w=8, desc="0 에 가까울수록 I/O 스레드가 바쁨")
ts("네트워크 프로세서 유휴율", [
    ("kafka_network_processor_avg_idle_ratio", "{{instance}}"),
], unit="percentunit", w=8)
ts("UnderReplicated / UnderMinIsr / Offline", [
    ("kafka_server_replicamanager_underreplicatedpartitions", "{{instance}} URP"),
    ("kafka_server_replicamanager_underminisrpartitioncount", "{{instance}} UnderMinIsr"),
    ("sum(kafka_controller_offlinepartitionscount)", "Offline"),
], w=8)
ts("ISR 축소 / 확장 (/s)", [
    (f"rate(kafka_server_replicamanager_isrshrinks_total{R1})", "{{instance}} shrink"),
    (f"rate(kafka_server_replicamanager_isrexpands_total{R1})", "{{instance}} expand"),
], w=8)
ts("요청 대기열 크기", [
    ("kafka_network_requestchannel_requestqueuesize", "{{instance}}"),
], w=8)
ts("요청 처리 시간 p99 (TotalTime)", [
    ('kafka_network_requestmetrics_totaltime_ms_p99{request=~"Produce|FetchConsumer|FetchFollower|Metadata|OffsetCommit"}',
     "{{instance}} {{request}}"),
], unit="ms", w=12)
ts("Produce 처리 시간 구성 (평균, 브로커 합)", [
    ('avg by (instance) (kafka_network_requestmetrics_requestqueuetime_ms_mean{request="Produce"})', "{{instance}} queue"),
    ('avg by (instance) (kafka_network_requestmetrics_localtime_ms_mean{request="Produce"})', "{{instance}} local"),
    ('avg by (instance) (kafka_network_requestmetrics_remotetime_ms_mean{request="Produce"})', "{{instance}} remote(복제 대기)"),
    ('avg by (instance) (kafka_network_requestmetrics_responsesendtime_ms_mean{request="Produce"})', "{{instance}} send"),
], unit="ms", w=12, desc="remote 가 크면 acks=all 복제 대기, queue 가 크면 핸들러 부족")
ts("요청 수 (유형별)", [
    (f'sum by (request) (rate(kafka_network_requests_total{{request=~"Produce|Fetch|FetchConsumer|FetchFollower|Metadata"}}{R}))',
     "{{request}}"),
], w=8)
ts("브로커 힙", [
    ('sum by (instance) (jvm_memory_used_bytes{job="kafka",area="heap"})', "{{instance}}"),
], unit="bytes", w=8)
ts("브로커 GC 시간 비율", [
    (f'sum by (instance) (rate(jvm_gc_collection_seconds_sum{{job="kafka"}}{R1}))', "{{instance}}"),
], unit="percentunit", w=8)

# ---------------------------------------------------------------- 컨슈머
row("컨슈머 (그룹 sales-aggregator)")
ts("파티션별 lag (kafka-exporter)", [
    (f"kafka_consumergroup_lag{{{GROUP}}}", "{{topic}}-{{partition}}"),
], w=12, stack=True)
ts("records-lag-max (클라이언트)", [
    (f"kafka_consumer_consumer_fetch_manager_metrics_records_lag_max{{{CONS},topic=\"\"}}", "{{client_id}}"),
], w=12)
ts("records-consumed-rate", [
    (f"kafka_consumer_consumer_fetch_manager_metrics_records_consumed_rate{{{CONS},topic!=\"\",partition=\"\"}}",
     "{{client_id}} {{topic}}"),
], w=8)
ts("fetch-latency-avg", [
    (f"kafka_consumer_consumer_fetch_manager_metrics_fetch_latency_avg{{{CONS},topic=\"\"}}", "{{client_id}}"),
], unit="ms", w=8)
ts("리밸런싱 (최근 5분 횟수)", [
    (f"increase(kafka_consumer_consumer_coordinator_metrics_rebalance{{{CONS}}}[5m])", "{{client_id}} rebalance"),
    ("sum by (type) (increase(aggregator_partition_events_total[5m]))", "콜백 {{type}}"),
], w=8)
ts("poll 간격 (time-between-poll)", [
    (f"kafka_consumer_consumer_metrics_time_between_poll_avg{{{CONS}}}", "{{client_id}} avg"),
    (f"kafka_consumer_consumer_metrics_time_between_poll_max{{{CONS}}}", "{{client_id}} max"),
], unit="ms", w=8, desc="max.poll.interval.ms(기본 300000) 에 가까워지면 그룹에서 쫓겨난다")
ts("poll-idle-ratio-avg", [
    (f"kafka_consumer_consumer_metrics_poll_idle_ratio_avg{{{CONS}}}", "{{client_id}}"),
], unit="percentunit", w=8, desc="1 에 가까우면 poll 에서 기다리는 시간이 대부분(처리 여유), 0 이면 처리에 바쁨")
ts("집계기 처리 레코드 (토픽별)", [
    (f"sum by (topic) (rate(aggregator_records_total{R}))", "{{topic}}"),
], w=8)

# ---------------------------------------------------------------- 싱크
row("싱크 (insights.brand_sales_minute)")
ts("쓰기 지연 (트랜잭션)", [
    (f"histogram_quantile(0.5, sum by (le) (rate(sink_write_seconds_bucket{R1})))", "p50"),
    (f"histogram_quantile(0.99, sum by (le) (rate(sink_write_seconds_bucket{R1})))", "p99"),
], unit="s", w=8)
ts("초당 쓰기", [
    (f"sum(rate(sink_rows_written_total{R}))", "rows/s"),
    (f"sum(rate(sink_transactions_total{R}))", "txn/s"),
    (f"sum(rate(sink_errors_total{R}))", "errors/s"),
], w=8)
ts("Postgres 컨테이너 CPU", [
    (f'sum(rate(container_cpu_usage_seconds_total{{service="postgres"}}{R}))', "postgres"),
], w=8)

# ---------------------------------------------------------------- 종단 지연
row("종단 지연 (event time → 결과 DB 커밋)")
ts("종단 지연 p50 / p99 (채널별)", [
    (f"histogram_quantile(0.5, sum by (le, channel) (rate(e2e_latency_seconds_bucket{R1})))", "{{channel}} p50"),
    (f"histogram_quantile(0.99, sum by (le, channel) (rate(e2e_latency_seconds_bucket{R1})))", "{{channel}} p99"),
], unit="s", w=12, desc="online 은 DB 커밋 → Debezium → Kafka → 집계, pos 는 Kafka 직행")
ts("CDC: Debezium 소스 대비 지연 / 처리량", [
    ('debezium_postgres_millisecondsbehindsource{context="streaming"}', "ms behind source"),
    ('sum(kafka_connect_source_task_metrics_source_record_write_rate)', "source-record-write-rate"),
], w=12)

# ---------------------------------------------------------------- 컨테이너
row("컨테이너 (cAdvisor)")
ts("CPU (코어)", [
    (f'sum by (name) (rate(container_cpu_usage_seconds_total{{service!=""}}{R}))', "{{name}}"),
], w=12, stack=True)
ts("메모리 (working set)", [
    ('sum by (name) (container_memory_working_set_bytes{service!=""})', "{{name}}"),
], unit="bytes", w=12, stack=True)
ts("디스크 쓰기", [
    (f'sum by (name) (rate(container_fs_writes_bytes_total{{service!=""}}{R}))', "{{name}}"),
], unit="Bps", w=8)
ts("디스크 읽기", [
    (f'sum by (name) (rate(container_fs_reads_bytes_total{{service!=""}}{R}))', "{{name}}"),
], unit="Bps", w=8)
ts("네트워크 수신", [
    (f'sum by (name) (rate(container_network_receive_bytes_total{{service!=""}}{R}))', "{{name}}"),
], unit="Bps", w=8)

dashboard = {
    "uid": "lab-layers",
    "title": "Partner Insight Lab — 계층별",
    "tags": ["lab"],
    "timezone": "browser",
    "schemaVersion": 39,
    "version": 1,
    "refresh": "5s",
    "time": {"from": "now-15m", "to": "now"},
    "panels": panels,
    "templating": {"list": []},
    "annotations": {"list": []},
}
OUT.write_text(json.dumps(dashboard, ensure_ascii=False, indent=1) + "\n")
print(f"wrote {OUT} ({len(panels)} panels)")
