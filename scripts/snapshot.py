#!/usr/bin/env python3
"""측정 구간 요약을 마크다운 표로 출력한다 (실험·기준선 기록용).

    python3 scripts/snapshot.py --window 5m              # 지금부터 5분 전까지
    python3 scripts/snapshot.py --window 10m --end 2026-12-08T07:30:00Z

Prometheus(localhost:9090)에 질의만 하므로 측정 대상에 부하를 주지 않는다.
"""
import argparse
import datetime as dt
import json
import urllib.parse
import urllib.request

PROM = "http://localhost:9090"


def q(expr, at):
    url = f"{PROM}/api/v1/query?" + urllib.parse.urlencode({"query": expr, "time": at})
    res = json.load(urllib.request.urlopen(url))["data"]["result"]
    return {tuple(sorted(r["metric"].items())): float(r["value"][1]) for r in res}


def one(expr, at):
    v = list(q(expr, at).values())
    return v[0] if v else float("nan")


def by(expr, at, label):
    return {dict(k).get(label, ""): v for k, v in q(expr, at).items()}


def fmt(v, unit=""):
    if v != v:  # NaN
        return "-"
    if unit == "s":
        return f"{v * 1000:.0f} ms" if v < 1 else f"{v:.2f} s"
    if unit == "cpu":
        return f"{v:.2f}"
    if unit == "%":
        return f"{v * 100:.0f}%"
    if unit == "B":
        return f"{v / 1e6:.1f} MB/s"
    return f"{v:,.0f}"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--window", default="5m")
    ap.add_argument("--end", default=None, help="RFC3339 (기본: 지금)")
    a = ap.parse_args()
    end = a.end or dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    W = a.window
    sub = f"[{W}:15s]"

    print(f"측정 구간: {W} (끝 {end})\n")

    print("| 스트림 | 목표 평균 (건/s) | 실제 평균 (건/s) | 실제 최대 (30s) |")
    print("|---|---|---|---|")
    tgt = by(f"avg_over_time(generator_target_rate[{W}])", end, "stream")
    act = by(f"sum by (stream) (increase(generator_published_total[{W}])) / {seconds(W)}", end, "stream")
    mx = by(f"max_over_time(sum by (stream) (rate(generator_published_total[30s])){sub})", end, "stream")
    for s in sorted(set(tgt) | set(act)):
        print(f"| {s} | {fmt(tgt.get(s, float('nan')))} | {fmt(act.get(s, float('nan')))} | {fmt(mx.get(s, float('nan')))} |")
    print(f"| **합계** | {fmt(sum(tgt.values()))} | {fmt(sum(v for k, v in act.items() if k != 'orders_update'))} | |")
    print(f"\n브로커 유입: 평균 {fmt(one(f'sum(rate(kafka_server_brokertopicmetrics_messagesinpersec_total{{topic=\"\"}}[{W}]))', end))} msg/s, "
          f"{fmt(one(f'sum(rate(kafka_server_brokertopicmetrics_bytesinpersec_total{{topic=\"\"}}[{W}]))', end), 'B')} (리더 기준, 복제 제외)")
    print(f"집계기 처리: 평균 {fmt(one(f'sum(rate(aggregator_records_total[{W}]))', end))} 건/s, "
          f"생성기 버림 {fmt(one(f'sum(increase(generator_skipped_total[{W}]))', end))} 건, "
          f"발행 실패 {fmt(one(f'sum(increase(generator_failed_total[{W}]))', end))} 건\n")

    print("| 종단 지연 | p50 | p99 | 구간 내 1분 p99 최대 |")
    print("|---|---|---|---|")
    for ch in ["pos", "online"]:
        p50 = one(f'histogram_quantile(0.5, sum by (le) (increase(e2e_latency_seconds_bucket{{channel="{ch}"}}[{W}])))', end)
        p99 = one(f'histogram_quantile(0.99, sum by (le) (increase(e2e_latency_seconds_bucket{{channel="{ch}"}}[{W}])))', end)
        p99max = one(f'max_over_time(histogram_quantile(0.99, sum by (le) (rate(e2e_latency_seconds_bucket{{channel="{ch}"}}[1m]))){sub})', end)
        print(f"| {ch} | {fmt(p50, 's')} | {fmt(p99, 's')} | {fmt(p99max, 's')} |")

    print("\n| 컨테이너 | CPU 평균 (코어) | CPU 최대 (30s) | 메모리 최대 |")
    print("|---|---|---|---|")
    cavg = by(f'avg_over_time(sum by (service) (rate(container_cpu_usage_seconds_total{{service!=""}}[30s])){sub})', end, "service")
    cmax = by(f'max_over_time(sum by (service) (rate(container_cpu_usage_seconds_total{{service!=""}}[30s])){sub})', end, "service")
    mem = by(f'max_over_time(sum by (service) (container_memory_working_set_bytes{{service!=""}}){sub})', end, "service")
    for s in sorted(cavg, key=lambda k: -cavg[k]):
        print(f"| {s} | {fmt(cavg[s], 'cpu')} | {fmt(cmax.get(s, float('nan')), 'cpu')} | {mem.get(s, 0) / 2**20:,.0f} MiB |")
    print(f"| **합계** | {fmt(sum(cavg.values()), 'cpu')} | | |")

    print("\n| 브로커 신호 | 값 |")
    print("|---|---|")
    rows = [
        ("요청 핸들러 유휴율 최소 (1m)", f"min(min_over_time((rate(kafka_server_requesthandler_idle_ns_total[1m]) / 1e9){sub}))", "%"),
        ("네트워크 프로세서 유휴율 최소", f"min(min_over_time(kafka_network_processor_avg_idle_ratio[{W}]))", "%"),
        ("Produce TotalTime p99 최대 (ms)", f'max(max_over_time(kafka_network_requestmetrics_totaltime_ms_p99{{request="Produce"}}[{W}]))', ""),
        ("UnderReplicatedPartitions 최대", f"max(max_over_time(kafka_server_replicamanager_underreplicatedpartitions[{W}]))", ""),
        ("컨슈머 lag 합계 최대", f'max_over_time(sum(kafka_consumergroup_lag{{consumergroup="sales-aggregator"}}){sub})', ""),
        ("컨슈머 poll-idle-ratio 최소", f"min(min_over_time(kafka_consumer_consumer_metrics_poll_idle_ratio_avg[{W}]))", "%"),
        ("싱크 쓰기 p99", f"histogram_quantile(0.99, sum by (le) (increase(sink_write_seconds_bucket[{W}])))", "s"),
        ("Debezium ms behind source 최대", f'max_over_time(debezium_postgres_millisecondsbehindsource{{context="streaming"}}[{W}])', ""),
    ]
    for name, expr, unit in rows:
        print(f"| {name} | {fmt(one(expr, end), unit)} |")


def seconds(w):
    n, u = int(w[:-1]), w[-1]
    return n * {"s": 1, "m": 60, "h": 3600}[u]


if __name__ == "__main__":
    main()
