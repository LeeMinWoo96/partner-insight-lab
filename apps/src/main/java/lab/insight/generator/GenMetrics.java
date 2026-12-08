package lab.insight.generator;

import io.prometheus.metrics.core.metrics.Counter;
import io.prometheus.metrics.core.metrics.Gauge;
import io.prometheus.metrics.core.metrics.Histogram;
import lab.insight.common.Metrics;

final class GenMetrics {
    static final Gauge TARGET_RATE = Gauge.builder()
        .name("generator_target_rate").help("목표 유량 (건/초)").labelNames("stream").register();
    static final Counter ATTEMPTED = Counter.builder()
        .name("generator_attempted_total").help("발행 시도 수 (send 호출 / DB 쓰기 시도)").labelNames("stream").register();
    static final Counter PUBLISHED = Counter.builder()
        .name("generator_published_total").help("발행 성공 수 (Kafka ack / DB 커밋)").labelNames("stream").register();
    static final Counter FAILED = Counter.builder()
        .name("generator_failed_total").help("발행 실패 수").labelNames("stream").register();
    static final Counter SKIPPED = Counter.builder()
        .name("generator_skipped_total").help("생성기가 일정을 못 따라가 버린 건수 (5초치 초과분)").labelNames("stream").register();
    static final Counter BYTES = Counter.builder()
        .name("generator_payload_bytes_total").help("발행한 값(value) 바이트").labelNames("stream").register();
    static final Gauge BACKLOG = Gauge.builder()
        .name("generator_schedule_backlog").help("일정 대비 밀린 건수").labelNames("stream").register();
    static final Histogram EMIT_SECONDS = Histogram.builder()
        .name("generator_emit_seconds").help("틱 한 번의 발행 호출 시간 (send 블로킹, DB 트랜잭션 포함)")
        .labelNames("stream").classicOnly().classicUpperBounds(Metrics.LATENCY_BUCKETS).register();

    private GenMetrics() {}
}
