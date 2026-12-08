package lab.insight.common;

import io.prometheus.metrics.exporter.httpserver.HTTPServer;
import java.io.IOException;

/** 앱 고유 지표(목표 유량, 종단 지연 등)를 9405 에 노출한다. Kafka 클라이언트 지표는 JMX exporter(9404). */
public final class Metrics {
    private Metrics() {}

    public static HTTPServer start() {
        try {
            return HTTPServer.builder().port(Config.envInt("METRICS_PORT", 9405)).buildAndStart();
        } catch (IOException e) {
            throw new IllegalStateException("metrics server", e);
        }
    }

    /** 지연(초) 히스토그램 버킷: 10ms ~ 30분 */
    public static final double[] LATENCY_BUCKETS = {
        0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60, 120, 300, 600, 1800
    };
}
