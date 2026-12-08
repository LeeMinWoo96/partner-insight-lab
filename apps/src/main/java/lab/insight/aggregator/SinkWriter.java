package lab.insight.aggregator;

import io.prometheus.metrics.core.metrics.Counter;
import io.prometheus.metrics.core.metrics.Histogram;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.TreeMap;
import lab.insight.common.Metrics;

/**
 * 인사이트 DB(insights.brand_sales_minute)에 poll 한 번 분량의 증분을 한 트랜잭션으로 더한다.
 * 키 순서로 정렬해 쓴다(컨슈머 여러 대가 같은 행을 동시에 갱신할 때 교착을 피하려는 기본 처리).
 */
final class SinkWriter implements AutoCloseable {
    private static final String UPSERT = """
        INSERT INTO brand_sales_minute (brand_id, product_id, minute, channel, qty, amount, updated_at)
        VALUES (?, ?, ?, ?, ?, ?, now())
        ON CONFLICT (brand_id, product_id, minute, channel) DO UPDATE SET
          qty = brand_sales_minute.qty + EXCLUDED.qty,
          amount = brand_sales_minute.amount + EXCLUDED.amount,
          updated_at = EXCLUDED.updated_at
        """;

    static final Histogram WRITE_SECONDS = Histogram.builder()
        .name("sink_write_seconds").help("싱크 트랜잭션 한 번(upsert 배치 + commit) 시간")
        .classicOnly().classicUpperBounds(Metrics.LATENCY_BUCKETS).register();
    static final Counter ROWS = Counter.builder()
        .name("sink_rows_written_total").help("싱크에 쓴 행(upsert) 수").register();
    static final Counter TXNS = Counter.builder()
        .name("sink_transactions_total").help("싱크 트랜잭션 수").register();
    static final Counter ERRORS = Counter.builder()
        .name("sink_errors_total").help("싱크 쓰기 실패 수").register();

    private final String jdbcUrl;
    private Connection conn;

    SinkWriter(String jdbcUrl) {
        this.jdbcUrl = jdbcUrl;
    }

    void write(Map<SalesKey, long[]> deltas) throws SQLException {
        if (deltas.isEmpty()) return;
        TreeMap<SalesKey, long[]> sorted = new TreeMap<>(deltas);
        long start = System.nanoTime();
        try {
            if (conn == null || conn.isClosed()) {
                conn = DriverManager.getConnection(jdbcUrl);
                conn.setAutoCommit(false);
            }
            try (PreparedStatement ps = conn.prepareStatement(UPSERT)) {
                for (var e : sorted.entrySet()) {
                    SalesKey k = e.getKey();
                    ps.setInt(1, k.brand());
                    ps.setInt(2, k.product());
                    ps.setObject(3, OffsetDateTime.ofInstant(Instant.ofEpochMilli(k.minuteMs()), ZoneOffset.UTC));
                    ps.setString(4, k.channel());
                    ps.setLong(5, e.getValue()[0]);
                    ps.setLong(6, e.getValue()[1]);
                    ps.addBatch();
                }
                ps.executeBatch();
            }
            conn.commit();
            ROWS.inc(sorted.size());
            TXNS.inc();
            WRITE_SECONDS.observe((System.nanoTime() - start) / 1e9);
        } catch (SQLException e) {
            ERRORS.inc();
            try {
                if (conn != null) conn.close();
            } catch (SQLException ignore) {
                // 다시 연결한다
            }
            conn = null;
            throw e;
        }
    }

    @Override
    public void close() throws SQLException {
        if (conn != null) conn.close();
    }
}
