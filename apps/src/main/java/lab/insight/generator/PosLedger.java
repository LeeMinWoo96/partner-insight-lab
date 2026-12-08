package lab.insight.generator;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * POS 발행 기록. Kafka 에서 ack 를 받은 POS 판매만 브랜드·분 단위로 모았다가
 * 주기적으로 shop.pos_publish_log 에 더한다. 정합성 검사(make verify)의 원천 합계.
 */
final class PosLedger implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(PosLedger.class);
    private static final String UPSERT = """
        INSERT INTO pos_publish_log (brand_id, minute, events, qty, amount) VALUES (?, ?, ?, ?, ?)
        ON CONFLICT (brand_id, minute) DO UPDATE SET
          events = pos_publish_log.events + EXCLUDED.events,
          qty    = pos_publish_log.qty    + EXCLUDED.qty,
          amount = pos_publish_log.amount + EXCLUDED.amount
        """;

    private record Key(int brand, long minuteMs) {}

    private final String jdbcUrl;
    private Map<Key, long[]> pending = new HashMap<>();
    private Connection conn;

    PosLedger(String jdbcUrl) {
        this.jdbcUrl = jdbcUrl;
    }

    synchronized void add(int brand, long eventTimeMs, int qty, long amount) {
        long[] v = pending.computeIfAbsent(new Key(brand, eventTimeMs - Math.floorMod(eventTimeMs, 60_000L)), k -> new long[3]);
        v[0] += 1;
        v[1] += qty;
        v[2] += amount;
    }

    private synchronized Map<Key, long[]> drain() {
        Map<Key, long[]> out = pending;
        pending = new HashMap<>();
        return out;
    }

    private synchronized void restore(Map<Key, long[]> failed) {
        failed.forEach((k, v) -> {
            long[] cur = pending.computeIfAbsent(k, x -> new long[3]);
            for (int i = 0; i < 3; i++) cur[i] += v[i];
        });
    }

    void flush() {
        Map<Key, long[]> batch = drain();
        if (batch.isEmpty()) return;
        try {
            if (conn == null || conn.isClosed()) {
                conn = DriverManager.getConnection(jdbcUrl);
                conn.setAutoCommit(false);
            }
            try (PreparedStatement ps = conn.prepareStatement(UPSERT)) {
                for (var e : batch.entrySet()) {
                    ps.setInt(1, e.getKey().brand());
                    ps.setObject(2, OffsetDateTime.ofInstant(Instant.ofEpochMilli(e.getKey().minuteMs()), ZoneOffset.UTC));
                    ps.setLong(3, e.getValue()[0]);
                    ps.setLong(4, e.getValue()[1]);
                    ps.setLong(5, e.getValue()[2]);
                    ps.addBatch();
                }
                ps.executeBatch();
            }
            conn.commit();
        } catch (Exception e) {
            log.warn("pos ledger flush failed, will retry: {}", e.toString());
            try {
                if (conn != null) conn.close();
            } catch (Exception ignore) {
                // 다음 flush 에서 다시 연결
            }
            conn = null;
            restore(batch);
        }
    }

    @Override
    public void close() throws Exception {
        flush();
        if (conn != null) conn.close();
    }
}
