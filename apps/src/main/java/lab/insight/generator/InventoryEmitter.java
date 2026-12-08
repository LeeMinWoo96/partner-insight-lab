package lab.insight.generator;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.concurrent.ThreadLocalRandom;
import lab.insight.common.Catalog;
import lab.insight.common.Ids;

/** 매장 재고 변동을 주문 DB 에 쓴다(판매 차감 80%, 입고 20%). Debezium 이 inventory.cdc 로 흘려보낸다. */
final class InventoryEmitter implements Emitter {
    private static final String UPSERT = """
        INSERT INTO inventory (product_id, store_id, qty, event_id, event_time) VALUES (?, ?, 100 + ?, ?, ?)
        ON CONFLICT (product_id, store_id) DO UPDATE SET
          qty = inventory.qty + ?, event_id = EXCLUDED.event_id, event_time = EXCLUDED.event_time
        """;

    private final Catalog catalog;
    private final String jdbcUrl;
    private Connection conn;

    InventoryEmitter(Catalog catalog, String jdbcUrl) {
        this.catalog = catalog;
        this.jdbcUrl = jdbcUrl;
    }

    @Override
    public void emit(int n) throws Exception {
        ThreadLocalRandom r = ThreadLocalRandom.current();
        OffsetDateTime ts = OffsetDateTime.ofInstant(Instant.ofEpochMilli(System.currentTimeMillis()), ZoneOffset.UTC);
        try {
            if (conn == null || conn.isClosed()) {
                conn = DriverManager.getConnection(jdbcUrl);
                conn.setAutoCommit(false);
            }
            try (PreparedStatement ps = conn.prepareStatement(UPSERT)) {
                for (int i = 0; i < n; i++) {
                    int brand = catalog.pickBrand();
                    int delta = r.nextInt(5) == 0 ? r.nextInt(10, 51) : -r.nextInt(1, 4);
                    ps.setInt(1, catalog.pickProduct(brand));
                    ps.setInt(2, catalog.pickStore());
                    ps.setInt(3, delta);
                    ps.setObject(4, Ids.uuid());
                    ps.setObject(5, ts);
                    ps.setInt(6, delta);
                    ps.addBatch();
                }
                GenMetrics.ATTEMPTED.labelValues("inventory").inc(n);
                ps.executeBatch();
            }
            conn.commit();
            GenMetrics.PUBLISHED.labelValues("inventory").inc(n);
        } catch (Exception e) {
            try {
                if (conn != null) conn.close();
            } catch (SQLException ignore) {
                // 다음 틱에서 다시 연결
            }
            conn = null;
            throw e;
        }
    }

    @Override
    public void close() throws Exception {
        if (conn != null) conn.close();
    }
}
