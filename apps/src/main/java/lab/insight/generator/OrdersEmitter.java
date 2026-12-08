package lab.insight.generator;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.PriorityQueue;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import lab.insight.common.Catalog;
import lab.insight.common.Ids;

/**
 * 온라인 주문을 주문 DB 에 쓴다. Debezium 이 orders.cdc 로 흘려보낸다.
 * 주문의 일부는 나중에 취소(3%, 5~60초 뒤) 또는 환불(2%, 30~180초 뒤)로 바뀐다.
 */
final class OrdersEmitter implements Emitter {
    private static final String INSERT = """
        INSERT INTO orders (order_id, user_id, status, items, total_amount, created_at, event_id, event_time)
        VALUES (?, ?, 'PAID', ?::jsonb, ?, ?, ?, ?)
        """;
    private static final String UPDATE = """
        UPDATE orders SET status = ?, event_id = ?, event_time = ? WHERE order_id = ? AND status = 'PAID'
        """;

    private record Pending(long dueMs, UUID orderId, String status) {}

    private final Catalog catalog;
    private final String jdbcUrl;
    private final PriorityQueue<Pending> pending = new PriorityQueue<>((a, b) -> Long.compare(a.dueMs, b.dueMs));
    private Connection conn;

    OrdersEmitter(Catalog catalog, String jdbcUrl) {
        this.catalog = catalog;
        this.jdbcUrl = jdbcUrl;
    }

    private Connection conn() throws SQLException {
        if (conn == null || conn.isClosed()) {
            conn = DriverManager.getConnection(jdbcUrl);
            conn.setAutoCommit(false);
        }
        return conn;
    }

    @Override
    public void emit(int n) throws Exception {
        ThreadLocalRandom r = ThreadLocalRandom.current();
        long now = System.currentTimeMillis();
        OffsetDateTime ts = OffsetDateTime.ofInstant(Instant.ofEpochMilli(now), ZoneOffset.UTC);
        int updates = 0;
        try {
            Connection c = conn();
            try (PreparedStatement ins = c.prepareStatement(INSERT); PreparedStatement upd = c.prepareStatement(UPDATE)) {
                for (int i = 0; i < n; i++) {
                    UUID orderId = Ids.uuid();
                    int lines = pickLines(r);
                    StringBuilder items = new StringBuilder("[");
                    long total = 0;
                    for (int l = 0; l < lines; l++) {
                        int brand = catalog.pickBrand();
                        int product = catalog.pickProduct(brand);
                        int qty = r.nextInt(1, 4);
                        long price = Catalog.unitPrice(product);
                        long amount = price * qty;
                        total += amount;
                        if (l > 0) items.append(',');
                        items.append("{\"brand_id\":").append(brand)
                            .append(",\"product_id\":").append(product)
                            .append(",\"qty\":").append(qty)
                            .append(",\"unit_price\":").append(price)
                            .append(",\"amount\":").append(amount).append('}');
                    }
                    items.append(']');
                    ins.setObject(1, orderId);
                    ins.setLong(2, r.nextLong(1, 5_000_001));
                    ins.setString(3, items.toString());
                    ins.setLong(4, total);
                    ins.setObject(5, ts);
                    ins.setObject(6, Ids.uuid());
                    ins.setObject(7, ts);
                    ins.addBatch();

                    int roll = r.nextInt(100);
                    if (roll < 3) pending.add(new Pending(now + r.nextLong(5_000, 60_001), orderId, "CANCELLED"));
                    else if (roll < 5) pending.add(new Pending(now + r.nextLong(30_000, 180_001), orderId, "REFUNDED"));
                }
                while (!pending.isEmpty() && pending.peek().dueMs <= now) {
                    Pending p = pending.poll();
                    upd.setString(1, p.status);
                    upd.setObject(2, Ids.uuid());
                    upd.setObject(3, ts);
                    upd.setObject(4, p.orderId);
                    upd.addBatch();
                    updates++;
                }
                GenMetrics.ATTEMPTED.labelValues("orders").inc(n);
                if (updates > 0) GenMetrics.ATTEMPTED.labelValues("orders_update").inc(updates);
                ins.executeBatch();
                if (updates > 0) upd.executeBatch();
            }
            c.commit();
            GenMetrics.PUBLISHED.labelValues("orders").inc(n);
            if (updates > 0) GenMetrics.PUBLISHED.labelValues("orders_update").inc(updates);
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

    private static int pickLines(ThreadLocalRandom r) {
        int x = r.nextInt(100);
        return x < 50 ? 1 : x < 80 ? 2 : x < 95 ? 3 : 4;
    }

    @Override
    public void close() throws Exception {
        if (conn != null) conn.close();
    }
}
