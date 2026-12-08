package lab.insight.verify;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeSet;
import lab.insight.common.Config;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

/**
 * 정합성 검사. 기준 시각(cutoff, 지금 - VERIFY_GRACE_SEC 를 분 단위로 내림) 이전 구간에 대해
 * 원천 합계(주문 DB + POS 발행 기록)와 결과 DB 합계를 브랜드·채널별로 비교한다.
 * 차이가 있으면 종료 코드 1.
 */
public final class VerifyMain {
    private static final String ONLINE_SOURCE = """
        SELECT brand_id, sum(qty)::bigint, sum(amount)::bigint FROM (
          SELECT (i->>'brand_id')::int AS brand_id, (i->>'qty')::bigint AS qty, (i->>'amount')::bigint AS amount
            FROM orders o, jsonb_array_elements(o.items) i
           WHERE o.created_at < ?
          UNION ALL
          SELECT (i->>'brand_id')::int, -(i->>'qty')::bigint, -(i->>'amount')::bigint
            FROM orders o, jsonb_array_elements(o.items) i
           WHERE o.status IN ('CANCELLED', 'REFUNDED') AND o.event_time < ?
        ) s GROUP BY brand_id
        """;
    private static final String POS_SOURCE =
        "SELECT brand_id, sum(qty)::bigint, sum(amount)::bigint FROM pos_publish_log WHERE minute < ? GROUP BY brand_id";
    private static final String RESULT =
        "SELECT brand_id, sum(qty)::bigint, sum(amount)::bigint FROM brand_sales_minute WHERE channel = ? AND minute < ? GROUP BY brand_id";

    private VerifyMain() {}

    public static int run() throws Exception {
        long grace = Config.envLong("VERIFY_GRACE_SEC", 120);
        OffsetDateTime cutoff = OffsetDateTime.ofInstant(Instant.now().minusSeconds(grace), ZoneOffset.UTC)
            .truncatedTo(ChronoUnit.MINUTES);
        String shopUrl = Config.env("SHOP_JDBC_URL", "jdbc:postgresql://localhost:15432/shop?user=postgres&password=postgres");
        String insightsUrl = Config.env("INSIGHTS_JDBC_URL", "jdbc:postgresql://localhost:15432/insights?user=postgres&password=postgres");

        System.out.printf("정합성 검사: %s (UTC) 이전 구간, grace=%ds%n%n", cutoff, grace);
        Map<Integer, long[]> onlineSrc, posSrc, onlineRes, posRes;
        try (Connection shop = DriverManager.getConnection(shopUrl)) {
            onlineSrc = query(shop, ONLINE_SOURCE, cutoff, cutoff);
            posSrc = query(shop, POS_SOURCE, cutoff);
        }
        try (Connection ins = DriverManager.getConnection(insightsUrl)) {
            onlineRes = query(ins, RESULT, "online", cutoff);
            posRes = query(ins, RESULT, "pos", cutoff);
        }

        int bad = compare("online (orders DB  vs 결과)", onlineSrc, onlineRes);
        bad += compare("pos    (POS 발행 기록 vs 결과)", posSrc, posRes);
        printLag();
        System.out.println(bad == 0 ? "\n결과: 일치" : "\n결과: 불일치 " + bad + "건 (브랜드×채널)");
        return bad == 0 ? 0 : 1;
    }

    private static Map<Integer, long[]> query(Connection c, String sql, Object... params) throws Exception {
        Map<Integer, long[]> out = new HashMap<>();
        try (PreparedStatement ps = c.prepareStatement(sql)) {
            for (int i = 0; i < params.length; i++) ps.setObject(i + 1, params[i]);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) out.put(rs.getInt(1), new long[] {rs.getLong(2), rs.getLong(3)});
            }
        }
        return out;
    }

    private static int compare(String title, Map<Integer, long[]> src, Map<Integer, long[]> res) {
        TreeSet<Integer> brands = new TreeSet<>(src.keySet());
        brands.addAll(res.keySet());
        long sq = 0, sa = 0, rq = 0, ra = 0;
        List<long[]> diffs = new ArrayList<>();
        for (int b : brands) {
            long[] s = src.getOrDefault(b, new long[2]);
            long[] r = res.getOrDefault(b, new long[2]);
            sq += s[0];
            sa += s[1];
            rq += r[0];
            ra += r[1];
            if (s[0] != r[0] || s[1] != r[1]) diffs.add(new long[] {b, s[0], r[0], s[1], r[1]});
        }
        System.out.printf("[%s]%n  원천 qty=%,d amount=%,d%n  결과 qty=%,d amount=%,d%n  차이 qty=%,d amount=%,d, 불일치 브랜드 %d / %d%n",
            title, sq, sa, rq, ra, rq - sq, ra - sa, diffs.size(), brands.size());
        diffs.sort((x, y) -> Long.compare(Math.abs(y[4] - y[3]), Math.abs(x[4] - x[3])));
        for (int i = 0; i < Math.min(10, diffs.size()); i++) {
            long[] d = diffs.get(i);
            System.out.printf("    brand %-5d qty %,d → %,d (%+,d)  amount %,d → %,d (%+,d)%n",
                d[0], d[1], d[2], d[2] - d[1], d[3], d[4], d[4] - d[3]);
        }
        return diffs.size();
    }

    /** 컨슈머가 밀려 있으면 차이가 날 수 있으므로 함께 보여준다. */
    private static void printLag() {
        Properties p = new Properties();
        p.setProperty(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, Config.env("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092"));
        String group = Config.env("GROUP_ID", "sales-aggregator");
        try (Admin admin = Admin.create(p)) {
            Map<TopicPartition, OffsetAndMetadata> committed =
                admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get();
            Map<TopicPartition, OffsetSpec> req = new HashMap<>();
            committed.keySet().forEach(tp -> req.put(tp, OffsetSpec.latest()));
            Map<TopicPartition, ListOffsetsResultInfo> ends = admin.listOffsets(req).all().get();
            Map<String, Long> lag = new HashMap<>();
            committed.forEach((tp, om) -> {
                if (om != null) lag.merge(tp.topic(), ends.get(tp).offset() - om.offset(), Long::sum);
            });
            System.out.printf("%n컨슈머 그룹 %s lag (커밋 기준): %s%n", group, lag);
        } catch (Exception e) {
            System.out.println("\n(lag 조회 실패: " + e + ")");
        }
    }
}
