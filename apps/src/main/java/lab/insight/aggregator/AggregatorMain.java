package lab.insight.aggregator;

import com.fasterxml.jackson.databind.JsonNode;
import io.prometheus.metrics.core.metrics.Counter;
import io.prometheus.metrics.core.metrics.Histogram;
import java.net.InetAddress;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.locks.LockSupport;
import lab.insight.common.Config;
import lab.insight.common.Json;
import lab.insight.common.Kafka;
import lab.insight.common.Metrics;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 데이터 상품 1: 브랜드 실시간 판매 현황.
 * 온라인 주문(orders.cdc) + POS 판매(pos.sales) 를 브랜드·상품·분 단위로 모아 인사이트 DB 에 더한다.
 *
 * <p>처리 순서: poll → 레코드 파싱·집계 → 싱크에 한 트랜잭션으로 쓰기 → 다음 poll.
 * 오프셋 커밋은 컨슈머 기본값(enable.auto.commit=true)을 따른다.
 * 컨슈머 수를 늘리려면: docker compose up -d --scale aggregator=N
 */
public final class AggregatorMain {
    private static final Logger log = LoggerFactory.getLogger(AggregatorMain.class);

    static final Counter RECORDS = Counter.builder()
        .name("aggregator_records_total").help("처리한 레코드 수").labelNames("topic").register();
    static final Counter IGNORED = Counter.builder()
        .name("aggregator_records_ignored_total").help("집계에 쓰지 않은 레코드 수").labelNames("topic", "reason").register();
    static final Histogram E2E = Histogram.builder()
        .name("e2e_latency_seconds").help("event time 부터 결과 DB 커밋까지 (레코드마다)")
        .labelNames("channel").classicOnly().classicUpperBounds(Metrics.LATENCY_BUCKETS).register();
    static final Counter REBALANCE = Counter.builder()
        .name("aggregator_partition_events_total").help("리밸런스 콜백 (assigned | revoked | lost)").labelNames("type").register();

    public static void main(String[] args) throws Exception {
        String host = InetAddress.getLocalHost().getHostName();
        Properties required = new Properties();
        required.setProperty("group.id", Config.env("GROUP_ID", "sales-aggregator"));
        required.setProperty("client.id", "aggregator-" + host);
        required.setProperty("key.deserializer", StringDeserializer.class.getName());
        required.setProperty("value.deserializer", ByteArrayDeserializer.class.getName());
        Properties props = Kafka.clientProps("consumer", null, required);
        long delayNanos = Config.envLong("PROCESSING_DELAY_US", 0) * 1_000L;
        Duration pollTimeout = Duration.ofMillis(Config.envLong("POLL_TIMEOUT_MS", 1000));
        List<String> topics = List.of(Config.env("AGGREGATOR_TOPICS", "pos.sales,orders.cdc").split(","));

        var server = Metrics.start();
        SinkWriter sink = new SinkWriter(Config.env("INSIGHTS_JDBC_URL",
            "jdbc:postgresql://localhost:15432/insights?user=postgres&password=postgres"));
        KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(props);
        Thread main = Thread.currentThread();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            consumer.wakeup();
            try {
                main.join(10_000);
            } catch (InterruptedException ignore) {
                Thread.currentThread().interrupt();
            }
        }));

        consumer.subscribe(topics, new ConsumerRebalanceListener() {
            @Override
            public void onPartitionsRevoked(Collection<TopicPartition> parts) {
                REBALANCE.labelValues("revoked").inc();
                log.info("revoked {}", parts);
            }

            @Override
            public void onPartitionsAssigned(Collection<TopicPartition> parts) {
                REBALANCE.labelValues("assigned").inc();
                log.info("assigned {}", parts);
            }

            @Override
            public void onPartitionsLost(Collection<TopicPartition> parts) {
                REBALANCE.labelValues("lost").inc();
                log.warn("lost {}", parts);
            }
        });
        log.info("subscribed {} processingDelayUs={}", topics, delayNanos / 1000);

        Map<SalesKey, long[]> deltas = new HashMap<>();
        List<long[]> eventTimes = new ArrayList<>(); // {eventTimeMs, channel(0=online,1=pos)}
        try {
            while (true) {
                ConsumerRecords<String, byte[]> records = consumer.poll(pollTimeout);
                if (records.isEmpty()) continue;
                deltas.clear();
                eventTimes.clear();
                for (ConsumerRecord<String, byte[]> rec : records) {
                    if (delayNanos > 0) LockSupport.parkNanos(delayNanos);
                    RECORDS.labelValues(rec.topic()).inc();
                    if (rec.value() == null) {
                        IGNORED.labelValues(rec.topic(), "tombstone").inc();
                        continue;
                    }
                    switch (rec.topic()) {
                        case "pos.sales" -> applyPos(Json.MAPPER.readTree(rec.value()), deltas, eventTimes);
                        case "orders.cdc" -> applyOrder(Json.MAPPER.readTree(rec.value()), deltas, eventTimes, rec.topic());
                        default -> IGNORED.labelValues(rec.topic(), "unknown_topic").inc();
                    }
                }
                writeWithRetry(sink, deltas);
                long committed = System.currentTimeMillis();
                var online = E2E.labelValues("online");
                var pos = E2E.labelValues("pos");
                for (long[] et : eventTimes) {
                    (et[1] == 0 ? online : pos).observe((committed - et[0]) / 1000.0);
                }
            }
        } catch (WakeupException e) {
            log.info("shutting down");
        } finally {
            consumer.close();
            sink.close();
            server.close();
        }
    }

    private static void applyPos(JsonNode v, Map<SalesKey, long[]> deltas, List<long[]> eventTimes) {
        long et = v.get("event_time").asLong();
        add(deltas, new SalesKey(v.get("brand_id").asInt(), v.get("product_id").asInt(), SalesKey.minuteOf(et), "pos"),
            v.get("qty").asLong(), v.get("amount").asLong());
        eventTimes.add(new long[] {et, 1});
    }

    /**
     * Debezium 변경 이벤트(JsonConverter, schemas.enable=true → {schema, payload}).
     * 생성(c)/스냅샷(r) 이면서 PAID → 더하기, 갱신(u) 으로 CANCELLED/REFUNDED → 빼기.
     */
    private static void applyOrder(JsonNode v, Map<SalesKey, long[]> deltas, List<long[]> eventTimes, String topic) throws Exception {
        JsonNode payload = v.has("payload") ? v.get("payload") : v;
        String op = payload.path("op").asText();
        JsonNode after = payload.get("after");
        if (after == null || after.isNull()) {
            IGNORED.labelValues(topic, "no_after").inc();
            return;
        }
        String status = after.path("status").asText();
        int sign;
        if ((op.equals("c") || op.equals("r")) && status.equals("PAID")) {
            sign = 1;
        } else if (op.equals("u") && (status.equals("CANCELLED") || status.equals("REFUNDED"))) {
            sign = -1;
        } else {
            IGNORED.labelValues(topic, "op_" + op + "_" + status).inc();
            return;
        }
        long et = Instant.parse(after.get("event_time").asText()).toEpochMilli();
        long minute = SalesKey.minuteOf(et);
        // jsonb 컬럼은 Debezium 에서 문자열(io.debezium.data.Json)로 온다
        JsonNode items = Json.MAPPER.readTree(after.get("items").asText());
        for (JsonNode it : items) {
            add(deltas, new SalesKey(it.get("brand_id").asInt(), it.get("product_id").asInt(), minute, "online"),
                sign * it.get("qty").asLong(), sign * it.get("amount").asLong());
        }
        eventTimes.add(new long[] {et, 0});
    }

    private static void add(Map<SalesKey, long[]> deltas, SalesKey k, long qty, long amount) {
        long[] cur = deltas.computeIfAbsent(k, x -> new long[2]);
        cur[0] += qty;
        cur[1] += amount;
    }

    /** 싱크가 실패하면 성공할 때까지 다시 쓴다(쓰지 못한 배치의 오프셋이 다음 poll 에서 커밋되지 않도록). */
    private static void writeWithRetry(SinkWriter sink, Map<SalesKey, long[]> deltas) throws InterruptedException {
        while (true) {
            try {
                sink.write(deltas);
                return;
            } catch (Exception e) {
                log.warn("sink write failed, retrying in 1s: {}", e.toString());
                Thread.sleep(1_000);
            }
        }
    }
}
