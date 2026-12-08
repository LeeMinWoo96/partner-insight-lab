package lab.insight.generator;

import com.fasterxml.jackson.core.JsonProcessingException;
import java.nio.charset.StandardCharsets;
import java.util.Properties;
import java.util.concurrent.ThreadLocalRandom;
import lab.insight.common.Catalog;
import lab.insight.common.Ids;
import lab.insight.common.Json;
import lab.insight.common.Kafka;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;

/** 앱·POS·광고 이벤트를 Kafka 로 직접 발행한다. 스트림마다 프로듀서 하나(client.id = gen-&lt;stream&gt;). */
final class KafkaEmitter implements Emitter {
    private static final String[] APP_TYPES = {"view", "view", "view", "view", "view", "view", "view", "search", "add_to_cart", "purchase_click"};
    private static final String[] PLACEMENTS = {"home_banner", "search_top", "category", "product_detail"};
    private static final byte[] PAD_PREFIX = ",\"padding\":\"".getBytes(StandardCharsets.US_ASCII);

    private final StreamSpec spec;
    private final Catalog catalog;
    private final KafkaProducer<String, byte[]> producer;
    private final int messageSize;
    private final PosLedger ledger;
    private final Callback plainCallback;

    KafkaEmitter(StreamSpec spec, Catalog catalog, int messageSize, PosLedger ledger) {
        this.spec = spec;
        this.catalog = catalog;
        this.messageSize = messageSize;
        this.ledger = ledger;
        Properties required = new Properties();
        required.setProperty("client.id", "gen-" + spec.id);
        required.setProperty("key.serializer", StringSerializer.class.getName());
        required.setProperty("value.serializer", ByteArraySerializer.class.getName());
        this.producer = new KafkaProducer<>(Kafka.clientProps("producer", spec.id, required));
        var published = GenMetrics.PUBLISHED.labelValues(spec.id);
        var failed = GenMetrics.FAILED.labelValues(spec.id);
        this.plainCallback = (md, ex) -> {
            if (ex == null) published.inc();
            else failed.inc();
        };
    }

    @Override
    public void emit(int n) throws JsonProcessingException {
        var attempted = GenMetrics.ATTEMPTED.labelValues(spec.id);
        var bytes = GenMetrics.BYTES.labelValues(spec.id);
        ThreadLocalRandom r = ThreadLocalRandom.current();
        for (int i = 0; i < n; i++) {
            long now = System.currentTimeMillis();
            String eventId = Ids.uuid().toString();
            int brand = catalog.pickBrand();
            int product = catalog.pickProduct(brand);
            String key;
            Object event;
            Callback cb = plainCallback;
            switch (spec) {
                case APP -> {
                    String session = "s-" + r.nextInt(200_000);
                    key = session;
                    event = new Events.AppEvent(eventId, now, session, r.nextLong(1, 5_000_001),
                        APP_TYPES[r.nextInt(APP_TYPES.length)], brand, product);
                }
                case POS -> {
                    int store = catalog.pickStore();
                    int qty = 1 + (r.nextInt(10) == 0 ? r.nextInt(1, 4) : 0);
                    long price = Catalog.unitPrice(product);
                    long amount = price * qty;
                    key = Integer.toString(store);
                    event = new Events.PosSale(eventId, now, store, brand, product, qty, price, amount);
                    var published = GenMetrics.PUBLISHED.labelValues(spec.id);
                    var failed = GenMetrics.FAILED.labelValues(spec.id);
                    cb = (md, ex) -> {
                        if (ex == null) {
                            published.inc();
                            ledger.add(brand, now, qty, amount);
                        } else {
                            failed.inc();
                        }
                    };
                }
                case ADS -> {
                    boolean click = r.nextInt(20) == 0;
                    key = Integer.toString(brand);
                    event = new Events.AdEvent(eventId, now, brand, brand * 10 + r.nextInt(10), r.nextInt(1, 100_000),
                        click ? "click" : "impression", "s-" + r.nextInt(200_000),
                        PLACEMENTS[r.nextInt(PLACEMENTS.length)], click ? 300 : 2);
                }
                default -> throw new IllegalStateException(spec.toString());
            }
            byte[] value = pad(Json.MAPPER.writeValueAsBytes(event));
            attempted.inc();
            bytes.inc(value.length);
            producer.send(new ProducerRecord<>(spec.topic, key, value), cb);
        }
    }

    /** JSON 끝의 '}' 앞에 ,"padding":"..." 를 넣어 전체 크기를 messageSize 에 맞춘다. */
    private byte[] pad(byte[] json) {
        int padLen = messageSize - json.length - PAD_PREFIX.length - 1;
        if (messageSize <= 0 || padLen <= 0) return json;
        byte[] pad = Padding.of(padLen).getBytes(StandardCharsets.US_ASCII);
        byte[] out = new byte[json.length + PAD_PREFIX.length + pad.length + 1];
        int p = json.length - 1;
        System.arraycopy(json, 0, out, 0, p);
        System.arraycopy(PAD_PREFIX, 0, out, p, PAD_PREFIX.length);
        p += PAD_PREFIX.length;
        System.arraycopy(pad, 0, out, p, pad.length);
        p += pad.length;
        out[p++] = '"';
        out[p] = '}';
        return out;
    }

    @Override
    public void close() {
        producer.close();
    }
}
