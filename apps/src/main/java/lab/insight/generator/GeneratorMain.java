package lab.insight.generator;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import lab.insight.common.Catalog;
import lab.insight.common.Config;
import lab.insight.common.Metrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 부하 생성기. 앱·POS·광고 이벤트는 Kafka 로 직접, 주문·재고는 Postgres 에 써서 CDC 로 흘린다.
 * 스트림마다 스레드 하나가 목표 유량을 따라간다. 목표 vs 실제 유량은 generator_* 지표로 비교한다.
 */
public final class GeneratorMain {
    private static final Logger log = LoggerFactory.getLogger(GeneratorMain.class);

    public static void main(String[] args) throws Exception {
        LoadProfile profile = LoadProfile.fromEnv();
        Catalog catalog = Catalog.fromEnv(profile.kind == LoadProfile.Kind.HOT_BRAND);
        double duration = Config.envDouble("DURATION_SEC", 0);
        int messageSize = Config.envInt("MESSAGE_SIZE_BYTES", 0);
        String jdbc = Config.env("SHOP_JDBC_URL", "jdbc:postgresql://localhost:15432/shop?user=postgres&password=postgres");
        List<StreamSpec> specs = Arrays.stream(Config.env("STREAMS", "app,pos,ads,orders,inventory").split(","))
            .map(String::trim).filter(s -> !s.isEmpty()).map(StreamSpec::byId).toList();

        log.info("profile={} duration={}s messageSize={} streams={} hotBrands={}",
            profile, duration, messageSize, specs, Arrays.toString(catalog.hotBrands()));

        var server = Metrics.start();
        PosLedger ledger = new PosLedger(jdbc);
        ScheduledExecutorService flusher = Executors.newSingleThreadScheduledExecutor();
        flusher.scheduleWithFixedDelay(ledger::flush, 5, 5, TimeUnit.SECONDS);

        long start = System.nanoTime();
        List<RateLoop> loops = new ArrayList<>();
        List<Emitter> emitters = new ArrayList<>();
        List<Thread> threads = new ArrayList<>();
        for (StreamSpec s : specs) {
            Emitter e;
            long tick;
            if (s.topic != null) {
                e = new KafkaEmitter(s, catalog, messageSize, ledger);
                tick = 5;
            } else if (s == StreamSpec.ORDERS) {
                e = new OrdersEmitter(catalog, jdbc);
                tick = 50;
            } else {
                e = new InventoryEmitter(catalog, jdbc);
                tick = 50;
            }
            RateLoop loop = new RateLoop(s, e, profile, tick, start, duration);
            Thread t = new Thread(loop, "gen-" + s.id);
            loops.add(loop);
            emitters.add(e);
            threads.add(t);
        }
        threads.forEach(Thread::start);

        CountDownLatch done = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("shutting down");
            loops.forEach(RateLoop::stop);
            for (Thread t : threads) {
                try {
                    t.join(5_000);
                } catch (InterruptedException ignore) {
                    Thread.currentThread().interrupt();
                }
            }
            for (Emitter e : emitters) {
                try {
                    e.close();
                } catch (Exception ex) {
                    log.warn("close failed: {}", ex.toString());
                }
            }
            flusher.shutdown();
            try {
                ledger.close();
            } catch (Exception ex) {
                log.warn("ledger close failed: {}", ex.toString());
            }
            server.close();
            done.countDown();
        }));
        if (duration > 0) {
            log.info("목표 유량은 {}초 뒤 0 이 된다(프로세스는 지표 노출을 위해 계속 떠 있음)", duration);
        }
        done.await();
    }
}
