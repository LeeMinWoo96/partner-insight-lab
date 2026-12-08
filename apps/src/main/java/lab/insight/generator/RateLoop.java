package lab.insight.generator;

import java.util.concurrent.locks.LockSupport;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** 목표 유량을 시간에 따라 적분해 틱마다 밀린 만큼 발행한다. */
final class RateLoop implements Runnable {
    private static final Logger log = LoggerFactory.getLogger(RateLoop.class);
    /** 생성기가 멈췄다 돌아와도 한꺼번에 쏟아내지 않도록 밀린 양은 5초치까지만 유지한다. */
    private static final double MAX_BACKLOG_SEC = 5.0;

    private final StreamSpec spec;
    private final Emitter emitter;
    private final LoadProfile profile;
    private final long tickNanos;
    private final long startNanos;
    private final double durationSec;
    private volatile boolean running = true;

    RateLoop(StreamSpec spec, Emitter emitter, LoadProfile profile, long tickMillis, long startNanos, double durationSec) {
        this.spec = spec;
        this.emitter = emitter;
        this.profile = profile;
        this.tickNanos = tickMillis * 1_000_000L;
        this.startNanos = startNanos;
        this.durationSec = durationSec;
    }

    void stop() {
        running = false;
    }

    @Override
    public void run() {
        var target = GenMetrics.TARGET_RATE.labelValues(spec.id);
        var skipped = GenMetrics.SKIPPED.labelValues(spec.id);
        var backlog = GenMetrics.BACKLOG.labelValues(spec.id);
        var emitTime = GenMetrics.EMIT_SECONDS.labelValues(spec.id);
        double due = 0;
        long last = System.nanoTime();
        while (running) {
            long now = System.nanoTime();
            double t = (now - startNanos) / 1e9;
            double rate = durationSec > 0 && t >= durationSec ? 0 : profile.rate(spec, t);
            target.set(rate);
            due += rate * (now - last) / 1e9;
            last = now;
            double cap = Math.max(rate * MAX_BACKLOG_SEC, 1);
            if (due > cap) {
                skipped.inc(Math.floor(due - cap));
                due = cap;
            }
            int n = (int) due;
            backlog.set(due);
            if (n > 0) {
                long s = System.nanoTime();
                try {
                    emitter.emit(n);
                } catch (Exception e) {
                    log.warn("[{}] emit failed: {}", spec.id, e.toString());
                    GenMetrics.FAILED.labelValues(spec.id).inc(n);
                    LockSupport.parkNanos(1_000_000_000L);
                }
                emitTime.observe((System.nanoTime() - s) / 1e9);
                due -= n;
            }
            long sleep = tickNanos - (System.nanoTime() - now);
            if (sleep > 0) LockSupport.parkNanos(sleep);
        }
    }
}
