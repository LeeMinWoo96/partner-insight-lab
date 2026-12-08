package lab.insight.generator;

import lab.insight.common.Config;

/**
 * 부하 프로필: 시간(초) → 스트림별 목표 유량(건/초).
 *
 * <ul>
 *   <li>normal: 평소 유량 × MULTIPLIER</li>
 *   <li>peak: 평소로 PEAK_WARMUP_SEC → PEAK_RAMP_SEC 동안 선형 증가 → 피크 PEAK_HOLD_SEC 유지
 *       → PEAK_RAMP_SEC 동안 감소 → 평소. 피크 유량은 README 표의 피크 가정값,
 *       PEAK_FACTOR 를 주면 평소 × PEAK_FACTOR.</li>
 *   <li>hot-brand: 평소 × HOT_RATE_FACTOR. 늘어난 만큼은 핫 브랜드로 몰린다(HOT_SHARE 비율로 브랜드 선택).</li>
 * </ul>
 */
public final class LoadProfile {
    public enum Kind { NORMAL, PEAK, HOT_BRAND }

    public final Kind kind;
    final double multiplier;
    final Double peakFactor;
    final double warmup, ramp, hold;
    final double hotRateFactor;

    LoadProfile(Kind kind, double multiplier, Double peakFactor, double warmup, double ramp, double hold, double hotRateFactor) {
        this.kind = kind;
        this.multiplier = multiplier;
        this.peakFactor = peakFactor;
        this.warmup = warmup;
        this.ramp = ramp;
        this.hold = hold;
        this.hotRateFactor = hotRateFactor;
    }

    public static LoadProfile fromEnv() {
        Kind kind = switch (Config.env("PROFILE", "normal")) {
            case "normal" -> Kind.NORMAL;
            case "peak" -> Kind.PEAK;
            case "hot-brand" -> Kind.HOT_BRAND;
            default -> throw new IllegalArgumentException("PROFILE must be normal | peak | hot-brand");
        };
        String pf = Config.env("PEAK_FACTOR", "");
        return new LoadProfile(kind,
            Config.envDouble("MULTIPLIER", 1.0),
            pf.isEmpty() ? null : Double.parseDouble(pf),
            Config.envDouble("PEAK_WARMUP_SEC", 60),
            Config.envDouble("PEAK_RAMP_SEC", 180),
            Config.envDouble("PEAK_HOLD_SEC", 300),
            Config.envDouble("HOT_RATE_FACTOR", 2.0));
    }

    public double rate(StreamSpec s, double t) {
        double base = s.normalRate();
        double r = switch (kind) {
            case NORMAL -> base;
            case HOT_BRAND -> base * hotRateFactor;
            case PEAK -> {
                double peak = peakFactor != null ? base * peakFactor : s.peakRate();
                double up = warmup, top = warmup + ramp, down = top + hold, end = down + ramp;
                if (t < up) yield base;
                if (t < top) yield base + (peak - base) * (t - up) / ramp;
                if (t < down) yield peak;
                if (t < end) yield peak - (peak - base) * (t - down) / ramp;
                yield base;
            }
        };
        return r * multiplier;
    }

    @Override
    public String toString() {
        return "LoadProfile{" + kind + ", multiplier=" + multiplier + ", peakFactor=" + peakFactor
            + ", warmup=" + warmup + ", ramp=" + ramp + ", hold=" + hold + ", hotRateFactor=" + hotRateFactor + "}";
    }
}
