package lab.insight.generator;

/** README 도메인 표의 유량 가정(건/초). */
public enum StreamSpec {
    APP("app", "app.events", 5_000, 30_000),
    POS("pos", "pos.sales", 300, 3_000),
    ADS("ads", "ads.events", 2_000, 10_000),
    ORDERS("orders", null, 50, 1_000),
    INVENTORY("inventory", null, 200, 2_000);

    public final String id;
    public final String topic;
    private final double normal;
    private final double peak;

    StreamSpec(String id, String topic, double normal, double peak) {
        this.id = id;
        this.topic = topic;
        this.normal = normal;
        this.peak = peak;
    }

    public double normalRate() {
        return normal;
    }

    public double peakRate() {
        return peak;
    }

    public static StreamSpec byId(String id) {
        for (StreamSpec s : values()) if (s.id.equals(id)) return s;
        throw new IllegalArgumentException("unknown stream " + id);
    }
}
