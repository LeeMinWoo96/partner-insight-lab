package lab.insight.aggregator;

/** 집계 단위: 브랜드 · 상품 · 분 · 채널(online | pos) */
record SalesKey(int brand, int product, long minuteMs, String channel) implements Comparable<SalesKey> {
    static long minuteOf(long epochMs) {
        return epochMs - Math.floorMod(epochMs, 60_000L);
    }

    @Override
    public int compareTo(SalesKey o) {
        int c = Integer.compare(brand, o.brand);
        if (c != 0) return c;
        c = Integer.compare(product, o.product);
        if (c != 0) return c;
        c = Long.compare(minuteMs, o.minuteMs);
        if (c != 0) return c;
        return channel.compareTo(o.channel);
    }
}
