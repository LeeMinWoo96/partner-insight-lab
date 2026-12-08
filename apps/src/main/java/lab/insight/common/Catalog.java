package lab.insight.common;

import java.util.Arrays;
import java.util.concurrent.ThreadLocalRandom;

/**
 * 가상 리테일러 카탈로그. 저장하지 않고 규칙으로 만든다(어디서든 같은 결과).
 *
 * <ul>
 *   <li>브랜드 1..B, 상품 1..P, 매장 1..S</li>
 *   <li>상품 p 의 브랜드 = ((p-1) % B) + 1 → 브랜드마다 P/B 개 상품</li>
 *   <li>브랜드 인기도: 지프(Zipf) 분포. 브랜드 1 이 가장 인기, 순위 = 브랜드 ID</li>
 * </ul>
 */
public final class Catalog {
    public final int brands;
    public final int products;
    public final int stores;
    private final double[] brandCdf;
    private final int[] hotBrands;
    private final double hotShare;

    public Catalog(int brands, int products, int stores, double zipfS, int[] hotBrands, double hotShare) {
        if (products % brands != 0) throw new IllegalArgumentException("products must be a multiple of brands");
        this.brands = brands;
        this.products = products;
        this.stores = stores;
        this.hotBrands = hotBrands;
        this.hotShare = hotShare;
        this.brandCdf = new double[brands];
        double sum = 0;
        for (int i = 0; i < brands; i++) {
            sum += 1.0 / Math.pow(i + 1, zipfS);
            brandCdf[i] = sum;
        }
        for (int i = 0; i < brands; i++) brandCdf[i] /= sum;
    }

    public static Catalog fromEnv(boolean hotActive) {
        int brands = Config.envInt("CATALOG_BRANDS", 2000);
        int products = Config.envInt("CATALOG_PRODUCTS", 30000);
        int stores = Config.envInt("CATALOG_STORES", 1000);
        double zipf = Config.envDouble("CATALOG_ZIPF_S", 1.0);
        int[] hot = new int[0];
        double share = 0;
        if (hotActive) {
            String ids = Config.env("HOT_BRAND_IDS", "");
            if (!ids.isEmpty()) {
                hot = Arrays.stream(ids.split(",")).map(String::trim).mapToInt(Integer::parseInt).toArray();
            } else {
                // 기본: 인기 순위 101위부터 N개 (최상위가 아닌 중상위 브랜드의 단독 특가)
                int n = Config.envInt("HOT_BRANDS", 3);
                hot = new int[n];
                for (int i = 0; i < n; i++) hot[i] = 101 + i;
            }
            share = Config.envDouble("HOT_SHARE", 0.5);
        }
        return new Catalog(brands, products, stores, zipf, hot, share);
    }

    public int[] hotBrands() {
        return hotBrands.clone();
    }

    public int pickBrand() {
        ThreadLocalRandom r = ThreadLocalRandom.current();
        if (hotBrands.length > 0 && r.nextDouble() < hotShare) {
            return hotBrands[r.nextInt(hotBrands.length)];
        }
        int idx = Arrays.binarySearch(brandCdf, r.nextDouble());
        if (idx < 0) idx = -idx - 1;
        return Math.min(idx, brands - 1) + 1;
    }

    public int pickProduct(int brand) {
        int perBrand = products / brands;
        return brand + ThreadLocalRandom.current().nextInt(perBrand) * brands;
    }

    public static int brandOf(int product, int brands) {
        return ((product - 1) % brands) + 1;
    }

    /** 1,000 ~ 50,000 원, 100원 단위. 상품마다 고정. */
    public static long unitPrice(int product) {
        long h = (product * 0x9E3779B97F4A7C15L) >>> 33;
        return 1_000 + (h % 491) * 100;
    }

    public int pickStore() {
        return ThreadLocalRandom.current().nextInt(stores) + 1;
    }
}
