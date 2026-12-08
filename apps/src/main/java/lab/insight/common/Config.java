package lab.insight.common;

import java.io.IOException;
import java.io.Reader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;

/**
 * 설정 주입. 코드 수정 없이 클라이언트 설정을 바꾸기 위한 규칙:
 *
 * <ol>
 *   <li>/config/&lt;name&gt;.properties (config/clients/ 를 마운트)</li>
 *   <li>/config/&lt;name&gt;.&lt;scope&gt;.properties (예: producer.pos.properties)</li>
 *   <li>환경 변수 PREFIX_KEY_NAME → key.name (예: PRODUCER_LINGER_MS=5 → linger.ms=5)</li>
 *   <li>환경 변수 PREFIX_SCOPE__KEY_NAME → 해당 scope 에만 (예: PRODUCER_POS__LINGER_MS=5)</li>
 * </ol>
 * 아래로 갈수록 우선한다. 지정하지 않은 값은 Kafka 클라이언트 기본값을 그대로 쓴다.
 */
public final class Config {
    private static final Path CONFIG_DIR = Path.of(env("CONFIG_DIR", "/config"));

    private Config() {}

    public static String env(String key, String def) {
        String v = System.getenv(key);
        return v == null || v.isBlank() ? def : v.trim();
    }

    public static int envInt(String key, int def) {
        return Integer.parseInt(env(key, Integer.toString(def)));
    }

    public static long envLong(String key, long def) {
        return Long.parseLong(env(key, Long.toString(def)));
    }

    public static double envDouble(String key, double def) {
        return Double.parseDouble(env(key, Double.toString(def)));
    }

    /** 파일 + 환경 변수에서 사용자가 지정한 값만 모은다. */
    public static Properties overrides(String name, String scope) {
        Properties p = new Properties();
        load(p, CONFIG_DIR.resolve(name + ".properties"));
        if (scope != null) {
            load(p, CONFIG_DIR.resolve(name + "." + scope + ".properties"));
        }
        String prefix = name.toUpperCase(Locale.ROOT) + "_";
        Map<String, String> env = new TreeMap<>(System.getenv());
        // 전역 값 먼저, scope 값이 덮어쓴다
        for (var e : env.entrySet()) {
            String k = e.getKey();
            if (k.startsWith(prefix) && !k.contains("__")) {
                p.setProperty(toKey(k.substring(prefix.length())), e.getValue());
            }
        }
        if (scope != null) {
            String scoped = prefix + scope.toUpperCase(Locale.ROOT).replace('.', '_').replace('-', '_') + "__";
            for (var e : env.entrySet()) {
                if (e.getKey().startsWith(scoped)) {
                    p.setProperty(toKey(e.getKey().substring(scoped.length())), e.getValue());
                }
            }
        }
        return p;
    }

    private static String toKey(String envSuffix) {
        return envSuffix.toLowerCase(Locale.ROOT).replace('_', '.');
    }

    private static void load(Properties p, Path file) {
        if (!Files.isRegularFile(file)) return;
        try (Reader r = Files.newBufferedReader(file)) {
            p.load(r);
        } catch (IOException e) {
            throw new IllegalStateException("cannot read " + file, e);
        }
    }
}
