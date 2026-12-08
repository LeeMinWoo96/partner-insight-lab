package lab.insight.common;

import java.util.Properties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class Kafka {
    private static final Logger log = LoggerFactory.getLogger(Kafka.class);

    private Kafka() {}

    /**
     * 실행에 꼭 필요한 값(bootstrap, 직렬화기, client.id 등)만 넣고, 나머지는 사용자가 지정한 값 또는 Kafka 기본값.
     */
    public static Properties clientProps(String kind, String scope, Properties required) {
        Properties p = new Properties();
        p.setProperty("bootstrap.servers", Config.env("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092"));
        p.putAll(required);
        Properties overrides = Config.overrides(kind, scope);
        p.putAll(overrides);
        log.info("{}[{}] overrides (나머지는 Kafka 기본값): {}", kind, scope, overrides.isEmpty() ? "(없음)" : overrides);
        return p;
    }
}
