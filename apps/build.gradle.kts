plugins {
    java
    application
}

java {
    toolchain { languageVersion.set(JavaLanguageVersion.of(21)) }
}

repositories { mavenCentral() }

dependencies {
    // 브로커와 같은 버전의 순수 Kafka 클라이언트 (프레임워크 없음)
    implementation("org.apache.kafka:kafka-clients:4.4.0")
    implementation("com.fasterxml.jackson.core:jackson-databind:2.23.0")
    implementation("org.postgresql:postgresql:42.7.15")
    implementation("io.prometheus:prometheus-metrics-core:1.10.0")
    implementation("io.prometheus:prometheus-metrics-exporter-httpserver:1.10.0")
    implementation("org.slf4j:slf4j-api:2.0.17")
    runtimeOnly("org.slf4j:slf4j-simple:2.0.17")
}

application {
    mainClass.set("lab.insight.Main")
}
