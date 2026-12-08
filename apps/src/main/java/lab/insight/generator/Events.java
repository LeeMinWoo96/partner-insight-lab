package lab.insight.generator;

import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Kafka 로 직접 발행하는 이벤트. 모든 이벤트에 event_id, event_time(epoch ms) 이 있다.
 * MESSAGE_SIZE_BYTES 를 주면 직렬화 뒤 "padding" 필드를 덧붙여 크기를 맞춘다(KafkaEmitter).
 */
final class Events {
    private Events() {}

    record AppEvent(
        @JsonProperty("event_id") String eventId,
        @JsonProperty("event_time") long eventTime,
        @JsonProperty("session_id") String sessionId,
        @JsonProperty("user_id") long userId,
        @JsonProperty("type") String type,
        @JsonProperty("brand_id") int brandId,
        @JsonProperty("product_id") int productId) {}

    record PosSale(
        @JsonProperty("event_id") String eventId,
        @JsonProperty("event_time") long eventTime,
        @JsonProperty("store_id") int storeId,
        @JsonProperty("brand_id") int brandId,
        @JsonProperty("product_id") int productId,
        @JsonProperty("qty") int qty,
        @JsonProperty("unit_price") long unitPrice,
        @JsonProperty("amount") long amount) {}

    record AdEvent(
        @JsonProperty("event_id") String eventId,
        @JsonProperty("event_time") long eventTime,
        @JsonProperty("brand_id") int brandId,
        @JsonProperty("campaign_id") int campaignId,
        @JsonProperty("ad_id") int adId,
        @JsonProperty("type") String type,
        @JsonProperty("session_id") String sessionId,
        @JsonProperty("placement") String placement,
        @JsonProperty("cost") long cost) {}
}
