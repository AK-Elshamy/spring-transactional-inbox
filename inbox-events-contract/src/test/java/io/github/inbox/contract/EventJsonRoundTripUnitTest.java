package io.github.inbox.contract;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class EventJsonRoundTripUnitTest {

    private static final Instant EVENT_TIME = Instant.parse("2026-11-14T10:00:00Z");
    private final ObjectMapper mapper = JsonMapper.builder()
            .findAndAddModules()
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
            .build();

    @Test
    @DisplayName("UT round trip when an order has two lines should preserve the payload and decimal scales")
    void roundTrip_whenOrderHasTwoLines_shouldPreservePayloadAndDecimalScales() throws Exception {
        // given
        var lines = List.of(new OrderLine("sku-1", 1, new BigDecimal("10.50")),
                new OrderLine("sku-2", 2, new BigDecimal("5.50")));
        var event = new OrderCreatedEvent(1L, 42L, "customer@example.com", lines,
                new BigDecimal("21.50"), "EUR", EVENT_TIME);

        // when
        String json = mapper.writeValueAsString(event);
        var decoded = mapper.readValue(json, OrderCreatedEvent.class);

        // then
        assertThat(mapper.readTree(json).get("createdAt").textValue()).isEqualTo(EVENT_TIME.toString());
        assertThat(decoded).isEqualTo(event);
        assertThat(decoded.totalAmount().scale()).isEqualTo(2);
        assertThat(decoded.lines()).allSatisfy(line -> assertThat(line.unitPrice().scale()).isEqualTo(2));
    }

    @Test
    @DisplayName("UT round trip when a cancellation has a reason should preserve the reason and timestamp")
    void roundTrip_whenCancellationHasReason_shouldPreserveReasonAndTimestamp() throws Exception {
        // given
        var event = new OrderCancelledEvent(1L, 42L, "customer request", EVENT_TIME);

        // when
        String json = mapper.writeValueAsString(event);
        var decoded = mapper.readValue(json, OrderCancelledEvent.class);

        // then
        assertThat(mapper.readTree(json).get("cancelledAt").textValue()).isEqualTo(EVENT_TIME.toString());
        assertThat(decoded).isEqualTo(event);
    }

    @Test
    @DisplayName("UT round trip when a cancellation has no reason should preserve the null reason")
    void roundTrip_whenCancellationHasNoReason_shouldPreserveNullReason() throws Exception {
        // given
        var event = new OrderCancelledEvent(1L, 42L, null, EVENT_TIME);

        // when
        var decoded = mapper.readValue(mapper.writeValueAsString(event), OrderCancelledEvent.class);

        // then
        assertThat(decoded.reason()).isNull();
        assertThat(decoded).isEqualTo(event);
    }
}
