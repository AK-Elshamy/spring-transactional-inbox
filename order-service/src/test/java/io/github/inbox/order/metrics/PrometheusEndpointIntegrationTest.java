package io.github.inbox.order.metrics;

import com.jayway.jsonpath.JsonPath;
import io.github.inbox.order.support.ApplicationIntegrationTest;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.web.servlet.MockMvc;

import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static io.github.inbox.order.support.Await.awaitAtMost;
import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@AutoConfigureMockMvc
@AutoConfigureObservability(tracing = false)
class PrometheusEndpointIntegrationTest extends ApplicationIntegrationTest {

    private static final Pattern REPLAYS_OF_ORDER_CREATED =
            Pattern.compile("(?m)^event_replays_total\\{[^}]*event_type=\"order-created\"[^}]*} (\\S+)$");

    private final MockMvc mockMvc;
    private final JdbcTemplate jdbc;

    PrometheusEndpointIntegrationTest(MockMvc mockMvc, JdbcTemplate jdbc) {
        this.mockMvc = mockMvc;
        this.jdbc = jdbc;
    }

    @Test
    @DisplayName("IT prometheus when an order is created and sent should expose the order and outbox meters")
    void prometheus_whenOrderIsCreatedAndSent_shouldExposeOrderAndOutboxMeters() throws Exception {
        // given
        mockMvc.perform(post("/api/v1/orders")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"customerId": 42, "customerEmail": "jane.doe@example.com", "currency": "EUR",
                                 "lines": [{"productId": "sku-1", "quantity": 1, "unitPrice": 10.00}]}
                                """))
                .andExpect(status().isCreated());

        // when / then
        awaitAtMost().untilAsserted(() -> assertThat(scrape())
                .contains("orders_placed_total{application=\"order-service\"}")
                .containsPattern("outbox_events_rate_total\\{[^}]*event_type=\"order-created\"")
                .contains("outbox_events_by_status")
                .contains("oncebox_task_processing_duration_seconds"));
    }

    @Test
    @DisplayName("IT prometheus when an event is replayed should expose event_replays_total under its type")
    void prometheus_whenEventIsReplayed_shouldExposeReplaysUnderEventType() throws Exception {
        // given
        String order = mockMvc.perform(post("/api/v1/orders")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"customerId": 43, "customerEmail": "john.doe@example.com", "currency": "EUR",
                                 "lines": [{"productId": "sku-2", "quantity": 1, "unitPrice": 5.00}]}
                                """))
                .andExpect(status().isCreated())
                .andReturn().getResponse().getContentAsString();
        UUID eventId = jdbc.queryForObject(
                "SELECT id FROM published_events WHERE event_type = 'order-created'"
                        + " AND payload::jsonb ->> 'orderId' = ?",
                UUID.class, JsonPath.read(order, "$.id").toString());

        double before = replaysOfOrderCreated(scrape());

        // when
        mockMvc.perform(post("/api/v1/admin/event-replays")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"eventIds\": [\"%s\"]}".formatted(eventId)))
                .andExpect(status().isOk());

        // then
        assertThat(replaysOfOrderCreated(scrape())).isEqualTo(before + 1);
    }

    @Test
    @DisplayName("IT health when the service is up should answer UP with liveness and readiness groups")
    void health_whenServiceIsUp_shouldAnswerUpWithProbes() throws Exception {
        // when / then
        mockMvc.perform(get("/actuator/health/liveness")).andExpect(status().isOk());
        mockMvc.perform(get("/actuator/health/readiness")).andExpect(status().isOk());
    }

    // 0 while nothing of that type has been replayed yet: the counter is registered on the first replay
    private static double replaysOfOrderCreated(String scrape) {
        Matcher sample = REPLAYS_OF_ORDER_CREATED.matcher(scrape);
        return sample.find() ? Double.parseDouble(sample.group(1)) : 0.0;
    }

    private String scrape() throws Exception {
        return mockMvc.perform(get("/actuator/prometheus"))
                .andExpect(status().isOk())
                .andReturn()
                .getResponse()
                .getContentAsString();
    }
}
