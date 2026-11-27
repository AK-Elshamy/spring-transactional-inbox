package io.github.inbox.order.flow;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.inbox.contract.EventTypes;
import io.github.inbox.contract.Topics;
import io.github.inbox.order.support.ApplicationIntegrationTest;
import io.github.inbox.order.support.Containers;
import io.github.inbox.order.support.RecordingKafkaConsumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.RequestBuilder;

import java.util.List;
import java.util.UUID;

import static io.github.inbox.order.support.Await.awaitAtMost;
import static io.github.inbox.order.support.Await.awaitStable;
import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * An event published through the outbox and sent again over the admin API, both records read back from Kafka.
 */
@AutoConfigureMockMvc
class EventReplayIntegrationTest extends ApplicationIntegrationTest {

    private static final String EVENT_ID_HEADER = "oncebox_event_id";
    private static final String EVENT_TYPE_HEADER = "oncebox_event_type";
    private static final String PAYLOAD_TYPE_HEADER = "oncebox_event_payload_type";
    private static final UUID UNKNOWN_ID = UUID.fromString("0195f0a0-0000-7000-8000-0000000000ff");

    private final MockMvc mockMvc;
    private final JdbcTemplate jdbc;
    private final ObjectMapper objectMapper;
    private RecordingKafkaConsumer kafka;

    EventReplayIntegrationTest(MockMvc mockMvc, JdbcTemplate jdbc, ObjectMapper objectMapper) {
        this.mockMvc = mockMvc;
        this.jdbc = jdbc;
        this.objectMapper = objectMapper;
    }

    @BeforeEach
    void setUp() {
        kafka = new RecordingKafkaConsumer(Containers.KAFKA.getBootstrapServers(), Topics.ORDER_EVENTS);
    }

    @AfterEach
    void tearDown() {
        kafka.close();
    }

    @Test
    @DisplayName("IT replay when the event was sent should send it again under the same id, headers and payload")
    void replay_whenEventWasSent_shouldSendItAgainUnderSameIdHeadersAndPayload() throws Exception {
        // given
        UUID eventId = loggedEventId(createOrder("jane.doe@example.com"));
        awaitRecords(eventId, 1);

        // when
        mockMvc.perform(replay(eventId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].eventId").value(eventId.toString()))
                .andExpect(jsonPath("$[0].topic").value(Topics.ORDER_EVENTS));

        // then
        List<ConsumerRecord<String, String>> records = awaitRecords(eventId, 2);
        ConsumerRecord<String, String> original = records.get(0);
        ConsumerRecord<String, String> replayed = records.get(1);
        assertThat(replayed.value()).isEqualTo(original.value());
        assertThat(replayed.key()).isEqualTo(original.key());
        for (String header : List.of(EVENT_ID_HEADER, EVENT_TYPE_HEADER, PAYLOAD_TYPE_HEADER)) {
            assertThat(RecordingKafkaConsumer.header(replayed, header))
                    .as(header)
                    .isNotNull()
                    .isEqualTo(RecordingKafkaConsumer.header(original, header));
        }
        assertThat(RecordingKafkaConsumer.header(replayed, EVENT_TYPE_HEADER)).isEqualTo(EventTypes.ORDER_CREATED);
    }

    @Test
    @DisplayName("IT replay when one of the ids is unknown should answer 404 and send none of the events")
    void replay_whenOneIdIsUnknown_shouldAnswerNotFoundAndSendNothing() throws Exception {
        // given
        UUID eventId = loggedEventId(createOrder("john.doe@example.com"));
        awaitRecords(eventId, 1);

        // when
        mockMvc.perform(replay(eventId, UNKNOWN_ID))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.eventIds[0]").value(UNKNOWN_ID.toString()));

        // then
        awaitStable().until(() -> kafka.findAllByHeader(EVENT_ID_HEADER, eventId.toString()).size() == 1
                && kafka.findAllByHeader(EVENT_ID_HEADER, UNKNOWN_ID.toString()).isEmpty());
    }

    private long createOrder(String email) throws Exception {
        String body = mockMvc.perform(post("/api/v1/orders")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"customerId": 42, "customerEmail": "%s", "currency": "EUR",
                                 "lines": [{"productId": "sku-1", "quantity": 2, "unitPrice": 10.50}]}
                                """.formatted(email)))
                .andExpect(status().isCreated())
                .andReturn().getResponse().getContentAsString();
        return objectMapper.readTree(body).get("id").asLong();
    }

    private UUID loggedEventId(long orderId) {
        return jdbc.queryForObject(
                "SELECT id FROM published_events WHERE event_type = ? AND payload::jsonb ->> 'orderId' = ?",
                UUID.class, EventTypes.ORDER_CREATED, String.valueOf(orderId));
    }

    private static RequestBuilder replay(UUID... eventIds) {
        StringBuilder ids = new StringBuilder();
        for (UUID id : eventIds) {
            ids.append(ids.isEmpty() ? "" : ", ").append('"').append(id).append('"');
        }
        return post("/api/v1/admin/event-replays")
                .contentType(MediaType.APPLICATION_JSON)
                .content("{\"eventIds\": [%s]}".formatted(ids));
    }

    private List<ConsumerRecord<String, String>> awaitRecords(UUID eventId, int count) {
        awaitAtMost().untilAsserted(() -> assertThat(kafka.findAllByHeader(EVENT_ID_HEADER, eventId.toString()))
                .as("records of event %s", eventId)
                .hasSize(count));
        return kafka.findAllByHeader(EVENT_ID_HEADER, eventId.toString());
    }
}
