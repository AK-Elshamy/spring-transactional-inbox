package io.github.inbox.order.events;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.dmitriyiliyov.oncebox.core.outbox.OutboxPropertiesHolder;
import io.github.dmitriyiliyov.oncebox.core.outbox.OutboxPropertiesHolder.EventPropertiesHolder;
import io.github.inbox.order.support.CapturedLogs;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.kafka.support.SendResult;
import org.springframework.messaging.Message;

import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class EventReplayerUnitTest {

    private static final Instant PUBLISHED_AT = Instant.parse("2026-11-14T10:00:00Z");
    private static final UUID CREATED_ID = UUID.fromString("0195f0a0-0000-7000-8000-000000000001");
    private static final UUID CANCELLED_ID = UUID.fromString("0195f0a0-0000-7000-8000-000000000002");
    private static final UUID UNKNOWN_ID = UUID.fromString("0195f0a0-0000-7000-8000-0000000000ff");
    private static final String TOPIC = "orders.events";

    @Mock
    private PublishedEventRepository publishedEvents;

    @Mock
    private OutboxPropertiesHolder outboxProperties;

    @Mock
    private EventPropertiesHolder ordersTopic;

    @Mock
    private KafkaTemplate<String, String> kafkaTemplate;

    private SimpleMeterRegistry meters;
    private EventReplayer tested;

    @BeforeEach
    void setUp() {
        meters = new SimpleMeterRegistry();
        tested = replayer(Duration.ofSeconds(5));
    }

    @Test
    @DisplayName("UT replay() when every id is logged should send each event with its original payload and headers")
    void replay_whenEveryIdIsLogged_shouldSendEachEventWithOriginalPayloadAndHeaders() {
        // given
        givenLogged(created(), cancelled());
        givenTopicOfEveryType();
        givenBrokerAcknowledges();

        // when
        List<ReplayedEvent> replayed = tested.replay(List.of(CANCELLED_ID, CREATED_ID));

        // then
        assertThat(replayed).containsExactly(
                new ReplayedEvent(CANCELLED_ID, "order-cancelled", TOPIC),
                new ReplayedEvent(CREATED_ID, "order-created", TOPIC)
        );
        List<Message<String>> sent = sentMessages(2);
        assertThat(sent).extracting(Message::getPayload)
                .containsExactly("{\"orderId\":7,\"cancelled\":true}", "{\"orderId\":7}");
        assertThat(sent.getFirst().getHeaders())
                .containsEntry(KafkaHeaders.TOPIC, TOPIC)
                .containsEntry("oncebox_event_id", CANCELLED_ID.toString())
                .containsEntry("oncebox_event_type", "order-cancelled")
                .containsEntry("oncebox_event_payload_type", "io.github.inbox.contract.OrderCancelledEvent");
        assertThat(sent.get(1).getHeaders())
                .containsEntry("oncebox_event_id", CREATED_ID.toString())
                .containsEntry("oncebox_event_type", "order-created")
                .containsEntry("oncebox_event_payload_type", "io.github.inbox.contract.OrderCreatedEvent");
    }

    @Test
    @DisplayName("UT replay() when the broker acknowledges should count each event under its type")
    void replay_whenBrokerAcknowledges_shouldCountEachEventUnderItsType() {
        // given
        givenLogged(created(), cancelled());
        givenTopicOfEveryType();
        givenBrokerAcknowledges();

        // when
        tested.replay(List.of(CREATED_ID, CANCELLED_ID));

        // then
        assertThat(replays("order-created")).isEqualTo(1.0);
        assertThat(replays("order-cancelled")).isEqualTo(1.0);
    }

    @Test
    @DisplayName("UT replay() when the broker acknowledges should log event.replayed with the id, type and topic")
    void replay_whenBrokerAcknowledges_shouldLogEventReplayedWithIds() {
        // given
        givenLogged(created());
        givenTopicOfEveryType();
        givenBrokerAcknowledges();

        // when
        List<JsonNode> lines;
        try (CapturedLogs logs = CapturedLogs.of(EventReplayer.class)) {
            tested.replay(List.of(CREATED_ID));
            lines = logs.lines();
        }

        // then
        assertThat(lines).singleElement().satisfies(line -> {
            assertThat(line.get("event.action").asText()).isEqualTo("event.replayed");
            assertThat(line.get("eventId").asText()).isEqualTo(CREATED_ID.toString());
            assertThat(line.get("eventType").asText()).isEqualTo("order-created");
            assertThat(line.get("kafka.topic").asText()).isEqualTo(TOPIC);
        });
    }

    @Test
    @DisplayName("UT replay() when no ids are given should send nothing and return an empty list")
    void replay_whenNoIds_shouldSendNothingAndReturnEmpty() {
        // given
        when(publishedEvents.findAllById(any())).thenReturn(List.of());
        when(outboxProperties.getEventHolders()).thenReturn(Map.of());

        // when
        List<ReplayedEvent> replayed = tested.replay(List.of());

        // then
        assertThat(replayed).isEmpty();
        verifyNoInteractions(kafkaTemplate);
    }

    @Test
    @DisplayName("UT replay() when an id is null should refuse without reading the log")
    void replay_whenIdIsNull_shouldThrowNullPointerException() {
        // when / then
        assertThatThrownBy(() -> tested.replay(Arrays.asList(CREATED_ID, null)))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("eventIds cannot contain null");
        verifyNoInteractions(publishedEvents, kafkaTemplate);
    }

    @Test
    @DisplayName("UT replay() when an id is repeated should send that event once")
    void replay_whenIdIsRepeated_shouldSendEventOnce() {
        // given
        givenLogged(created());
        givenTopicOfEveryType();
        givenBrokerAcknowledges();

        // when
        List<ReplayedEvent> replayed = tested.replay(List.of(CREATED_ID, CREATED_ID));

        // then
        assertThat(replayed).containsExactly(new ReplayedEvent(CREATED_ID, "order-created", TOPIC));
        verify(kafkaTemplate, times(1)).send(any(Message.class));
    }

    @Test
    @DisplayName("UT replay() when an id is not logged should name every missing id and send nothing")
    void replay_whenIdIsNotLogged_shouldThrowPublishedEventNotFoundAndSendNothing() {
        // given
        givenLogged(created());

        // when / then
        assertThatThrownBy(() -> tested.replay(List.of(CREATED_ID, UNKNOWN_ID)))
                .isInstanceOfSatisfying(PublishedEventNotFoundException.class,
                        e -> assertThat(e.getEventIds()).containsExactly(UNKNOWN_ID))
                .hasMessage("Published events not found: " + UNKNOWN_ID);
        verifyNoInteractions(kafkaTemplate);
    }

    @Test
    @DisplayName("UT replay() when an event type has no topic configured should refuse and send nothing")
    void replay_whenEventTypeHasNoTopic_shouldThrowIllegalStateAndSendNothing() {
        // given
        givenLogged(created(), cancelled());
        when(outboxProperties.getEventHolders()).thenReturn(Map.of("order-created", ordersTopic));
        when(ordersTopic.getTopic()).thenReturn(TOPIC);

        // when / then
        assertThatThrownBy(() -> tested.replay(List.of(CREATED_ID, CANCELLED_ID)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("'order-cancelled'");
        verifyNoInteractions(kafkaTemplate);
    }

    @Test
    @DisplayName("UT replay() when the broker refuses a record should fail with the broker's cause")
    void replay_whenBrokerRefusesRecord_shouldThrowEventReplayFailed() {
        // given
        givenLogged(created());
        givenTopicOfEveryType();
        IllegalStateException brokerFailure = new IllegalStateException("broker down");
        when(kafkaTemplate.send(any(Message.class))).thenReturn(CompletableFuture.failedFuture(brokerFailure));

        // when / then
        assertThatThrownBy(() -> tested.replay(List.of(CREATED_ID)))
                .isInstanceOf(EventReplayFailedException.class)
                .hasCause(brokerFailure);
    }

    @Test
    @DisplayName("UT replay() when sending a record throws should fail and send nothing after it")
    void replay_whenSendThrows_shouldThrowEventReplayFailedAndStopSending() {
        // given
        givenLogged(created(), cancelled());
        givenTopicOfEveryType();
        IllegalStateException producerFailure = new IllegalStateException("producer closed");
        when(kafkaTemplate.send(any(Message.class))).thenThrow(producerFailure);

        // when / then
        assertThatThrownBy(() -> tested.replay(List.of(CREATED_ID, CANCELLED_ID)))
                .isInstanceOf(EventReplayFailedException.class)
                .hasMessage("Could not send replayed event " + CREATED_ID)
                .hasCause(producerFailure);
        verify(kafkaTemplate, times(1)).send(any(Message.class));
        assertThat(meters.find(EventReplayMetrics.EVENT_REPLAYS).counters()).isEmpty();
    }

    @Test
    @DisplayName("UT replay() when interrupted while waiting for the broker should fail and keep the interrupt")
    void replay_whenInterruptedWhileWaiting_shouldThrowEventReplayFailedAndKeepInterrupt() {
        // given
        givenLogged(created());
        givenTopicOfEveryType();
        when(kafkaTemplate.send(any(Message.class))).thenReturn(new CompletableFuture<>());
        Thread.currentThread().interrupt();

        // when / then
        try {
            assertThatThrownBy(() -> tested.replay(List.of(CREATED_ID)))
                    .isInstanceOf(EventReplayFailedException.class)
                    .hasCauseInstanceOf(InterruptedException.class);
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    @DisplayName("UT replay() when the broker refuses a record should neither log nor count it as replayed")
    void replay_whenBrokerRefusesRecord_shouldNeitherLogNorCount() {
        // given
        givenLogged(created());
        givenTopicOfEveryType();
        when(kafkaTemplate.send(any(Message.class)))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("broker down")));

        // when
        List<JsonNode> lines;
        try (CapturedLogs logs = CapturedLogs.of(EventReplayer.class)) {
            assertThatThrownBy(() -> tested.replay(List.of(CREATED_ID)))
                    .isInstanceOf(EventReplayFailedException.class);
            lines = logs.lines();
        }

        // then
        assertThat(lines).isEmpty();
        assertThat(meters.find(EventReplayMetrics.EVENT_REPLAYS).counters()).isEmpty();
    }

    @Test
    @DisplayName("UT replay() when the broker does not acknowledge within the send timeout should fail")
    void replay_whenBrokerDoesNotAcknowledgeInTime_shouldThrowEventReplayFailed() {
        // given
        tested = replayer(Duration.ofMillis(1));
        givenLogged(created());
        givenTopicOfEveryType();
        when(kafkaTemplate.send(any(Message.class))).thenReturn(new CompletableFuture<>());

        // when / then
        assertThatThrownBy(() -> tested.replay(List.of(CREATED_ID)))
                .isInstanceOf(EventReplayFailedException.class)
                .hasMessage("The broker did not acknowledge every replayed event within PT0.001S");
        assertThat(meters.find(EventReplayMetrics.EVENT_REPLAYS).counters()).isEmpty();
    }

    private EventReplayer replayer(Duration sendTimeout) {
        return new EventReplayer(publishedEvents, outboxProperties, kafkaTemplate, new EventReplayMetrics(meters),
                sendTimeout);
    }

    private double replays(String eventType) {
        Counter counter = meters.find(EventReplayMetrics.EVENT_REPLAYS)
                .tag(EventReplayMetrics.EVENT_TYPE_TAG, eventType)
                .counter();
        assertThat(counter).as("counter of %s", eventType).isNotNull();
        return counter.count();
    }

    private void givenLogged(PublishedEventEntity... events) {
        when(publishedEvents.findAllById(any())).thenReturn(List.of(events));
    }

    private void givenTopicOfEveryType() {
        when(outboxProperties.getEventHolders())
                .thenReturn(Map.of("order-created", ordersTopic, "order-cancelled", ordersTopic));
        when(ordersTopic.getTopic()).thenReturn(TOPIC);
    }

    private void givenBrokerAcknowledges() {
        CompletableFuture<SendResult<String, String>> ack = CompletableFuture.completedFuture(null);
        when(kafkaTemplate.send(any(Message.class))).thenReturn(ack);
    }

    @SuppressWarnings("unchecked")
    private List<Message<String>> sentMessages(int count) {
        ArgumentCaptor<Message<String>> captor = ArgumentCaptor.forClass(Message.class);
        verify(kafkaTemplate, times(count)).send(captor.capture());
        return captor.getAllValues();
    }

    private static PublishedEventEntity created() {
        return new PublishedEventEntity(CREATED_ID, "order-created", "io.github.inbox.contract.OrderCreatedEvent",
                "{\"orderId\":7}", PUBLISHED_AT);
    }

    private static PublishedEventEntity cancelled() {
        return new PublishedEventEntity(CANCELLED_ID, "order-cancelled",
                "io.github.inbox.contract.OrderCancelledEvent", "{\"orderId\":7,\"cancelled\":true}", PUBLISHED_AT);
    }
}
