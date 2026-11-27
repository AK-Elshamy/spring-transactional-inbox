package io.github.inbox.order.events;

import io.github.dmitriyiliyov.oncebox.core.OnceboxHeaders;
import io.github.dmitriyiliyov.oncebox.core.outbox.OutboxPropertiesHolder;
import io.github.dmitriyiliyov.oncebox.core.outbox.OutboxPropertiesHolder.EventPropertiesHolder;
import net.logstash.logback.marker.LogstashMarker;
import net.logstash.logback.marker.Markers;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import java.util.stream.Collectors;

import static io.github.inbox.contract.ObservabilityVocabulary.EVENT_ACTION;
import static io.github.inbox.contract.ObservabilityVocabulary.EVENT_ID;
import static io.github.inbox.contract.ObservabilityVocabulary.EVENT_REPLAYED;
import static io.github.inbox.contract.ObservabilityVocabulary.EVENT_TYPE;
import static io.github.inbox.contract.ObservabilityVocabulary.KAFKA_TOPIC;

/**
 * Sends events from the {@link PublishedEventEntity} log to Kafka again, each as the outbox sent it the first time:
 * the stored payload, the topic configured for its type and the {@code oncebox_event_id},
 * {@code oncebox_event_type} and {@code oncebox_event_payload_type} headers. A consumer's inbox therefore skips an
 * event it has already consumed and processes one it has not.
 * <p>
 * The records go straight to the broker, not through the outbox: they leave the moment {@link #replay} is called,
 * and no outbox row can collide with the event's original id. They go through the template the outbox sends with
 * ({@code oncebox.outbox.sender.bean-name}), so the producer settings are the same.
 */
@Component
public class EventReplayer {

    private static final Logger log = LoggerFactory.getLogger(EventReplayer.class);

    private final PublishedEventRepository publishedEvents;
    private final OutboxPropertiesHolder outboxProperties;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final EventReplayMetrics metrics;
    private final Duration sendTimeout;

    public EventReplayer(PublishedEventRepository publishedEvents,
                         OutboxPropertiesHolder outboxProperties,
                         @Qualifier("kafkaTemplate") KafkaTemplate<String, String> kafkaTemplate,
                         EventReplayMetrics metrics,
                         @Value("${app.event-replay.send-timeout}") Duration sendTimeout) {
        this.publishedEvents = publishedEvents;
        this.outboxProperties = outboxProperties;
        this.kafkaTemplate = kafkaTemplate;
        this.metrics = metrics;
        this.sendTimeout = sendTimeout;
    }

    /**
     * Sends the events with these ids again, once each, and returns when the broker has acknowledged every record.
     * Nothing is sent unless every id is in the log and every event type still has a topic configured.
     * <p>
     * When the broker fails or does not answer in time, some of the records may already be on the topic. Calling
     * the method again with the same ids is safe: consumers skip what they have consumed.
     * <p>
     * The send timeout bounds the whole call once the producer is connected. Before that the producer's own
     * {@code max.block.ms} applies to the first record, while it waits for the topic's metadata.
     *
     * @param eventIds the ids the events were published under, none of them {@code null}; a repeated id is sent once
     * @return the events sent, in the order of their first id in {@code eventIds}
     * @throws PublishedEventNotFoundException if any of the ids is not in the log
     * @throws IllegalStateException           if an event's type has no topic configured under
     *                                         {@code oncebox.outbox.events}
     * @throws EventReplayFailedException      if a record could not be sent, the broker refused one or did not
     *                                         acknowledge every record within {@code app.event-replay.send-timeout},
     *                                         or the wait was interrupted
     */
    public List<ReplayedEvent> replay(Collection<UUID> eventIds) {
        Set<UUID> ids = new LinkedHashSet<>(eventIds);
        ids.forEach(id -> Objects.requireNonNull(id, "eventIds cannot contain null"));
        Map<UUID, PublishedEventEntity> found = publishedEvents.findAllById(ids).stream()
                .collect(Collectors.toMap(PublishedEventEntity::getId, Function.identity()));
        List<UUID> missing = ids.stream()
                .filter(id -> !found.containsKey(id))
                .toList();
        if (!missing.isEmpty()) {
            throw new PublishedEventNotFoundException(missing);
        }
        Map<String, EventPropertiesHolder> eventTypes = outboxProperties.getEventHolders();
        List<ReplayedEvent> replayed = ids.stream()
                .map(found::get)
                .map(event -> new ReplayedEvent(event.getId(), event.getEventType(), topic(eventTypes, event)))
                .toList();
        send(replayed, found);
        return replayed;
    }

    private void send(List<ReplayedEvent> replayed, Map<UUID, PublishedEventEntity> events) {
        long deadline = System.nanoTime() + sendTimeout.toNanos();
        List<CompletableFuture<?>> acks = new ArrayList<>(replayed.size());
        for (ReplayedEvent target : replayed) {
            try {
                acks.add(kafkaTemplate.send(message(target, events.get(target.eventId()))));
            } catch (RuntimeException e) {
                throw new EventReplayFailedException(
                        "Could not send replayed event %s".formatted(target.eventId()), e);
            }
        }
        try {
            CompletableFuture.allOf(acks.toArray(CompletableFuture[]::new))
                    .get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new EventReplayFailedException("Interrupted while waiting for the broker", e);
        } catch (ExecutionException e) {
            throw new EventReplayFailedException("The broker refused a replayed event", e.getCause());
        } catch (TimeoutException e) {
            throw new EventReplayFailedException(
                    "The broker did not acknowledge every replayed event within %s".formatted(sendTimeout), e);
        }
        for (ReplayedEvent event : replayed) {
            metrics.replayed(event.eventType());
            log.info(fields(event), "Event {} of type {} replayed to {}", event.eventId(), event.eventType(),
                    event.topic());
        }
    }

    private static String topic(Map<String, EventPropertiesHolder> eventTypes, PublishedEventEntity event) {
        EventPropertiesHolder eventType = eventTypes.get(event.getEventType());
        if (eventType == null) {
            throw new IllegalStateException("No outbox topic configured for event type '%s' of event %s"
                    .formatted(event.getEventType(), event.getId()));
        }
        return eventType.getTopic();
    }

    private static Message<String> message(ReplayedEvent target, PublishedEventEntity event) {
        return MessageBuilder
                .withPayload(event.getPayload())
                .setHeader(KafkaHeaders.TOPIC, target.topic())
                .setHeader(OnceboxHeaders.EVENT_ID.getValue(), event.getId().toString())
                .setHeader(OnceboxHeaders.EVENT_TYPE.getValue(), event.getEventType())
                .setHeader(OnceboxHeaders.EVENT_PAYLOAD_TYPE.getValue(), event.getPayloadType())
                .build();
    }

    private static LogstashMarker fields(ReplayedEvent event) {
        return Markers.appendEntries(Map.of(
                EVENT_ACTION, EVENT_REPLAYED,
                EVENT_ID, event.eventId().toString(),
                EVENT_TYPE, event.eventType(),
                KAFKA_TOPIC, event.topic()
        ));
    }
}
