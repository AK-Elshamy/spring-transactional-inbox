package io.github.inbox.order.events;

import java.util.UUID;

/**
 * An event sent to Kafka again by {@link EventReplayer}, under the id it was first published with.
 */
public record ReplayedEvent(UUID eventId, String eventType, String topic) {
}
