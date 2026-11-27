package io.github.inbox.order.events;

import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;

public class PublishedEventNotFoundException extends RuntimeException {

    private final List<UUID> eventIds;

    public PublishedEventNotFoundException(List<UUID> eventIds) {
        super("Published events not found: %s".formatted(eventIds.stream()
                .map(UUID::toString)
                .collect(Collectors.joining(", "))));
        this.eventIds = List.copyOf(eventIds);
    }

    public List<UUID> getEventIds() {
        return eventIds;
    }
}
