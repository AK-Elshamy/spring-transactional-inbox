package io.github.inbox.order.events;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

/**
 * Counts events sent again by {@link EventReplayer}, per event type. The records of a replay are counted once the
 * broker has acknowledged all of them; a replay that fails counts nothing, even for records already on the topic.
 * Consumers usually skip replayed events, so the counter is read next to their {@code inbox_events_total}.
 */
@Component
public class EventReplayMetrics {

    static final String EVENT_REPLAYS = "event.replays";
    static final String EVENT_TYPE_TAG = "event.type";

    private final MeterRegistry registry;

    public EventReplayMetrics(MeterRegistry registry) {
        this.registry = registry;
    }

    void replayed(String eventType) {
        Counter.builder(EVENT_REPLAYS)
                .description("Published events sent to the broker again under their original id")
                .tag(EVENT_TYPE_TAG, eventType)
                .register(registry)
                .increment();
    }
}
