package io.github.inbox.order.events;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class EventReplayMetricsUnitTest {

    private SimpleMeterRegistry meters;
    private EventReplayMetrics tested;

    @BeforeEach
    void setUp() {
        meters = new SimpleMeterRegistry();
        tested = new EventReplayMetrics(meters);
    }

    @Test
    @DisplayName("UT replayed() when called for two types should keep a separate count per type")
    void replayed_whenCalledForTwoTypes_shouldCountPerType() {
        // when
        tested.replayed("order-created");
        tested.replayed("order-created");
        tested.replayed("order-cancelled");

        // then
        assertThat(count("order-created")).isEqualTo(2.0);
        assertThat(count("order-cancelled")).isEqualTo(1.0);
    }

    @Test
    @DisplayName("UT constructor when nothing was replayed should register no counter")
    void constructor_whenNothingWasReplayed_shouldRegisterNoCounter() {
        // then
        assertThat(meters.find(EventReplayMetrics.EVENT_REPLAYS).counters()).isEmpty();
    }

    private double count(String eventType) {
        Counter counter = meters.find(EventReplayMetrics.EVENT_REPLAYS)
                .tag(EventReplayMetrics.EVENT_TYPE_TAG, eventType)
                .counter();
        assertThat(counter).as("counter of %s", eventType).isNotNull();
        return counter.count();
    }
}
