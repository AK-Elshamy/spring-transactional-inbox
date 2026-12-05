package io.github.inbox.notification.mail;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CancelledOrderEntityUnitTest {

    private static final Instant NOW = Instant.parse("2026-11-14T10:00:00Z");

    @Test
    @DisplayName("UT CancelledOrderEntity when created should expose orderId and cancelledAt")
    void constructor_whenValid_shouldExposeFields() {
        CancelledOrderEntity entity = new CancelledOrderEntity(42L, NOW);

        assertThat(entity.getOrderId()).isEqualTo(42L);
        assertThat(entity.getCancelledAt()).isEqualTo(NOW);
    }

    @Test
    @DisplayName("UT CancelledOrderEntity when null arguments are passed should throw NullPointerException")
    void constructor_whenNullArguments_shouldThrow() {
        assertThatThrownBy(() -> new CancelledOrderEntity(null, NOW))
            .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new CancelledOrderEntity(42L, null))
            .isInstanceOf(NullPointerException.class);
    }
}
