package io.github.inbox.order.admin;

import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

import java.util.List;
import java.util.UUID;

public record EventReplayRequest(
        @NotEmpty(message = "eventIds must not be empty")
        @Size(max = 100, message = "eventIds must contain at most {max} ids")
        List<@NotNull(message = "eventIds must not contain null") UUID> eventIds
) {
}
