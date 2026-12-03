package io.github.inbox.notification.api;

import io.swagger.v3.oas.annotations.media.Schema;

import java.time.Instant;
import java.util.UUID;

/**
 * An e-mail the service sent.
 *
 * @param eventId   the order event that caused it
 * @param orderId   the order it is about
 * @param recipient where it was sent
 * @param subject   its subject line
 * @param sentAt    when the mail server accepted it
 */
@Schema(description = "Order confirmation e-mail sent by the service")
public record NotificationResponse(
        @Schema(description = "Id of the order event that triggered the e-mail",
                example = "0195f0a0-0000-7000-8000-000000000001",
                requiredMode = Schema.RequiredMode.REQUIRED)
        UUID eventId,

        @Schema(description = "Id of the order the e-mail is about", example = "7",
                requiredMode = Schema.RequiredMode.REQUIRED)
        Long orderId,

        @Schema(description = "Recipient e-mail address", example = "jane.doe@example.com",
                requiredMode = Schema.RequiredMode.REQUIRED)
        String recipient,

        @Schema(description = "Subject line of the e-mail", example = "Your order 7 is confirmed",
                requiredMode = Schema.RequiredMode.REQUIRED)
        String subject,

        @Schema(description = "When the mail server accepted the e-mail", example = "2026-11-14T10:00:00Z",
                requiredMode = Schema.RequiredMode.REQUIRED)
        Instant sentAt
) {
}
