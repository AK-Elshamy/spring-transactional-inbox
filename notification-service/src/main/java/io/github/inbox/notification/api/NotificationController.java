package io.github.inbox.notification.api;

import io.github.inbox.notification.mail.NotificationQueryService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import jakarta.validation.constraints.Positive;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
@RequestMapping("/api/v1/notifications")
public class NotificationController {

    private final NotificationQueryService service;

    public NotificationController(NotificationQueryService service) {
        this.service = service;
    }

    @Operation(summary = "List notifications sent for an order")
    @ApiResponses({
            @ApiResponse(responseCode = "200", description = "Notifications successfully retrieved"),
            @ApiResponse(responseCode = "400", description = "Request validation failed")
    })
    @GetMapping
    public List<NotificationResponse> findByOrder(@Parameter(description = "Id of the order", required = true)
                                                  @RequestParam("orderId") @Positive Long orderId) {
        return service.findByOrder(orderId);
    }
}
