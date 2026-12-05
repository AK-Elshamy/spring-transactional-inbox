package io.github.inbox.order.api;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Positive;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestBody;

public interface OrderApi {

    @Operation(summary = "Create order")
    @ApiResponses({
            @ApiResponse(responseCode = "201", description = "Order successfully created"),
            @ApiResponse(responseCode = "400", description = "Request validation failed")
    })
    ResponseEntity<OrderResponse> create(@RequestBody @Valid CreateOrderRequest request);

    @Operation(summary = "Get order by id")
    @ApiResponses({
            @ApiResponse(responseCode = "200", description = "Order successfully retrieved"),
            @ApiResponse(responseCode = "400", description = "Request validation failed"),
            @ApiResponse(responseCode = "404", description = "Order not found")
    })
    OrderResponse get(
            @Parameter(description = "Id of the order", required = true)
            @PathVariable("id") @Positive Long id
    );

    @Operation(summary = "Cancel order by id")
    @ApiResponses({
            @ApiResponse(responseCode = "200", description = "Order successfully cancelled"),
            @ApiResponse(responseCode = "400", description = "Request validation failed"),
            @ApiResponse(responseCode = "404", description = "Order not found"),
            @ApiResponse(responseCode = "409", description = "Order is already cancelled")
    })
    OrderResponse cancel(
            @Parameter(description = "Id of the order to cancel", required = true)
            @PathVariable("id") @Positive Long id,
            @RequestBody @Valid CancelOrderRequest request
    );
}
