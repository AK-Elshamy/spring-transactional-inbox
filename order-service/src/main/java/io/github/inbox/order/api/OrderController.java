package io.github.inbox.order.api;

import io.github.inbox.order.order.OrderService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.support.ServletUriComponentsBuilder;

@RestController
@RequestMapping("/api/v1/orders")
public class OrderController implements OrderApi {

    private final OrderService service;

    public OrderController(OrderService service) {
        this.service = service;
    }

    @Override
    @PostMapping
    public ResponseEntity<OrderResponse> create(@RequestBody CreateOrderRequest request) {
        OrderResponse order = service.create(request);
        return ResponseEntity
                .created(ServletUriComponentsBuilder.fromCurrentRequest().path("/{id}").buildAndExpand(order.id()).toUri())
                .body(order);
    }

    @Override
    @GetMapping("/{id}")
    public OrderResponse get(@PathVariable("id") Long id) {
        return service.get(id);
    }

    @Override
    @PostMapping("/{id}/cancel")
    public OrderResponse cancel(
            @PathVariable("id") Long id,
            @RequestBody CancelOrderRequest request
    ) {
        return service.cancel(id, request);
    }
}
