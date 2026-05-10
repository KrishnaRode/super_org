package com.superorg.market.api;

import jakarta.validation.Valid;
import jakarta.validation.constraints.*;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.math.BigDecimal;
import java.util.List;

@RestController
@RequestMapping("/api/v1/orders")
@RequiredArgsConstructor
public class OrderApiController {

    private final OrderPlacementService placement;
    private final OrderQueryService     query;

    @PostMapping
    public ResponseEntity<Order> create(@Valid @RequestBody PlaceReq req) {
        var order = placement.place(new NewOrderRequest(
                req.customerId(),
                req.items().stream().map(i -> new OrderItem(i.listingId(), i.qty(), i.unitPrice())).toList(),
                req.paymentToken(),
                req.eventMeta()));
        return ResponseEntity.ok(order);
    }

    @GetMapping("/{id}")
    public ResponseEntity<Order> get(@PathVariable long id) {
        return query.byId(id).map(ResponseEntity::ok).orElse(ResponseEntity.notFound().build());
    }
}

record PlaceReq(@NotBlank String customerId,
                @Size(min = 1) List<ItemReq> items,
                @NotBlank String paymentToken,
                String eventMeta) {}
record ItemReq(@Positive long listingId, @Positive int qty, @NotNull BigDecimal unitPrice) {}
interface OrderQueryService { java.util.Optional<Order> byId(long id); }
