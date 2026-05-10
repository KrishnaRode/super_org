package com.superorg.market.order;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

@Slf4j
@Service
@RequiredArgsConstructor
public class OrderPlacementService {

    private final InventoryReserver  inventory;
    private final PaymentClient      payments;
    private final OrderRepository    orders;
    private final OutboxPublisher    outbox;

    @Transactional
    public Order place(NewOrderRequest req) {
        // 1) reserve stock
        var reservations = inventory.reserveAll(req.items());
        try {
            // 2) authorize payment
            var auth = payments.authorize(req.paymentToken(),
                    req.items().stream().map(OrderItem::lineTotal)
                            .reduce(BigDecimal.ZERO, BigDecimal::add));
            // 3) persist order
            var order = orders.create(new Order(null, req.customerId(),
                    "PAID", Instant.now(), totalOf(req.items()), auth.authId(), req.eventMeta()));
            orders.persistItems(order.orderId(), req.items());
            outbox.publish("order.placed", order);
            return order;
        } catch (RuntimeException ex) {
            log.warn("Order placement failed, rolling back reservations: {}", ex.getMessage());
            inventory.releaseAll(reservations);
            throw ex;
        }
    }

    private BigDecimal totalOf(List<OrderItem> items) {
        return items.stream().map(OrderItem::lineTotal).reduce(BigDecimal.ZERO, BigDecimal::add);
    }
}

record NewOrderRequest(String customerId, List<OrderItem> items,
                       String paymentToken, String eventMeta) {}
record OrderItem(long listingId, int qty, BigDecimal unitPrice) {
    BigDecimal lineTotal() { return unitPrice.multiply(BigDecimal.valueOf(qty)); }
}
record Order(Long orderId, String customerId, String status, Instant placedTs,
             BigDecimal totalAmt, String paymentAuthId, String eventMeta) {}
interface InventoryReserver { java.util.List<Long> reserveAll(java.util.List<OrderItem> items);
                              void releaseAll(java.util.List<Long> ids); }
interface PaymentClient     { PaymentAuth authorize(String token, BigDecimal amt); }
record PaymentAuth(String authId, String network) {}
interface OrderRepository   { Order create(Order o); void persistItems(long orderId, java.util.List<OrderItem> items); }
interface OutboxPublisher   { void publish(String topic, Object payload); }
