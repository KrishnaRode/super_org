package com.superorg.market.returns;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;

@Service
@RequiredArgsConstructor
public class ReturnsApprover {

    private final OrderLookup orders;
    private final ReturnRepo  repo;
    private final RefundClient refunds;

    public ReturnDecision evaluate(ReturnRequest req) {
        var order = orders.find(req.orderId())
            .orElseThrow(() -> new IllegalArgumentException("order not found"));
        if (Duration.between(order.placedTs(), Instant.now()).toDays() > 30)
            return ReturnDecision.deny("WINDOW_EXPIRED");
        if ("FRAUD".equals(order.status()))
            return ReturnDecision.deny("FRAUD_FLAGGED");
        if (req.reason() == ReturnReason.SIZE_DOES_NOT_FIT && order.category().equals("INTIMATES"))
            return ReturnDecision.deny("HYGIENE_NON_RETURNABLE");

        var refund = refunds.issuePartial(order.paymentAuthId(),
                req.refundAmt() != null ? req.refundAmt() : order.totalAmt());
        repo.markApproved(req.returnId(), refund.refundId());
        return ReturnDecision.approve(refund.refundId());
    }
}

record ReturnRequest(long returnId, long orderId, ReturnReason reason, BigDecimal refundAmt) {}
enum ReturnReason { DAMAGED, WRONG_ITEM, NOT_AS_DESCRIBED, SIZE_DOES_NOT_FIT, OTHER }
record ReturnDecision(boolean approved, String reason, String refundId) {
    static ReturnDecision approve(String r) { return new ReturnDecision(true, null, r); }
    static ReturnDecision deny(String reason) { return new ReturnDecision(false, reason, null); }
}
record OrderInfo(long orderId, String status, Instant placedTs, String category,
                 String paymentAuthId, BigDecimal totalAmt) {}
interface OrderLookup { java.util.Optional<OrderInfo> find(long orderId); }
interface ReturnRepo  { void markApproved(long returnId, String refundId); }
interface RefundClient{ Refund issuePartial(String authId, BigDecimal amt); }
record Refund(String refundId) {}
