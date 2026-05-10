-- Medium 003 (schema-driven): customer 360 lite — 90d order behavior with returns + AOV
SELECT  c.customer_id,
        c.email,
        c.tier,
        COUNT(DISTINCT o.order_id)                                  AS orders_90d,
        COUNT(DISTINCT CASE WHEN r.return_id IS NOT NULL
                            THEN o.order_id END)                    AS orders_w_return,
        SUM(o.total_amt)                                            AS gmv_90d,
        AVG(o.total_amt)                                            AS aov,
        SUM(COALESCE(r.refund_amt, 0))                              AS refunds_90d,
        MAX(o.placed_ts)                                            AS last_order_ts,
        DATEDIFF(CURDATE(), MAX(o.placed_ts))                       AS days_since_last
FROM    customer c
LEFT JOIN `order` o ON o.customer_id = c.customer_id
                    AND o.placed_ts >= DATE_SUB(NOW(), INTERVAL 90 DAY)
                    AND o.status NOT IN ('CANCELLED','FRAUD')
LEFT JOIN return_request r ON r.order_id = o.order_id
WHERE   c.is_active = 1
GROUP BY c.customer_id, c.email, c.tier
HAVING  orders_90d > 0
ORDER BY gmv_90d DESC
LIMIT 500;
