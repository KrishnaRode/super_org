-- Medium 005 (schema-driven): seller scorecard joining order + order_item + return + rating
SELECT  s.seller_id,
        s.seller_name,
        COUNT(DISTINCT o.order_id)                                AS orders_30d,
        SUM(oi.qty * oi.unit_price)                               AS gmv_30d,
        AVG(rt.stars)                                             AS avg_stars,
        SUM(CASE WHEN rt.stars <= 2 THEN 1 ELSE 0 END)            AS bad_reviews,
        SUM(CASE WHEN r.return_id IS NOT NULL THEN 1 ELSE 0 END)  AS returns_30d,
        SUM(CASE WHEN r.return_id IS NOT NULL THEN 1 ELSE 0 END)
            * 100.0 / NULLIF(COUNT(DISTINCT o.order_id), 0)       AS return_pct
FROM    seller s
LEFT JOIN listing l       ON l.seller_id = s.seller_id
LEFT JOIN order_item oi   ON oi.listing_id = l.listing_id
LEFT JOIN `order` o       ON o.order_id = oi.order_id
                          AND o.placed_ts >= DATE_SUB(NOW(), INTERVAL 30 DAY)
LEFT JOIN return_request r ON r.order_id = o.order_id
LEFT JOIN rating rt        ON rt.order_id = o.order_id
WHERE   s.is_active = 1
GROUP BY s.seller_id, s.seller_name
HAVING  orders_30d > 0
ORDER BY gmv_30d DESC;
