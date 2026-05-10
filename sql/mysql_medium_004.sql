-- Medium 004: replenishment list — listings whose 14d sell rate exceeds inventory
WITH sell_14d AS (
    SELECT oi.listing_id,
           SUM(oi.qty)/14.0 AS daily_rate,
           SUM(oi.qty)      AS sold_14d
    FROM   order_item oi
    JOIN   `order` o ON o.order_id = oi.order_id
    WHERE  o.placed_ts >= DATE_SUB(NOW(), INTERVAL 14 DAY)
      AND  o.status NOT IN ('CANCELLED','FRAUD')
    GROUP BY oi.listing_id
)
SELECT  l.listing_id,
        l.sku,
        l.title,
        s.daily_rate,
        l.qty_available,
        ROUND(l.qty_available / NULLIF(s.daily_rate, 0), 1) AS days_of_supply,
        CASE
            WHEN s.daily_rate IS NULL              THEN 'NO_DATA'
            WHEN l.qty_available = 0               THEN 'STOCKOUT'
            WHEN l.qty_available/s.daily_rate < 7  THEN 'REPLENISH'
            WHEN l.qty_available/s.daily_rate < 14 THEN 'WATCH'
            ELSE 'OK'
        END AS bucket
FROM    listing l
LEFT JOIN sell_14d s ON s.listing_id = l.listing_id
WHERE   l.is_active = 1
ORDER BY days_of_supply ASC;
