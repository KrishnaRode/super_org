SELECT  status,
        COUNT(*)        AS orders,
        SUM(total_amt)  AS gmv
FROM    `order`
WHERE   DATE(placed_ts) = CURRENT_DATE()
GROUP BY status
ORDER BY gmv DESC