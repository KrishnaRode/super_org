-- Easy 001: orders placed today by status
SELECT  status,
        COUNT(*)        AS orders,
        SUM(total_amt)  AS gmv
FROM    `order`
WHERE   DATE(placed_ts) = CURDATE()
GROUP BY status
ORDER BY gmv DESC;
