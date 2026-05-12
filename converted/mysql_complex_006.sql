WITH first_buy AS (
    SELECT customer_id, MIN(DATE(placed_ts)) AS first_dt
    FROM   `order`
    WHERE  status IN ('PAID','SHIPPED','DELIVERED')
    GROUP BY customer_id
),
acts AS (
    SELECT  fb.customer_id,
            fb.first_dt,
            DATE(o.placed_ts) AS order_dt
    FROM    first_buy fb
    JOIN    `order`   o ON o.customer_id = fb.customer_id
                        AND o.status IN ('PAID','SHIPPED','DELIVERED')
)
SELECT  FORMAT_DATE('%Y%U', first_dt)                               AS cohort_week,
        DIV(DATE_DIFF(order_dt, first_dt, DAY), 7)                  AS week_offset,
        COUNT(DISTINCT customer_id)                                 AS active_users
FROM    acts
WHERE   first_dt >= DATE_SUB(CURRENT_DATE(), INTERVAL 90 DAY)
GROUP BY cohort_week, week_offset
ORDER BY cohort_week, week_offset