-- Complex 007: fraud signal score using JSON event payload + IP/device velocity
SELECT  o.order_id,
        o.customer_id,
        o.total_amt,
        JSON_EXTRACT(o.event_meta, '$.ip')              AS ip,
        JSON_EXTRACT(o.event_meta, '$.device_id')       AS device_id,
        (SELECT COUNT(*) FROM `order` o2
          WHERE o2.placed_ts >= DATE_SUB(o.placed_ts, INTERVAL 24 HOUR)
            AND o2.placed_ts <  o.placed_ts
            AND JSON_EXTRACT(o2.event_meta,'$.ip') = JSON_EXTRACT(o.event_meta,'$.ip')) AS ip_velocity_24h,
        (SELECT COUNT(*) FROM `order` o3
          WHERE o3.placed_ts >= DATE_SUB(o.placed_ts, INTERVAL 24 HOUR)
            AND o3.placed_ts <  o.placed_ts
            AND JSON_EXTRACT(o3.event_meta,'$.device_id') = JSON_EXTRACT(o.event_meta,'$.device_id')) AS dev_velocity_24h,
        CASE
            WHEN o.total_amt > 5000
              OR (SELECT COUNT(*) FROM `order` ox
                  WHERE ox.placed_ts >= DATE_SUB(o.placed_ts, INTERVAL 24 HOUR)
                    AND ox.placed_ts <  o.placed_ts
                    AND JSON_EXTRACT(ox.event_meta,'$.ip') = JSON_EXTRACT(o.event_meta,'$.ip')) > 10
            THEN 'HIGH'
            WHEN o.total_amt > 1500 THEN 'MEDIUM'
            ELSE 'LOW'
        END AS fraud_band
FROM    `order` o
WHERE   o.placed_ts >= DATE_SUB(NOW(), INTERVAL 1 HOUR)
ORDER BY ip_velocity_24h DESC, o.total_amt DESC
LIMIT 200;
