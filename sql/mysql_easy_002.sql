-- Easy 002: out-of-stock listings on active sellers
SELECT  l.listing_id, l.title, l.sku, l.qty_available, s.seller_name
FROM    listing l
JOIN    seller  s ON s.seller_id = l.seller_id
WHERE   l.is_active = 1 AND s.is_active = 1
  AND   l.qty_available <= 0
ORDER BY l.updated_ts DESC
LIMIT 200;
