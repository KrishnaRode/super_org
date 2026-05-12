CREATE TABLE return_request (
  return_id INT64 NOT NULL,
  order_id INT64 NOT NULL,
  reason STRING NOT NULL,
  status STRING NOT NULL,
  refund_amt NUMERIC(12,2),
  refund_id STRING(80),
  raised_ts DATETIME NOT NULL DEFAULT CURRENT_DATETIME(),
  resolved_ts DATETIME,
  FOREIGN KEY (order_id) REFERENCES `order`(order_id) NOT ENFORCED
);

CREATE TABLE rating (
  rating_id INT64 NOT NULL,
  order_id INT64 NOT NULL,
  listing_id INT64 NOT NULL,
  customer_id STRING(36) NOT NULL,
  stars INT64 NOT NULL,
  comment STRING,
  created_ts DATETIME NOT NULL DEFAULT CURRENT_DATETIME(),
  FOREIGN KEY (order_id) REFERENCES `order`(order_id) NOT ENFORCED
);

CREATE TABLE outbox (
  outbox_id INT64 NOT NULL,
  topic STRING(80) NOT NULL,
  payload JSON NOT NULL,
  status STRING NOT NULL DEFAULT 'PENDING',
  enq_ts DATETIME NOT NULL DEFAULT CURRENT_DATETIME(),
  sent_ts DATETIME
);

CREATE TABLE seller_scorecard (
  seller_id INT64 NOT NULL,
  metric_dt DATE NOT NULL,
  orders_30d INT64 NOT NULL,
  gmv_30d NUMERIC(15,2) NOT NULL,
  return_pct NUMERIC(6,2) NOT NULL,
  avg_stars NUMERIC(3,2)
);