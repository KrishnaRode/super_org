CREATE TABLE customer (
  customer_id STRING PRIMARY KEY NOT ENFORCED,
  email STRING NOT NULL,
  display_name STRING NOT NULL,
  tier STRING NOT NULL DEFAULT 'STD',
  is_active BOOL NOT NULL DEFAULT TRUE,
  created_ts DATETIME NOT NULL DEFAULT CURRENT_DATETIME(),
  updated_ts DATETIME NOT NULL DEFAULT CURRENT_DATETIME()
)
CLUSTER BY (tier, created_ts);

CREATE TABLE seller (
  seller_id INT64 PRIMARY KEY NOT ENFORCED,
  seller_code STRING NOT NULL,
  seller_name STRING NOT NULL,
  rating_avg NUMERIC(3,2) NOT NULL DEFAULT 0,
  is_active BOOL NOT NULL DEFAULT TRUE,
  joined_dt DATE NOT NULL,
  payout_meta JSON
);

CREATE TABLE listing (
  listing_id INT64 PRIMARY KEY NOT ENFORCED,
  seller_id INT64 NOT NULL,
  sku STRING NOT NULL,
  title STRING NOT NULL,
  price NUMERIC(12,2) NOT NULL,
  cost NUMERIC(12,2) NOT NULL,
  qty_available INT64 NOT NULL DEFAULT 0,
  category STRING NOT NULL,
  tags JSON,
  is_active BOOL NOT NULL DEFAULT TRUE,
  created_ts DATETIME NOT NULL DEFAULT CURRENT_DATETIME(),
  updated_ts DATETIME NOT NULL DEFAULT CURRENT_DATETIME(),
  FOREIGN KEY (seller_id) REFERENCES seller(seller_id) NOT ENFORCED
)
CLUSTER BY (is_active, category, price);

CREATE TABLE `order` (
  order_id INT64 PRIMARY KEY NOT ENFORCED,
  customer_id STRING NOT NULL,
  status STRING NOT NULL,
  placed_ts DATETIME NOT NULL,
  total_amt NUMERIC(14,2) NOT NULL,
  payment_auth_id STRING,
  event_meta JSON,
  FOREIGN KEY (customer_id) REFERENCES customer(customer_id) NOT ENFORCED
)
PARTITION BY DATE(placed_ts)
CLUSTER BY (customer_id, placed_ts);

CREATE TABLE order_item (
  order_id INT64 NOT NULL,
  line_no INT64 NOT NULL,
  listing_id INT64 NOT NULL,
  qty INT64 NOT NULL,
  unit_price NUMERIC(12,2) NOT NULL,
  FOREIGN KEY (listing_id) REFERENCES listing(listing_id) NOT ENFORCED
)
CLUSTER BY (listing_id);