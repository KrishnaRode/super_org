-- E-commerce marketplace core schema (MySQL 8.0, InnoDB)

CREATE TABLE customer (
  customer_id  CHAR(36)        PRIMARY KEY,
  email        VARCHAR(120)    NOT NULL UNIQUE,
  display_name VARCHAR(120)    NOT NULL,
  tier         ENUM('STD','SILVER','GOLD','PLATINUM') NOT NULL DEFAULT 'STD',
  is_active    TINYINT(1)      NOT NULL DEFAULT 1,
  created_ts   DATETIME(0)     NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_ts   DATETIME(0)     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  KEY ix_customer_tier (tier, created_ts)
) ENGINE=InnoDB;

CREATE TABLE seller (
  seller_id    BIGINT          PRIMARY KEY AUTO_INCREMENT,
  seller_code  VARCHAR(40)     NOT NULL UNIQUE,
  seller_name  VARCHAR(160)    NOT NULL,
  rating_avg   DECIMAL(3,2)    NOT NULL DEFAULT 0,
  is_active    TINYINT(1)      NOT NULL DEFAULT 1,
  joined_dt    DATE            NOT NULL,
  payout_meta  JSON            NULL
) ENGINE=InnoDB;

CREATE TABLE listing (
  listing_id     BIGINT       PRIMARY KEY AUTO_INCREMENT,
  seller_id      BIGINT       NOT NULL,
  sku            VARCHAR(60)  NOT NULL,
  title          VARCHAR(255) NOT NULL,
  price          DECIMAL(12,2) NOT NULL,
  cost           DECIMAL(12,2) NOT NULL,
  qty_available  INT          NOT NULL DEFAULT 0,
  category       VARCHAR(60)  NOT NULL,
  tags           JSON         NULL,
  is_active      TINYINT(1)   NOT NULL DEFAULT 1,
  created_ts     DATETIME(0)  NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_ts     DATETIME(0)  NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  UNIQUE KEY uk_listing_seller_sku (seller_id, sku),
  KEY ix_listing_active_category (is_active, category, price),
  CONSTRAINT fk_listing_seller FOREIGN KEY (seller_id) REFERENCES seller(seller_id)
) ENGINE=InnoDB;

CREATE TABLE `order` (
  order_id        BIGINT        PRIMARY KEY AUTO_INCREMENT,
  customer_id     CHAR(36)      NOT NULL,
  status          ENUM('PENDING','PAID','SHIPPED','DELIVERED','CANCELLED','FRAUD','RETURNED') NOT NULL,
  placed_ts       DATETIME(0)   NOT NULL,
  total_amt       DECIMAL(14,2) NOT NULL,
  payment_auth_id VARCHAR(80)   NULL,
  event_meta      JSON          NULL,
  KEY ix_order_customer_ts (customer_id, placed_ts),
  KEY ix_order_status_ts   (status, placed_ts),
  CONSTRAINT fk_order_customer FOREIGN KEY (customer_id) REFERENCES customer(customer_id)
) ENGINE=InnoDB
PARTITION BY RANGE (TO_DAYS(placed_ts)) (
  PARTITION p_2025q1 VALUES LESS THAN (TO_DAYS('2025-04-01')),
  PARTITION p_2025q2 VALUES LESS THAN (TO_DAYS('2025-07-01')),
  PARTITION p_2025q3 VALUES LESS THAN (TO_DAYS('2025-10-01')),
  PARTITION p_2025q4 VALUES LESS THAN (TO_DAYS('2026-01-01')),
  PARTITION p_2026q1 VALUES LESS THAN (TO_DAYS('2026-04-01')),
  PARTITION p_2026q2 VALUES LESS THAN (TO_DAYS('2026-07-01')),
  PARTITION p_max    VALUES LESS THAN MAXVALUE
);

CREATE TABLE order_item (
  order_id    BIGINT        NOT NULL,
  line_no     SMALLINT      NOT NULL,
  listing_id  BIGINT        NOT NULL,
  qty         INT           NOT NULL,
  unit_price  DECIMAL(12,2) NOT NULL,
  PRIMARY KEY (order_id, line_no),
  KEY ix_order_item_listing (listing_id),
  CONSTRAINT fk_oi_listing FOREIGN KEY (listing_id) REFERENCES listing(listing_id)
) ENGINE=InnoDB;
