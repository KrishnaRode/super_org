-- Returns, refunds, ratings, audit

CREATE TABLE return_request (
  return_id      BIGINT        PRIMARY KEY AUTO_INCREMENT,
  order_id       BIGINT        NOT NULL,
  reason         ENUM('DAMAGED','WRONG_ITEM','NOT_AS_DESCRIBED','SIZE_DOES_NOT_FIT','OTHER') NOT NULL,
  status         ENUM('OPEN','APPROVED','DENIED','RECEIVED','REFUNDED') NOT NULL,
  refund_amt     DECIMAL(12,2) NULL,
  refund_id      VARCHAR(80)   NULL,
  raised_ts      DATETIME(0)   NOT NULL DEFAULT CURRENT_TIMESTAMP,
  resolved_ts    DATETIME(0)   NULL,
  KEY ix_return_order (order_id),
  CONSTRAINT fk_return_order FOREIGN KEY (order_id) REFERENCES `order`(order_id)
) ENGINE=InnoDB;

CREATE TABLE rating (
  rating_id    BIGINT        PRIMARY KEY AUTO_INCREMENT,
  order_id     BIGINT        NOT NULL,
  listing_id   BIGINT        NOT NULL,
  customer_id  CHAR(36)      NOT NULL,
  stars        TINYINT       NOT NULL CHECK (stars BETWEEN 1 AND 5),
  comment      TEXT          NULL,
  created_ts   DATETIME(0)   NOT NULL DEFAULT CURRENT_TIMESTAMP,
  KEY ix_rating_listing (listing_id),
  CONSTRAINT fk_rating_order FOREIGN KEY (order_id) REFERENCES `order`(order_id)
) ENGINE=InnoDB;

CREATE TABLE outbox (
  outbox_id     BIGINT        PRIMARY KEY AUTO_INCREMENT,
  topic         VARCHAR(80)   NOT NULL,
  payload       JSON          NOT NULL,
  status        ENUM('PENDING','SENT','FAILED') NOT NULL DEFAULT 'PENDING',
  enq_ts        DATETIME(0)   NOT NULL DEFAULT CURRENT_TIMESTAMP,
  sent_ts       DATETIME(0)   NULL,
  KEY ix_outbox_status (status, enq_ts)
) ENGINE=InnoDB;

CREATE TABLE seller_scorecard (
  seller_id   BIGINT        NOT NULL,
  metric_dt   DATE          NOT NULL,
  orders_30d  INT           NOT NULL,
  gmv_30d     DECIMAL(15,2) NOT NULL,
  return_pct  DECIMAL(6,2)  NOT NULL,
  avg_stars   DECIMAL(3,2)  NULL,
  PRIMARY KEY (seller_id, metric_dt)
) ENGINE=InnoDB;
