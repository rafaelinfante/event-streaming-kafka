CREATE TABLE order_read_model (
    order_id    VARCHAR(64) NOT NULL,
    version     INT         NOT NULL,
    status      VARCHAR(16) NOT NULL,
    customer_id VARCHAR(64),
    item_count  INT         NOT NULL DEFAULT 0,
    total_minor BIGINT      NOT NULL DEFAULT 0,
    placed_at   DATETIME(6),
    updated_at  DATETIME(6),
    PRIMARY KEY (order_id)
) ENGINE = InnoDB;

CREATE INDEX idx_order_read_model_status ON order_read_model (status);
CREATE INDEX idx_order_read_model_updated_at ON order_read_model (updated_at);

CREATE TABLE order_event_log (
    id          BIGINT      NOT NULL AUTO_INCREMENT,
    order_id    VARCHAR(64) NOT NULL,
    version     INT         NOT NULL,
    type        VARCHAR(16) NOT NULL,
    occurred_at DATETIME(6) NOT NULL,
    PRIMARY KEY (id),
    CONSTRAINT uk_order_version UNIQUE (order_id, version)
) ENGINE = InnoDB;

CREATE INDEX idx_order_event_log_order_id ON order_event_log (order_id);

CREATE TABLE inventory (
    product_id VARCHAR(64) NOT NULL,
    available  INT         NOT NULL,
    PRIMARY KEY (product_id)
) ENGINE = InnoDB;

CREATE TABLE inventory_reservation (
    order_id    VARCHAR(64) NOT NULL,
    reserved_at DATETIME(6),
    PRIMARY KEY (order_id)
) ENGINE = InnoDB;
