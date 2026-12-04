USE transactions_db;

CREATE TABLE recovery_log (
    log_id      BIGINT AUTO_INCREMENT PRIMARY KEY,
    tx_id       CHAR(32) NOT NULL,
    node_id     VARCHAR(10) NOT NULL,
    log_type    ENUM('START', 'WRITE', 'COMMIT', 'ABORT', 'CHECKPOINT') NOT NULL,
    event_id    CHAR(32) UNIQUE,
    operation   ENUM('INSERT', 'UPDATE', 'DELETE'),

    trans_id    INT,
    old_row     JSON,
    new_row     JSON,
    target_node VARCHAR(10),

    replication_status  ENUM('NOT_REQUIRED', 'PENDING', 'DONE') DEFAULT 'NOT_REQUIRED',
    attempts            INT NOT NULL DEFAULT 0,
    last_error          TEXT NULL,
    created_time        TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    delivered_at        TIMESTAMP NULL,
    
    INDEX idx_recovery_tx (tx_id),
    INDEX idx_recovery_pending (log_type, replication_status, target_node)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS replication_inbox (
    event_id    CHAR(32) PRIMARY KEY,
    source_node VARCHAR(10) NOT NULL,
    received_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
) ENGINE=InnoDB;
