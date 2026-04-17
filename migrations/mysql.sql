CREATE TABLE IF NOT EXISTS calc_jobs (
    id                  VARCHAR(36) PRIMARY KEY,
    status              ENUM('pending','running','completed','failed') NOT NULL DEFAULT 'pending',
    triggered_by        ENUM('pipeline','manual') NOT NULL,
    needs_recalculation TINYINT(1) NOT NULL DEFAULT 0,
    created_at          DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    started_at          DATETIME NULL,
    completed_at        DATETIME NULL,
    error_message       TEXT NULL
);

CREATE TABLE IF NOT EXISTS calc_checkpoints (
    job_id         VARCHAR(36) NOT NULL,
    range_key      VARCHAR(20) NOT NULL,
    status         ENUM('pending','running','completed','failed') NOT NULL DEFAULT 'pending',
    started_at     DATETIME NULL,
    completed_at   DATETIME NULL,
    rows_processed BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (job_id, range_key),
    INDEX idx_job_id (job_id)
);
