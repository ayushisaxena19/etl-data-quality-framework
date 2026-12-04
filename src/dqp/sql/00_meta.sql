-- Operational metadata: batch control, drift log, file-level ingestion audit, DQ results.
CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS meta;

CREATE TABLE IF NOT EXISTS meta.batch_log (
    batch_date      DATE PRIMARY KEY,
    status          VARCHAR,          -- RUNNING | SUCCESS | FAILED | FAILED_DQ
    run_id          VARCHAR,
    started_at      TIMESTAMP,
    finished_at     TIMESTAMP,
    error_message   VARCHAR
);

CREATE TABLE IF NOT EXISTS meta.ingestion_audit (
    batch_date      DATE,
    source          VARCHAR,
    file_name       VARCHAR,
    file_rows       BIGINT,           -- counted from the file itself
    loaded_rows     BIGINT,           -- counted in bronze after load
    run_id          VARCHAR,
    loaded_at       TIMESTAMP
);

CREATE TABLE IF NOT EXISTS meta.schema_drift_log (
    batch_date      DATE,
    source          VARCHAR,
    drift_type      VARCHAR,          -- ADDED_COLUMN | MISSING_OPTIONAL_COLUMN
    column_name     VARCHAR,
    detected_at     TIMESTAMP
);

CREATE TABLE IF NOT EXISTS meta.dq_results (
    run_id          VARCHAR,
    batch_date      DATE,
    layer           VARCHAR,
    rule_name       VARCHAR,
    check_type      VARCHAR,
    dimension       VARCHAR,
    table_name      VARCHAR,
    severity        VARCHAR,
    status          VARCHAR,          -- PASS | FAIL | WARN
    failed_rows     BIGINT,
    total_rows      BIGINT,
    failure_pct     DOUBLE,
    details         VARCHAR,
    executed_at     TIMESTAMP
);
