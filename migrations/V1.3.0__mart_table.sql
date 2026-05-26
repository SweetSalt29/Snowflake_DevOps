-- MART (GOLD) layer: anomaly detection output
CREATE TABLE IF NOT EXISTS TELEMETRY_DB.MART.ANOMALY_SCORES (
    MACHINE_ID              VARCHAR(20)   NOT NULL,
    EVENT_TIMESTAMP         TIMESTAMP_NTZ NOT NULL,
    ANOMALY_SCORE           FLOAT,        -- raw Isolation Forest score (-1 to 1)
    IS_ANOMALY              BOOLEAN,      -- TRUE if score above threshold
    ANOMALY_SEVERITY        VARCHAR(20),  -- LOW / MEDIUM / HIGH / CRITICAL
    CONTRIBUTING_FEATURES   VARIANT,      -- JSON: which features drove the anomaly
    SERVICE_RECOMMENDATION  VARCHAR(500), -- Human-readable recommendation
    MODEL_VERSION           VARCHAR(50),  -- model registry version tag
    SCORED_AT               TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- Model registry table: tracks which model version is active
CREATE TABLE IF NOT EXISTS TELEMETRY_DB.MART.MODEL_REGISTRY (
    MODEL_VERSION   VARCHAR(50)   NOT NULL,
    TRAINED_AT      TIMESTAMP_NTZ NOT NULL,
    TRAINING_ROWS   INTEGER,
    CONTAMINATION   FLOAT,
    IS_ACTIVE       BOOLEAN       DEFAULT TRUE,
    NOTES           VARCHAR(500)
);