-- RAW layer: exact mirror of CSV columns + loaded_at audit column
-- Append-only. Never update or delete rows here.
CREATE TABLE IF NOT EXISTS TELEMETRY_DB.RAW.TELEMETRY_EVENTS (
    MACHINE_ID          VARCHAR(20),
    TIMESTAMP           VARCHAR(50),   -- stored as string; cast in STAGE
    TEMPERATURE_C       VARCHAR(20),
    VIBRATION_HZ        VARCHAR(20),
    PRESSURE_BAR        VARCHAR(20),
    RPM                 VARCHAR(20),
    POWER_KW            VARCHAR(20),
    OIL_LEVEL_PCT       VARCHAR(20),
    ERROR_CODE          VARCHAR(20),
    LOADED_AT           TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);