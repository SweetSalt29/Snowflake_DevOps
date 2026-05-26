-- STAGE layer: cleaned, typed, feature-engineered
CREATE TABLE IF NOT EXISTS TELEMETRY_DB.STAGE.TELEMETRY_CLEAN (
    MACHINE_ID          VARCHAR(20)    NOT NULL,
    EVENT_TIMESTAMP     TIMESTAMP_NTZ  NOT NULL,
    TEMPERATURE_C       FLOAT,
    VIBRATION_HZ        FLOAT,
    PRESSURE_BAR        FLOAT,
    RPM                 FLOAT,
    POWER_KW            FLOAT,
    OIL_LEVEL_PCT       FLOAT,
    ERROR_CODE          VARCHAR(20),
    -- Engineered features
    TEMP_ROLLING_AVG_1H FLOAT,    -- 60-row rolling mean of temperature
    VIBRATION_SPIKE     BOOLEAN,  -- TRUE if vibration > 2 std devs from machine mean
    PRESSURE_DELTA      FLOAT,    -- pressure - previous row pressure for same machine
    RPM_NORMALIZED      FLOAT,    -- (RPM - machine_mean_rpm) / machine_std_rpm
    HOUR_OF_DAY         INTEGER,  -- extracted for temporal patterns
    DAY_OF_WEEK         INTEGER,
    LOADED_AT           TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);