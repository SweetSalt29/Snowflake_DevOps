-- ============================================================
-- STAGE 5: DATA QUALITY ASSERTIONS
-- Project: Machine Telemetry Anomaly Detection
-- Run after each pipeline execution to validate data integrity
-- All tests should return 0 — any non-zero result = pipeline bug
-- ============================================================

-- TEST 1: RAW must have no null MACHINE_ID
SELECT COUNT(*) AS FAIL_COUNT FROM TELEMETRY_DB.RAW.TELEMETRY_EVENTS
WHERE MACHINE_ID IS NULL;
-- Expected: 0

-- TEST 2: STAGE must have no null timestamps
SELECT COUNT(*) AS FAIL_COUNT FROM TELEMETRY_DB.STAGE.TELEMETRY_CLEAN
WHERE EVENT_TIMESTAMP IS NULL;
-- Expected: 0

-- TEST 3: STAGE temperature must be in physical range
SELECT COUNT(*) AS FAIL_COUNT FROM TELEMETRY_DB.STAGE.TELEMETRY_CLEAN
WHERE TEMPERATURE_C < 0 OR TEMPERATURE_C > 200;
-- Expected: 0

-- TEST 4: STAGE row count must be >= RAW row count * 0.95
-- Allows for up to 5% null/bad row filtering in the transform
SELECT
    RAW_COUNT,
    STAGE_COUNT,
    CASE WHEN STAGE_COUNT < RAW_COUNT * 0.95 THEN 'FAIL' ELSE 'PASS' END AS STATUS
FROM (
    SELECT
        (SELECT COUNT(*) FROM TELEMETRY_DB.RAW.TELEMETRY_EVENTS)   AS RAW_COUNT,
        (SELECT COUNT(*) FROM TELEMETRY_DB.STAGE.TELEMETRY_CLEAN)  AS STAGE_COUNT
);

-- TEST 5: MART anomaly scores must all be between -1 and 1
SELECT COUNT(*) AS FAIL_COUNT FROM TELEMETRY_DB.MART.ANOMALY_SCORES
WHERE ANOMALY_SCORE < -1 OR ANOMALY_SCORE > 1;
-- Expected: 0

-- TEST 6: All MART rows must have a non-null SERVICE_RECOMMENDATION
SELECT COUNT(*) AS FAIL_COUNT FROM TELEMETRY_DB.MART.ANOMALY_SCORES
WHERE SERVICE_RECOMMENDATION IS NULL OR SERVICE_RECOMMENDATION = '';
-- Expected: 0

-- TEST 7: MART must reference only machines that exist in STAGE
SELECT COUNT(*) AS FAIL_COUNT
FROM TELEMETRY_DB.MART.ANOMALY_SCORES M
LEFT JOIN (SELECT DISTINCT MACHINE_ID FROM TELEMETRY_DB.STAGE.TELEMETRY_CLEAN) S
    ON M.MACHINE_ID = S.MACHINE_ID
WHERE S.MACHINE_ID IS NULL;
-- Expected: 0

-- TEST 8: Model version in MART must match active model in registry
SELECT COUNT(*) AS FAIL_COUNT FROM TELEMETRY_DB.MART.ANOMALY_SCORES A
WHERE NOT EXISTS (
    SELECT 1 FROM TELEMETRY_DB.MART.MODEL_REGISTRY R
    WHERE R.MODEL_VERSION = A.MODEL_VERSION AND R.IS_ACTIVE = TRUE
);
-- Expected: 0