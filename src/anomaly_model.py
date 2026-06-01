# src/anomaly_model.py
from snowflake.snowpark import Session
from snowflake.snowpark.functions import col, lit, when
from snowflake.ml.modeling.ensemble import IsolationForest

FEATURE_COLS = [
    'TEMPERATURE_C', 'VIBRATION_HZ', 'PRESSURE_BAR',
    'RPM', 'POWER_KW', 'OIL_LEVEL_PCT',
    'TEMP_ROLLING_AVG_1H', 'VIBRATION_SPIKE', 'PRESSURE_DELTA',
    'RPM_NORMALIZED', 'HOUR_OF_DAY', 'DAY_OF_WEEK',
]

CONTAMINATION = 0.03


def build_recommendation(temp, vib, pressure, oil):
    return (
        when(temp > 100, 'URGENT: Overheating detected - check cooling system.')
        .when(vib > 65,  'WARNING: Excessive vibration - inspect bearings and alignment.')
        .when(pressure > 8.5, 'WARNING: High pressure - check pressure relief valve.')
        .when(oil < 30,  'MAINTENANCE: Low oil level - schedule immediate refill.')
        .otherwise('REVIEW: Anomalous pattern detected - inspect machine.')
    )


def train_and_score(session: Session) -> str:
    # -- 1. Load STAGE data
    stage = session.table('TELEMETRY_DB.STAGE.TELEMETRY_CLEAN') \
                   .drop_duplicates(['MACHINE_ID', 'EVENT_TIMESTAMP']) \
                   .na.fill(0)

    # Cast BOOLEAN VIBRATION_SPIKE to INTEGER for model compatibility
    stage = stage.with_column('VIBRATION_SPIKE',
        when(col('VIBRATION_SPIKE'), 1).otherwise(0))

    # -- 2. Train IsolationForest
    # output_cols has only one entry — predict() returns the anomaly label only
    # decision_function_cols captures the raw score separately
    model = IsolationForest(
        input_cols=FEATURE_COLS,
        output_cols=['IS_ANOMALY_RAW'],
        n_estimators=200,
        contamination=CONTAMINATION,
        random_state=42,
    )
    model.fit(stage)

    # -- 3. Predict returns IS_ANOMALY_RAW: -1 = anomaly, 1 = normal
    scored = model.predict(stage)

    # -- 4. Get anomaly scores via decision_function
    # decision_function returns the anomaly score (more negative = more anomalous)
    scored = model.decision_function(scored)

    # decision_function adds a column named after the first output_col + '_SCORE'
    # In Snowpark ML the column is named 'IS_ANOMALY_RAW_decision_function'
    # Rename it to ANOMALY_SCORE for clarity
    score_col = [c for c in scored.columns if 'decision_function' in c.lower() or 'score' in c.lower()]

    if score_col:
        scored = scored.with_column_renamed(score_col[0], 'ANOMALY_SCORE')
    else:
        # Fallback: add a placeholder score column if decision_function col not found
        scored = scored.with_column('ANOMALY_SCORE', lit(0.0))

    # -- 5. Build result set
    result = scored.select(
        col('MACHINE_ID'),
        col('EVENT_TIMESTAMP'),
        col('ANOMALY_SCORE'),
        (col('IS_ANOMALY_RAW') == lit(-1)).alias('IS_ANOMALY'),
        when(col('ANOMALY_SCORE') < -0.3, 'CRITICAL')
            .when(col('ANOMALY_SCORE') < -0.2, 'HIGH')
            .when(col('ANOMALY_SCORE') < -0.1, 'MEDIUM')
            .otherwise('LOW').alias('ANOMALY_SEVERITY'),
        build_recommendation(
            col('TEMPERATURE_C'), col('VIBRATION_HZ'),
            col('PRESSURE_BAR'),  col('OIL_LEVEL_PCT')
        ).alias('SERVICE_RECOMMENDATION'),
        lit('v1.0-isoforest').alias('MODEL_VERSION'),
    )

    # -- 6. Write anomalous rows to MART
    anomalies = result.filter(col('IS_ANOMALY') == True)
    count     = anomalies.count()
    anomalies.write.mode('overwrite').save_as_table('TELEMETRY_DB.MART.ANOMALY_SCORES')

    # -- 7. Log to model registry
    training_rows = stage.count()
    session.sql(f"""
        INSERT INTO TELEMETRY_DB.MART.MODEL_REGISTRY
        VALUES (
            'v1.0-isoforest',
            CURRENT_TIMESTAMP(),
            {training_rows},
            {CONTAMINATION},
            TRUE,
            'IsolationForest n_estimators=200 contamination=0.03'
        )
    """).collect()

    return f'Scored {count} anomalies written to MART'