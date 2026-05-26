# src/anomaly_model.py
from snowflake.snowpark import Session
from snowflake.snowpark.functions import col, current_timestamp, object_construct
from snowflake.ml.modeling.ensemble import IsolationForest
import json

FEATURE_COLS = [
    'TEMPERATURE_C', 'VIBRATION_HZ', 'PRESSURE_BAR',
    'RPM', 'POWER_KW', 'OIL_LEVEL_PCT',
    'TEMP_ROLLING_AVG_1H', 'VIBRATION_SPIKE', 'PRESSURE_DELTA',
    'RPM_NORMALIZED', 'HOUR_OF_DAY', 'DAY_OF_WEEK',
]

CONTAMINATION = 0.03  # matches synthetic anomaly injection rate


def train_and_score(session: Session) -> str:
    stage = session.table('TELEMETRY_DB.STAGE.TELEMETRY_CLEAN') \
                    .drop_duplicates(['MACHINE_ID', 'EVENT_TIMESTAMP']) \
                    .na.fill(0)

    # Cast boolean to int for model compatibility
    from snowflake.snowpark.functions import when
    stage = stage.with_column('VIBRATION_SPIKE',
        when(col('VIBRATION_SPIKE'), 1).otherwise(0))

    # -- Train Isolation Forest
    # Snowpark ML IsolationForest runs distributed inside the warehouse
    model = IsolationForest(
        input_cols=FEATURE_COLS,
        output_cols=['ANOMALY_SCORE', 'IS_ANOMALY_RAW'],
        n_estimators=200,
        contamination=CONTAMINATION,
        random_state=42,
    )
    model.fit(stage)

    # -- Score all rows
    scored = model.predict(stage)

    # Isolation Forest returns: score_samples (negative = more anomalous)
    # IS_ANOMALY_RAW: -1 = anomaly, 1 = normal
    from snowflake.snowpark.functions import lit
    from snowflake.snowpark.functions import abs as snow_abs

    result = scored.select(
        col('MACHINE_ID'),
        col('EVENT_TIMESTAMP'),
        col('ANOMALY_SCORE').alias('ANOMALY_SCORE'),
        (col('IS_ANOMALY_RAW') == lit(-1)).alias('IS_ANOMALY'),
        # Severity bucketing based on score magnitude
        when(col('ANOMALY_SCORE') < -0.3, 'CRITICAL')
            .when(col('ANOMALY_SCORE') < -0.2, 'HIGH')
            .when(col('ANOMALY_SCORE') < -0.1, 'MEDIUM')
            .otherwise('LOW').alias('ANOMALY_SEVERITY'),
        build_recommendation(col('TEMPERATURE_C'), col('VIBRATION_HZ'),
            col('PRESSURE_BAR'), col('OIL_LEVEL_PCT')).alias('SERVICE_RECOMMENDATION'),
        lit('v1.0-isoforest').alias('MODEL_VERSION'),
    )

    # Write anomalous rows only to MART
    anomalies = result.filter(col('IS_ANOMALY') == True)
    count = anomalies.count()
    anomalies.write.mode('overwrite').save_as_table('TELEMETRY_DB.MART.ANOMALY_SCORES')

    # Update model registry
    session.sql(f'''
        INSERT INTO TELEMETRY_DB.MART.MODEL_REGISTRY
            VALUES ('v1.0-isoforest', CURRENT_TIMESTAMP(), {stage.count()},
                    {CONTAMINATION}, TRUE, 'IsolationForest n=200')
    ''').collect()

    return f'Scored {count} anomalies written to MART'


def build_recommendation(temp, vib, pressure, oil):
    """Rule-based recommendation engine on top of ML anomaly flag."""
    from snowflake.snowpark.functions import concat, lit, when
    return (
        when(temp > 100, 'URGENT: Overheating detected — check cooling system. ')
        .when(vib > 65, 'WARNING: Excessive vibration — inspect bearings and alignment. ')
        .when(pressure > 8.5, 'WARNING: High pressure — check pressure relief valve. ')
        .when(oil < 30, 'MAINTENANCE: Low oil level — schedule immediate refill. ')
        .otherwise('REVIEW: Anomalous pattern detected — inspect machine. ')
    )