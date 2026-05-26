# src/stage_transform.py
from snowflake.snowpark.functions import (
    col, to_timestamp, try_cast, when, avg, stddev, lag,
    dayofweek, hour, lit, window
)
from snowflake.snowpark.window import Window
from snowflake.snowpark import Session


def run(session: Session) -> str:
    # -- 1. Read RAW (only unprocessed rows via anti-join pattern)
    raw = session.table('TELEMETRY_DB.RAW.TELEMETRY_EVENTS')
    existing = session.table('TELEMETRY_DB.STAGE.TELEMETRY_CLEAN') \
                      .select('MACHINE_ID', 'EVENT_TIMESTAMP')

    # Anti-join: bring in only new RAW rows not yet in STAGE
    new_raw = raw.join(existing,
        (raw['MACHINE_ID'] == existing['MACHINE_ID']) &
        (to_timestamp(raw['TIMESTAMP']) == existing['EVENT_TIMESTAMP']),
        'leftanti'
    )

    if new_raw.count() == 0:
        return 'No new rows to process'

    # -- 2. Cast and clean
    typed = new_raw.select(
        col('MACHINE_ID'),
        to_timestamp(col('TIMESTAMP')).alias('EVENT_TIMESTAMP'),
        try_cast(col('TEMPERATURE_C'), 'FLOAT').alias('TEMPERATURE_C'),
        try_cast(col('VIBRATION_HZ'),  'FLOAT').alias('VIBRATION_HZ'),
        try_cast(col('PRESSURE_BAR'),  'FLOAT').alias('PRESSURE_BAR'),
        try_cast(col('RPM'),            'FLOAT').alias('RPM'),
        try_cast(col('POWER_KW'),       'FLOAT').alias('POWER_KW'),
        try_cast(col('OIL_LEVEL_PCT'),  'FLOAT').alias('OIL_LEVEL_PCT'),
        col('ERROR_CODE'),
        hour(to_timestamp(col('TIMESTAMP'))).alias('HOUR_OF_DAY'),
        dayofweek(to_timestamp(col('TIMESTAMP'))).alias('DAY_OF_WEEK'),
    ).filter(
        col('MACHINE_ID').isNotNull() & col('EVENT_TIMESTAMP').isNotNull()
    )

    # -- 3. Feature engineering with window functions
    machine_window  = Window.partitionBy('MACHINE_ID').orderBy('EVENT_TIMESTAMP')
    rolling_60      = machine_window.rowsBetween(-59, 0)

    machine_stats   = typed.group_by('MACHINE_ID').agg(
        avg(col('VIBRATION_HZ')).alias('MEAN_VIB'),
        stddev(col('VIBRATION_HZ')).alias('STD_VIB'),
        avg(col('RPM')).alias('MEAN_RPM'),
        stddev(col('RPM')).alias('STD_RPM'),
    )

    enriched = typed.join(machine_stats, 'MACHINE_ID').select(
        col('MACHINE_ID'),
        col('EVENT_TIMESTAMP'),
        col('TEMPERATURE_C'),
        col('VIBRATION_HZ'),
        col('PRESSURE_BAR'),
        col('RPM'),
        col('POWER_KW'),
        col('OIL_LEVEL_PCT'),
        col('ERROR_CODE'),
        avg(col('TEMPERATURE_C')).over(rolling_60).alias('TEMP_ROLLING_AVG_1H'),
        when(col('VIBRATION_HZ') > col('MEAN_VIB') + 2 * col('STD_VIB'), True)
            .otherwise(False).alias('VIBRATION_SPIKE'),
        (col('PRESSURE_BAR') - lag(col('PRESSURE_BAR'), 1).over(machine_window))
            .alias('PRESSURE_DELTA'),
        ((col('RPM') - col('MEAN_RPM')) / (col('STD_RPM') + lit(1e-6)))
            .alias('RPM_NORMALIZED'),
        col('HOUR_OF_DAY'),
        col('DAY_OF_WEEK'),
        )

    # -- 4. Write to STAGE
    count = enriched.count()
    enriched.write.mode('append').save_as_table('TELEMETRY_DB.STAGE.TELEMETRY_CLEAN')
    return f'Processed {count} rows into STAGE'