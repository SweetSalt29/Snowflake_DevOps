#src/stage_transform.py
from snowflake.snowpark.functions import (
    col, try_cast, when, avg, stddev, lag,
    dayofweek, hour, lit, current_timestamp
)
from snowflake.snowpark.window import Window
from snowflake.snowpark import Session


def run(session: Session) -> str:

    raw      = session.table('TELEMETRY_DB.RAW.TELEMETRY_EVENTS')
    existing = session.table('TELEMETRY_DB.STAGE.TELEMETRY_CLEAN') \
                      .select('MACHINE_ID', 'EVENT_TIMESTAMP')

    new_raw = raw.join(
        existing,
        (raw['MACHINE_ID'] == existing['MACHINE_ID']) &
        (raw['"TIMESTAMP"'] == existing['EVENT_TIMESTAMP']),
        'leftanti'
    )

    if new_raw.count() == 0:
        return 'No new rows to process'

    typed = new_raw.select(
        col('MACHINE_ID'),
        col('"TIMESTAMP"').cast('TIMESTAMP_NTZ').alias('EVENT_TIMESTAMP'),
        try_cast(col('TEMPERATURE_C'), 'FLOAT').alias('TEMPERATURE_C'),
        try_cast(col('VIBRATION_HZ'),  'FLOAT').alias('VIBRATION_HZ'),
        try_cast(col('PRESSURE_BAR'),  'FLOAT').alias('PRESSURE_BAR'),
        try_cast(col('RPM'),           'FLOAT').alias('RPM'),
        try_cast(col('POWER_KW'),      'FLOAT').alias('POWER_KW'),
        try_cast(col('OIL_LEVEL_PCT'), 'FLOAT').alias('OIL_LEVEL_PCT'),
        col('ERROR_CODE'),
        hour(col('"TIMESTAMP"').cast('TIMESTAMP_NTZ')).alias('HOUR_OF_DAY'),
        dayofweek(col('"TIMESTAMP"').cast('TIMESTAMP_NTZ')).alias('DAY_OF_WEEK'),
    ).filter(
        col('MACHINE_ID').isNotNull() & col('EVENT_TIMESTAMP').isNotNull()
    )

    machine_window = Window.partitionBy('MACHINE_ID').orderBy('EVENT_TIMESTAMP')
    rolling_60     = machine_window.rowsBetween(-59, 0)

    typed = typed.with_column('MEAN_VIB', avg(col('VIBRATION_HZ')).over(Window.partitionBy('MACHINE_ID')))
    typed = typed.with_column('STD_VIB',  stddev(col('VIBRATION_HZ')).over(Window.partitionBy('MACHINE_ID')))
    typed = typed.with_column('MEAN_RPM', avg(col('RPM')).over(Window.partitionBy('MACHINE_ID')))
    typed = typed.with_column('STD_RPM',  stddev(col('RPM')).over(Window.partitionBy('MACHINE_ID')))

    enriched = typed.select(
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
        current_timestamp().alias('LOADED_AT'),  # explicitly provide the 16th column
    )

    count = enriched.count()
    enriched.write.mode('append').save_as_table('TELEMETRY_DB.STAGE.TELEMETRY_CLEAN')
    return f'Processed {count} rows into STAGE'