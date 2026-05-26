# generate_telemetry.py
import pandas as pd
import numpy as np
from datetime import datetime, timedelta

np.random.seed(42)
MACHINES    = [f'M{str(i).zfill(3)}' for i in range(1, 51)]  # M001 to M050
START_DATE  = datetime(2024, 4, 1)
DAYS        = 30
INTERVAL    = 1  # minutes
ANOMALY_PCT = 0.03

ERROR_CODES = [None, None, None, 'E001', 'E002', 'E003', 'E099']

def generate_normal(n):
    return {
        'temperature_c':  np.random.normal(75,  5,  n).clip(50, 100),
        'vibration_hz':   np.random.normal(30,  3,  n).clip(10, 60),
        'pressure_bar':   np.random.normal(5.0, 0.3, n).clip(3,  8),
        'rpm':            np.random.normal(1450, 50, n).clip(1000, 2000),
        'power_kw':       np.random.normal(22,  2,  n).clip(10, 40),
        'oil_level_pct':  np.random.normal(80,  5,  n).clip(20, 100),
        'error_code':     np.random.choice(ERROR_CODES, n),
    }

def inject_anomalies(df):
    idx = df.sample(frac=ANOMALY_PCT, random_state=7).index
    df.loc[idx, 'temperature_c']  = np.random.uniform(105, 130, len(idx))
    df.loc[idx, 'vibration_hz']   = np.random.uniform(70,  100, len(idx))
    df.loc[idx, 'pressure_bar']   = np.random.uniform(9,   12,  len(idx))
    df.loc[idx, 'rpm']            = np.random.uniform(2100, 2500, len(idx))
    df.loc[idx, 'error_code']     = 'E099'
    df['is_injected_anomaly']     = 0
    df.loc[idx, 'is_injected_anomaly'] = 1  # ground truth for validation only
    return df

timestamps = [START_DATE + timedelta(minutes=i) for i in range(DAYS * 24 * 60)]
records    = []

for machine in MACHINES:
    n   = len(timestamps)
    row = generate_normal(n)
    row['machine_id'] = machine
    row['timestamp']  = timestamps
    records.append(pd.DataFrame(row))

df = pd.concat(records, ignore_index=True)
df = inject_anomalies(df)
df = df.sample(frac=1, random_state=1).reset_index(drop=True)  # shuffle

df.to_csv('data/telemetry_raw.csv', index=False)
print(f'Generated {len(df):,} rows  |  Anomalies: {df.is_injected_anomaly.sum():,}')