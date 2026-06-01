# streamlit/anomaly_dashboard.py
import streamlit as st
from snowflake.snowpark.context import get_active_session
import pandas as pd
import altair as alt

st.set_page_config(page_title='Machine Telemetry Anomaly Dashboard', layout='wide')
session = get_active_session()

st.title('Machine Telemetry Anomaly Detection')
st.caption('Powered by Snowpark ML Isolation Forest')

# ── Sidebar filters
with st.sidebar:
    st.header('Filters')
    machines = session.sql(
        'SELECT DISTINCT MACHINE_ID FROM TELEMETRY_DB.MART.ANOMALY_SCORES ORDER BY 1'
    ).to_pandas()['MACHINE_ID'].tolist()

    selected_machines = st.multiselect('Machine IDs', machines, default=machines[:5])
    severity_filter   = st.multiselect('Severity', ['CRITICAL','HIGH','MEDIUM','LOW'],
                                        default=['CRITICAL','HIGH'])

# Guard: do not run queries if filters are empty
if not selected_machines or not severity_filter:
    st.warning('Select at least one Machine ID and one Severity level from the sidebar.')
    st.stop()

machine_filter_sql  = ', '.join([f"'{m}'" for m in selected_machines])
severity_filter_sql = ', '.join([f"'{s}'" for s in severity_filter])

# ── KPI Cards
col1, col2, col3, col4 = st.columns(4)

total_anomalies = session.sql(
    'SELECT COUNT(*) AS N FROM TELEMETRY_DB.MART.ANOMALY_SCORES'
).collect()[0]['N']

critical_count = session.sql(
    "SELECT COUNT(*) AS N FROM TELEMETRY_DB.MART.ANOMALY_SCORES WHERE ANOMALY_SEVERITY='CRITICAL'"
).collect()[0]['N']

affected_machines = session.sql(
    'SELECT COUNT(DISTINCT MACHINE_ID) AS N FROM TELEMETRY_DB.MART.ANOMALY_SCORES'
).collect()[0]['N']

col1.metric('Total Anomalies', f'{total_anomalies:,}')
col2.metric('Critical Alerts', f'{critical_count:,}')
col3.metric('Machines Affected', affected_machines)
col4.metric('Model Version', 'v1.0-isoforest')

st.divider()

# ── Anomaly timeline chart
timeline_df = session.sql(f'''
    SELECT
        DATE_TRUNC('hour', EVENT_TIMESTAMP) AS HOUR,
        ANOMALY_SEVERITY,
        COUNT(*) AS ANOMALY_COUNT
    FROM TELEMETRY_DB.MART.ANOMALY_SCORES
    WHERE MACHINE_ID IN ({machine_filter_sql})
      AND ANOMALY_SEVERITY IN ({severity_filter_sql})
    GROUP BY 1, 2
    ORDER BY 1
''').to_pandas()

if not timeline_df.empty:
    color_scale = alt.Scale(
        domain=['CRITICAL', 'HIGH', 'MEDIUM', 'LOW'],
        range=['#FF0000', '#FF8C00', '#FFD700', '#90EE90']
    )
    timeline_chart = alt.Chart(timeline_df).mark_bar().encode(
        x=alt.X('HOUR:T', title='Time'),
        y=alt.Y('ANOMALY_COUNT:Q', title='Anomaly Count'),
        color=alt.Color('ANOMALY_SEVERITY:N', scale=color_scale, title='Severity'),
        tooltip=['HOUR:T', 'ANOMALY_SEVERITY:N', 'ANOMALY_COUNT:Q']
    ).properties(title='Anomalies Over Time by Severity', height=350)
    st.altair_chart(timeline_chart, use_container_width=True)
else:
    st.info('No anomalies found for the selected filters.')

# ── Machine-level risk table
st.subheader('Machine Risk Summary')
risk_df = session.sql(f'''
    SELECT
        MACHINE_ID,
        COUNT(*) AS TOTAL_ANOMALIES,
        SUM(CASE WHEN ANOMALY_SEVERITY = 'CRITICAL' THEN 1 ELSE 0 END) AS CRITICAL,
        MIN(ANOMALY_SCORE) AS WORST_SCORE,
        MAX(EVENT_TIMESTAMP) AS LAST_ANOMALY,
        ANY_VALUE(SERVICE_RECOMMENDATION) AS RECOMMENDATION
    FROM TELEMETRY_DB.MART.ANOMALY_SCORES
    WHERE MACHINE_ID IN ({machine_filter_sql})
    GROUP BY 1
    ORDER BY CRITICAL DESC, TOTAL_ANOMALIES DESC
''').to_pandas()

st.dataframe(risk_df, use_container_width=True)

# ── Anomaly score distribution box plot
st.subheader('Anomaly Score Distribution by Machine')
score_df = session.sql(f'''
    SELECT MACHINE_ID, ANOMALY_SCORE
    FROM TELEMETRY_DB.MART.ANOMALY_SCORES
    WHERE MACHINE_ID IN ({machine_filter_sql})
''').to_pandas()

if not score_df.empty:
    box_chart = alt.Chart(score_df).mark_boxplot(extent='min-max').encode(
        x=alt.X('MACHINE_ID:N', title='Machine ID'),
        y=alt.Y('ANOMALY_SCORE:Q', title='Anomaly Score (lower = more anomalous)'),
        color=alt.Color('MACHINE_ID:N', legend=None)
    ).properties(title='Anomaly Score Distribution by Machine', height=350)
    st.altair_chart(box_chart, use_container_width=True)