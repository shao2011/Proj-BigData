-- ============================================================================
-- Trino Lambda Serving Layer Queries
-- Merges Batch Views (historical up to batch_metadata.last_batch_cutoff)
-- with Speed Layer Real-time Views (newer than last_batch_cutoff).
-- ============================================================================

-- 1. Unified State Accident Summary (Batch baseline + Real-time delta after cutoff)
WITH cutoff AS (
    SELECT COALESCE(
        MAX(last_batch_cutoff),
        TIMESTAMP '1970-01-01 00:00:00 UTC'
    ) AS last_batch_ts
    FROM cassandra.traffic_accidents.batch_metadata
    WHERE job_name = 'accidents_batch'
),
batch_part AS (
    SELECT
        state,
        state_name,
        region,
        total_accidents AS accident_count,
        high_severity_accidents,
        avg_risk_index * total_accidents AS sum_risk_index,
        'batch' AS layer_source
    FROM cassandra.traffic_accidents.batch_state_risk_summary
),
realtime_part AS (
    SELECT
        r.state,
        r.state AS state_name,
        'Realtime' AS region,
        SUM(r.accident_count) AS accident_count,
        SUM(r.high_severity_count) AS high_severity_accidents,
        SUM(r.sum_risk_index) AS sum_risk_index,
        'speed' AS layer_source
    FROM cassandra.traffic_accidents.rt_state_hotspots r
    CROSS JOIN cutoff c
    WHERE r.window_start > c.last_batch_ts
    GROUP BY r.state
)
SELECT
    state,
    MAX(state_name) AS state_name,
    SUM(accident_count) AS unified_accidents,
    SUM(high_severity_accidents) AS unified_high_severity,
    ROUND(SUM(sum_risk_index) / NULLIF(SUM(accident_count), 0), 2) AS avg_risk_index
FROM (
    SELECT * FROM batch_part
    UNION ALL
    SELECT * FROM realtime_part
) combined
GROUP BY state
ORDER BY unified_accidents DESC;

-- 2. Unified Hourly Timeline (Batch historical hours + Speed real-time windows)
WITH cutoff AS (
    SELECT COALESCE(
        MAX(max_event_date),
        DATE '1970-01-01'
    ) AS max_batch_date,
    COALESCE(
        MAX(last_batch_cutoff),
        TIMESTAMP '1970-01-01 00:00:00 UTC'
    ) AS last_batch_ts
    FROM cassandra.traffic_accidents.batch_metadata
    WHERE job_name = 'accidents_batch'
)
SELECT
    CAST(b.event_date AS VARCHAR) AS bucket_label,
    b.event_hour,
    b.accident_count,
    b.moving_avg_3h,
    'batch' AS source_layer
FROM cassandra.traffic_accidents.batch_hourly_trends b
CROSS JOIN cutoff c
WHERE b.event_date <= c.max_batch_date
UNION ALL
SELECT
    CAST(r.window_start AS VARCHAR) AS bucket_label,
    HOUR(r.window_start) AS event_hour,
    r.accident_count,
    CAST(NULL AS DOUBLE) AS moving_avg_3h,
    'speed' AS source_layer
FROM cassandra.traffic_accidents.rt_accidents_by_window r
CROSS JOIN cutoff c
WHERE r.window_start > c.last_batch_ts
ORDER BY bucket_label ASC;

-- 3. Live Real-time Alerts joined with Batch State Risk Context
SELECT
    a.alert_date,
    a.window_start,
    a.state,
    s.region,
    a.accident_count AS rt_5m_count,
    a.avg_severity AS rt_avg_severity,
    s.accidents_per_100k_pop AS historical_rate_per_100k
FROM cassandra.traffic_accidents.rt_anomaly_alerts a
LEFT JOIN cassandra.traffic_accidents.batch_state_risk_summary s
    ON a.state = s.state
ORDER BY a.window_start DESC;

