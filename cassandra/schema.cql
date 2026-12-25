-- Idempotent Cassandra Schema for US Traffic Accidents Lambda Architecture
-- Replication Factor = 2 for multi-node fault-tolerance in Kubernetes (3-node cluster)

CREATE KEYSPACE IF NOT EXISTS traffic_accidents
WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2};

USE traffic_accidents;

-- ============================================================================
-- SPEED LAYER (REAL-TIME VIEWS)
-- ============================================================================

CREATE TABLE IF NOT EXISTS rt_accidents_by_window (
    window_date date,
    window_start timestamp,
    accident_count bigint,
    avg_severity double,
    avg_distance_mi double,
    avg_risk_index double,
    PRIMARY KEY ((window_date), window_start)
) WITH CLUSTERING ORDER BY (window_start DESC);

CREATE TABLE IF NOT EXISTS rt_severity_by_window (
    window_date date,
    window_start timestamp,
    severity int,
    accident_count bigint,
    PRIMARY KEY ((window_date), window_start, severity)
) WITH CLUSTERING ORDER BY (window_start DESC, severity ASC);

CREATE TABLE IF NOT EXISTS rt_weather_by_window (
    window_date date,
    window_start timestamp,
    weather_group text,
    weather_condition text,
    accident_count bigint,
    avg_severity double,
    PRIMARY KEY ((window_date), window_start, weather_group, weather_condition)
) WITH CLUSTERING ORDER BY (window_start DESC, weather_group ASC, weather_condition ASC);

CREATE TABLE IF NOT EXISTS rt_state_hotspots (
    window_date date,
    window_start timestamp,
    state text,
    accident_count bigint,
    high_severity_count bigint,
    avg_risk_index double,
    sum_risk_index double,
    PRIMARY KEY ((window_date), window_start, state)
) WITH CLUSTERING ORDER BY (window_start DESC, state ASC);

CREATE TABLE IF NOT EXISTS rt_anomaly_alerts (
    alert_date date,
    window_start timestamp,
    state text,
    accident_count bigint,
    avg_severity double,
    PRIMARY KEY ((alert_date), window_start, state)
) WITH CLUSTERING ORDER BY (window_start DESC, state ASC);

-- ============================================================================
-- BATCH LAYER (PRECOMPUTED HISTORICAL VIEWS)
-- ============================================================================

CREATE TABLE IF NOT EXISTS batch_state_risk_summary (
    region text,
    state text,
    state_name text,
    division text,
    total_accidents bigint,
    high_severity_accidents bigint,
    avg_severity double,
    avg_duration_min double,
    avg_risk_index double,
    accidents_per_100k_pop double,
    accidents_per_10k_drivers double,
    updated_at timestamp,
    PRIMARY KEY ((region), state)
);

CREATE TABLE IF NOT EXISTS batch_city_hotspots (
    state text,
    city_rank int,
    city text,
    accident_count bigint,
    avg_severity double,
    avg_risk_index double,
    dominant_weather_group text,
    PRIMARY KEY ((state), city_rank, city)
) WITH CLUSTERING ORDER BY (city_rank ASC, city ASC);

CREATE TABLE IF NOT EXISTS batch_hourly_trends (
    event_date date,
    event_hour int,
    time_slot text,
    accident_count bigint,
    moving_avg_3h double,
    prev_hour_count bigint,
    hour_delta bigint,
    p50_duration_min double,
    p90_duration_min double,
    p99_duration_min double,
    avg_risk_index double,
    PRIMARY KEY ((event_date), event_hour)
) WITH CLUSTERING ORDER BY (event_hour ASC);

CREATE TABLE IF NOT EXISTS batch_severity_pivot (
    state text PRIMARY KEY,
    sev_1_count bigint,
    sev_2_count bigint,
    sev_3_count bigint,
    sev_4_count bigint,
    total_count bigint,
    severe_ratio double
);

CREATE TABLE IF NOT EXISTS batch_road_feature_impact (
    road_feature text,
    present_flag boolean,
    accident_count bigint,
    high_severity_rate double,
    avg_duration_min double,
    avg_risk_index double,
    PRIMARY KEY ((road_feature), present_flag)
);

CREATE TABLE IF NOT EXISTS batch_anomaly_events (
    event_date date,
    state text,
    city text,
    event_hour int,
    observed_count bigint,
    baseline_mean double,
    baseline_stddev double,
    z_score double,
    avg_severity double,
    severity_anomaly_flag boolean,
    PRIMARY KEY ((event_date), state, city, event_hour)
);

-- ============================================================================
-- LAMBDA METADATA (COORDINATES BATCH & REAL-TIME MERGE IN TRINO)
-- ============================================================================

CREATE TABLE IF NOT EXISTS batch_metadata (
    job_name text PRIMARY KEY,
    last_batch_cutoff timestamp,
    max_event_date date,
    rows_processed bigint,
    duration_sec double,
    updated_at timestamp
);

-- ============================================================================
-- SPARK MLLIB PREDICTIVE ANALYTICS VIEWS
-- ============================================================================

CREATE TABLE IF NOT EXISTS ml_model_metrics (
    model_name text,
    trained_at timestamp,
    run_id text,
    train_rows bigint,
    test_rows bigint,
    auc_roc double,
    auc_pr double,
    accuracy double,
    f1_score double,
    pos_f1 double,
    num_trees int,
    max_depth int,
    PRIMARY KEY ((model_name), trained_at, run_id)
) WITH CLUSTERING ORDER BY (trained_at DESC, run_id DESC);

CREATE TABLE IF NOT EXISTS ml_feature_importance (
    model_name text,
    run_id text,
    feature_rank int,
    feature_name text,
    importance double,
    PRIMARY KEY ((model_name, run_id), feature_rank, feature_name)
) WITH CLUSTERING ORDER BY (feature_rank ASC, feature_name ASC);

