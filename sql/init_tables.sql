-- =============================================================================
-- PostgreSQL Schema Initialization (Aiven Cloud)
-- Air Quality Monitoring & Pollution Alert System (ASEAN + Vietnam Focus)
-- =============================================================================

-- 1. Metadata cac tram do
CREATE TABLE IF NOT EXISTS stations (
    station_id      VARCHAR(64) PRIMARY KEY,
    station_name    VARCHAR(255) NOT NULL,
    country         VARCHAR(8)   NOT NULL,              -- VN, TH, ID, MY, SG, PH
    city            VARCHAR(128) NOT NULL,
    region          VARCHAR(32)  DEFAULT 'ASEAN',       -- NORTH, CENTRAL, SOUTH, ASEAN
    lat             DOUBLE PRECISION NOT NULL,
    lon             DOUBLE PRECISION NOT NULL,
    source          VARCHAR(32)  NOT NULL,              -- openaq, waqi, open_meteo, simulator
    is_active       BOOLEAN      DEFAULT TRUE,
    created_at      TIMESTAMPTZ  DEFAULT NOW(),
    updated_at      TIMESTAMPTZ  DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_stations_country_city ON stations (country, city);

-- 2. Bang Baseline do Batch Layer tinh theo (station_id, hour_of_day)
--    Speed Layer doc bang nay qua JDBC de tinh Z-score phat hien bat thuong
CREATE TABLE IF NOT EXISTS station_baseline (
    station_id      VARCHAR(64)      NOT NULL,
    hour_of_day     SMALLINT         NOT NULL CHECK (hour_of_day >= 0 AND hour_of_day <= 23),
    mean_pm25       DOUBLE PRECISION NOT NULL,
    std_pm25        DOUBLE PRECISION NOT NULL,
    p95_pm25        DOUBLE PRECISION,
    sample_count    INTEGER          NOT NULL DEFAULT 0,
    updated_at      TIMESTAMPTZ      DEFAULT NOW(),
    PRIMARY KEY (station_id, hour_of_day)
);

-- 3. Lich su canh bao tu Speed Layer
CREATE TABLE IF NOT EXISTS alerts (
    alert_id        VARCHAR(128) PRIMARY KEY,
    station_id      VARCHAR(64)  NOT NULL,
    country         VARCHAR(8)   NOT NULL,
    city            VARCHAR(128),
    lat             DOUBLE PRECISION,
    lon             DOUBLE PRECISION,
    window_start    TIMESTAMPTZ  NOT NULL,
    window_end      TIMESTAMPTZ  NOT NULL,
    detected_at     TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    alert_type      VARCHAR(32)  NOT NULL,              -- THRESHOLD_EXCEEDED, ZSCORE_SPIKE, SENSOR_FAULT
    severity        VARCHAR(16)  NOT NULL,              -- MEDIUM, HIGH, CRITICAL
    metric          VARCHAR(32)  NOT NULL DEFAULT 'pm25',
    observed_value  DOUBLE PRECISION,
    baseline_mean   DOUBLE PRECISION,
    baseline_std    DOUBLE PRECISION,
    z_score         DOUBLE PRECISION,
    aqi             INTEGER,
    message         TEXT
);

CREATE INDEX IF NOT EXISTS idx_alerts_detected_at ON alerts (detected_at DESC);
CREATE INDEX IF NOT EXISTS idx_alerts_station_time ON alerts (station_id, window_start DESC);

-- 4. Luu moc thoi gian keo API cuoi cung (tranh keo trung du lieu)
CREATE TABLE IF NOT EXISTS ingest_state (
    source_name     VARCHAR(64) PRIMARY KEY,            -- vd: waqi_vn, openaq_vn, open_meteo_wx
    last_fetched_at TIMESTAMPTZ NOT NULL,
    records_count   BIGINT      DEFAULT 0,
    updated_at      TIMESTAMPTZ DEFAULT NOW()
);
