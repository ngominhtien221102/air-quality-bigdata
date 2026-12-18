-- =============================================================================
-- PostgreSQL Schema Initialization (Cloud / Local)
-- Air Quality Monitoring & Pollution Alert System (ASEAN + Vietnam Focus)
-- =============================================================================

-- 0. Theo doi phien ban schema (migration)
CREATE TABLE IF NOT EXISTS schema_migrations (
    version         VARCHAR(32) PRIMARY KEY,
    description     TEXT        NOT NULL,
    applied_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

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
    is_simulated    BOOLEAN      NOT NULL DEFAULT FALSE,
    message         TEXT
);

ALTER TABLE alerts ADD COLUMN IF NOT EXISTS is_simulated BOOLEAN NOT NULL DEFAULT FALSE;

CREATE INDEX IF NOT EXISTS idx_alerts_detected_at ON alerts (detected_at DESC);
CREATE INDEX IF NOT EXISTS idx_alerts_station_time ON alerts (station_id, window_start DESC);

-- 4. Luu moc thoi gian keo API cuoi cung theo (source_name, scope_key)
CREATE TABLE IF NOT EXISTS ingest_state (
    source_name     VARCHAR(64) NOT NULL,               -- vd: waqi_api, openaq_api, open_meteo_wx
    scope_key       VARCHAR(64) NOT NULL DEFAULT 'ALL', -- vd: VN-HN-001, Hanoi, ASEAN
    last_fetched_at TIMESTAMPTZ NOT NULL,
    records_count   BIGINT      DEFAULT 0,
    updated_at      TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (source_name, scope_key)
);

ALTER TABLE ingest_state ADD COLUMN IF NOT EXISTS scope_key VARCHAR(64) NOT NULL DEFAULT 'ALL';

-- Upgrade legacy PK (source_name) -> composite PK (source_name, scope_key) idempotently
DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM pg_constraint c
        JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = ANY(c.conkey)
        WHERE c.conrelid = 'ingest_state'::regclass
          AND c.contype = 'p'
        GROUP BY c.conname
        HAVING COUNT(*) = 1
    ) THEN
        ALTER TABLE ingest_state DROP CONSTRAINT ingest_state_pkey;
        ALTER TABLE ingest_state ADD PRIMARY KEY (source_name, scope_key);
    END IF;
END $$;

INSERT INTO schema_migrations (version, description)
VALUES ('001_init_tables', 'Initial schema: stations, station_baseline, alerts (is_simulated), ingest_state (scope_key)')
ON CONFLICT (version) DO NOTHING;

INSERT INTO schema_migrations (version, description)
VALUES ('002_ingest_state_composite_pk', 'Upgrade ingest_state primary key to (source_name, scope_key)')
ON CONFLICT (version) DO NOTHING;
