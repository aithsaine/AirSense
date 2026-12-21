-- ============================================================
-- Table 1 : Référentiel des capteurs (métadonnées)
-- ============================================================
CREATE TABLE IF NOT EXISTS sensors_reference (
    sensor_id           BIGINT PRIMARY KEY,
    sensor_name         VARCHAR(100),
    parameter_name      VARCHAR(50),
    parameter_display   VARCHAR(50),
    units               VARCHAR(20),
    valid_min           DOUBLE PRECISION,
    valid_max           DOUBLE PRECISION,
    location_id         BIGINT,
    location_name       VARCHAR(100),
    updated_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- ============================================================
-- Table 2 : Métadonnées des stations
-- ============================================================
CREATE TABLE IF NOT EXISTS airsense_locations_metadata (
    location_id         BIGINT PRIMARY KEY,
    location_name       VARCHAR(100),
    country_code        VARCHAR(10),
    country_name        VARCHAR(100),
    timezone            VARCHAR(50),
    latitude            DOUBLE PRECISION,
    longitude           DOUBLE PRECISION,
    is_mobile           BOOLEAN,
    is_monitor          BOOLEAN,
    provider_name       VARCHAR(100),
    owner_name          VARCHAR(100),
    datetime_first      TIMESTAMP,
    datetime_last       TIMESTAMP,
    updated_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- ============================================================
-- Table 3 : Mesures nettoyées et validées (avec statut)
-- ============================================================
CREATE TABLE IF NOT EXISTS airsense_processed_data (
    id                  BIGSERIAL PRIMARY KEY,
    location_id         BIGINT,
    location_name       VARCHAR(100),
    sensor_id           BIGINT,
    parameter_name      VARCHAR(50),
    parameter_display   VARCHAR(50),
    units               VARCHAR(20),
    value               DOUBLE PRECISION,
    valid_min           DOUBLE PRECISION,
    valid_max           DOUBLE PRECISION,
    validation_status   VARCHAR(20),
    datetime_utc        TIMESTAMP,
    timestamp           TIMESTAMP,
    status              VARCHAR(20),
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_processed_timestamp ON airsense_processed_data (timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_processed_sensor ON airsense_processed_data (sensor_id);
CREATE INDEX IF NOT EXISTS idx_processed_status ON airsense_processed_data (status);

-- ============================================================
-- Table 4 : Métriques agrégées (moyenne, pics)
-- ============================================================
CREATE TABLE IF NOT EXISTS airsense_metrics (
    id                  BIGSERIAL PRIMARY KEY,
    window_start        TIMESTAMP,
    window_end          TIMESTAMP,
    location_id         BIGINT,
    location_name       VARCHAR(100),
    sensor_id           BIGINT,
    parameter_name      VARCHAR(50),
    parameter_display   VARCHAR(50),
    units               VARCHAR(20),
    avg_value           DOUBLE PRECISION,
    max_value           DOUBLE PRECISION,
    min_value           DOUBLE PRECISION,
    nb_measures         BIGINT,
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_metrics_window ON airsense_metrics (window_start DESC);
CREATE INDEX IF NOT EXISTS idx_metrics_sensor ON airsense_metrics (sensor_id);

-- ============================================================
-- Vue pour les anomalies (facultatif, mais pratique)
-- ============================================================
CREATE OR REPLACE VIEW airsense_anomalies_view AS
SELECT *
FROM airsense_processed_data
WHERE status = 'ANOMALY_HIGH' OR validation_status = 'INVALID_RANGE';

-- ============================================================
-- Droits
-- ============================================================
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO dataops;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public TO dataops;
GRANT ALL PRIVILEGES ON SCHEMA public TO dataops;