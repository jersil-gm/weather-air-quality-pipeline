CREATE TABLE IF NOT EXISTS dim_city (
    city_id INT PRIMARY KEY,
    city TEXT NOT NULL,
    state TEXT NOT NULL,
    region TEXT NOT NULL,
    latitude DOUBLE PRECISION NOT NULL,
    longitude DOUBLE PRECISION NOT NULL,
    population_millions DOUBLE PRECISION NOT NULL,
    population_source TEXT NOT NULL,
    who_pm25_24h DOUBLE PRECISION NOT NULL,
    who_pm10_24h DOUBLE PRECISION NOT NULL
);

CREATE TABLE IF NOT EXISTS fact_hourly (
    city_id INT NOT NULL REFERENCES dim_city(city_id),
    timestamp_utc TIMESTAMPTZ NOT NULL,
    timestamp_ist TIMESTAMPTZ NOT NULL,
    date_ist DATE NOT NULL,
    pm2_5 DOUBLE PRECISION NOT NULL,
    pm10 DOUBLE PRECISION NOT NULL,
    us_aqi INT NOT NULL,
    temperature_c DOUBLE PRECISION NOT NULL,
    humidity_pct DOUBLE PRECISION NOT NULL,
    wind_speed_kmh DOUBLE PRECISION NOT NULL,
    is_modelled BOOLEAN NOT NULL DEFAULT TRUE,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (city_id, timestamp_utc)
);

CREATE TABLE IF NOT EXISTS agg_city_daily (
    city_id INT NOT NULL REFERENCES dim_city(city_id),
    date_ist DATE NOT NULL,
    avg_pm2_5 DOUBLE PRECISION NOT NULL,
    avg_pm10 DOUBLE PRECISION NOT NULL,
    max_us_aqi INT NOT NULL,
    avg_temp_c DOUBLE PRECISION NOT NULL,
    avg_humidity_pct DOUBLE PRECISION NOT NULL,
    avg_wind_speed_kmh DOUBLE PRECISION NOT NULL,
    valid_hours INT NOT NULL,
    is_complete_day BOOLEAN NOT NULL,
    breached_who_pm25 BOOLEAN NOT NULL,
    breached_who_pm10 BOOLEAN NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (city_id, date_ist)
);

CREATE TABLE IF NOT EXISTS quarantine (
    id BIGSERIAL PRIMARY KEY,
    run_id TEXT NOT NULL,
    city_id INT,
    timestamp_utc TEXT,
    reason TEXT NOT NULL,
    raw_payload JSONB NOT NULL,
    quarantined_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id TEXT PRIMARY KEY,
    started_at_utc TIMESTAMPTZ NOT NULL,
    ended_at_utc TIMESTAMPTZ NOT NULL,
    rows_in INT NOT NULL,
    rows_rejected INT NOT NULL,
    rows_loaded INT NOT NULL,
    status TEXT NOT NULL,
    error_summary TEXT
);