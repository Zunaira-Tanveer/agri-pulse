-- Agri Pulse database. Runs automatically the first time Postgres starts.

-- 1) Every file (batch) that the ingestor collects is tracked here
CREATE TABLE IF NOT EXISTS batches (
    batch_id    TEXT PRIMARY KEY,
    source      TEXT NOT NULL,                      -- weather | flood | csv
    file_path   TEXT NOT NULL,                      -- where the raw file is in staging
    status      TEXT NOT NULL DEFAULT 'pending'
                CHECK (status IN ('pending','processing','done','failed')),
    attempts    INT  NOT NULL DEFAULT 0,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- 2) Clean weather/soil and river readings
CREATE TABLE IF NOT EXISTS city_readings (
    id                 BIGSERIAL PRIMARY KEY,
    city               TEXT NOT NULL,
    source             TEXT NOT NULL CHECK (source IN ('weather','flood')),
    time               TIMESTAMPTZ NOT NULL,
    temp_c             REAL,
    rain_mm            REAL,
    soil_moisture_pct  REAL,
    soil_status        TEXT,                        -- IRRIGATE | OK | WET
    et0_mm             REAL,
    river_discharge    REAL,
    flood_risk         TEXT,                        -- LOW | HIGH
    alert_flag         BOOLEAN NOT NULL DEFAULT FALSE,
    batch_id           TEXT REFERENCES batches(batch_id),
    -- This line makes the system idempotent: same reading can never be stored twice
    CONSTRAINT uq_city_source_time UNIQUE (city, source, time)
);

-- 3) Clean mandi prices from the CSV inbox
CREATE TABLE IF NOT EXISTS crop_prices (
    id               BIGSERIAL PRIMARY KEY,
    city             TEXT NOT NULL,
    crop             TEXT NOT NULL,
    price_date       DATE NOT NULL,
    price_pkr_40kg   REAL NOT NULL,
    price_change_pct REAL,
    batch_id         TEXT REFERENCES batches(batch_id),
    CONSTRAINT uq_city_crop_date UNIQUE (city, crop, price_date)
);

-- 4) One row per city with the newest values, used by the dashboard
CREATE OR REPLACE VIEW latest_city_status AS
WITH w AS (
    SELECT DISTINCT ON (city) city, time, temp_c, rain_mm, soil_moisture_pct, soil_status
    FROM city_readings WHERE source = 'weather' ORDER BY city, time DESC
), f AS (
    SELECT DISTINCT ON (city) city, river_discharge, flood_risk
    FROM city_readings WHERE source = 'flood' ORDER BY city, time DESC
), p AS (
    SELECT DISTINCT ON (city) city, price_pkr_40kg, price_change_pct
    FROM crop_prices WHERE crop = 'wheat' ORDER BY city, price_date DESC
)
SELECT w.city, w.time, w.temp_c, w.rain_mm, w.soil_moisture_pct, w.soil_status,
       f.river_discharge, f.flood_risk,
       p.price_pkr_40kg AS wheat_price, p.price_change_pct
FROM w
LEFT JOIN f ON f.city = w.city
LEFT JOIN p ON p.city = w.city;
