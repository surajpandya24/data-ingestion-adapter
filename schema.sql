CREATE TABLE IF NOT EXISTS readings (
    reading_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    device_id TEXT NOT NULL,
    city TEXT,
    ward TEXT,
    observed_at TIMESTAMPTZ NOT NULL,
    pm25 DOUBLE PRECISION NOT NULL
        CHECK (pm25 >= 0 AND pm25 <= 1000),
    pm10 DOUBLE PRECISION,
    no2 DOUBLE PRECISION,
    temperature_c DOUBLE PRECISION,
    inserted_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT readings_device_time_unique
        UNIQUE (device_id, observed_at)
);

CREATE INDEX IF NOT EXISTS readings_city_observed_at_idx
    ON readings (city, observed_at);

CREATE TABLE IF NOT EXISTS quarantine (
    quarantine_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    raw_record JSONB NOT NULL,
    reasons JSONB NOT NULL,
    quarantined_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS readings_observed_at_idx
    ON readings (observed_at);