CREATE TABLE IF NOT EXISTS weather_data (
    id SERIAL PRIMARY KEY,
    city VARCHAR(255) NOT NULL,
    temperature FLOAT NOT NULL,
    weather_code INT NOT NULL,
    wind_speed FLOAT NOT NULL,
    timestamp TIMESTAMP NOT NULL,
    run_id VARCHAR(255) NOT NULL,
    CONSTRAINT uq_weather_city_run UNIQUE (city, run_id)
);

CREATE TABLE IF NOT EXISTS raw_weather_archive (
    id SERIAL PRIMARY KEY,
    run_id VARCHAR(255) NOT NULL,
    city VARCHAR(255) NOT NULL,
    raw_payload JSONB NOT NULL,
    execution_date TIMESTAMP NOT NULL,
    archived_at TIMESTAMP DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_raw_archive_run_id ON raw_weather_archive (run_id);
CREATE INDEX IF NOT EXISTS idx_raw_archive_city   ON raw_weather_archive (city);

CREATE TABLE IF NOT EXISTS ingestion_log (
    id SERIAL PRIMARY KEY,
    run_id VARCHAR(255) NOT NULL,
    execution_date TIMESTAMP NOT NULL,

    records_inserted INT NOT NULL DEFAULT 0,
    status VARCHAR(50) NOT NULL,      
    start_time TIMESTAMP NOT NULL,
    end_time TIMESTAMP NOT NULL,
    error_message TEXT,

    CONSTRAINT uq_ingestion_run_id UNIQUE (run_id)
);
