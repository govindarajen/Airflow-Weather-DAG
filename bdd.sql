CREATE TABLE weather_data (
    id SERIAL PRIMARY KEY,
    city VARCHAR(255) NOT NULL,
    temperature FLOAT NOT NULL,
    weather_code INT NOT NULL,
    wind_speed FLOAT NOT NULL,
    timestamp TIMESTAMP NOT NULL
);

CREATE TABLE ingestion_log (
    id SERIAL PRIMARY KEY,
    run_id VARCHAR(255) NOT NULL,
    execution_date TIMESTAMP NOT NULL,
    records_inserted INT NOT NULL,
    status VARCHAR(50) NOT NULL,
    start_time TIMESTAMP NOT NULL,
    end_time TIMESTAMP NOT NULL
);
