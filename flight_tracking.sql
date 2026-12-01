




DROP TABLE IF EXISTS flight_data;

CREATE TABLE flight_data (
    id SERIAL PRIMARY KEY,
    icao24 VARCHAR(20),
    callsign VARCHAR(50),
    origin_country VARCHAR(100),
    longitude DOUBLE PRECISION,
    latitude DOUBLE PRECISION,
    altitude DOUBLE PRECISION,
    velocity DOUBLE PRECISION,
    heading DOUBLE PRECISION,
    vertical_rate DOUBLE PRECISION,
    on_ground BOOLEAN,
    observed_at TIMESTAMP
);

SELECT * FROM flight_data;

CREATE TABLE IF NOT EXISTS etl_run_records (
    id SERIAL PRIMARY KEY,
    run_id VARCHAR(255),
    stage VARCHAR(20),
    icao24 VARCHAR(20),
    callsign VARCHAR(50),
    origin_country VARCHAR(100),
    longitude DOUBLE PRECISION,
    latitude DOUBLE PRECISION,
    altitude DOUBLE PRECISION,
    velocity DOUBLE PRECISION,
    heading DOUBLE PRECISION,
    vertical_rate DOUBLE PRECISION,
    on_ground BOOLEAN,
    observed_at TIMESTAMP
);

SELECT
    run_id,
    stage,
    COUNT(*) AS records
FROM etl_run_records
GROUP BY run_id, stage
ORDER BY MAX(id) DESC;

SELECT
    current_database(),
    inet_server_addr(),
    inet_server_port(),
    version();

SHOW config_file;
SHOW hba_file;

SELECT * FROM flight_data;

SELECT
    stage,
    icao24,
    callsign,
    origin_country,
    latitude,
    longitude,
    altitude,
    velocity,
    observed_at
FROM etl_run_records
WHERE run_id = 'manual__2026-09-19T20:30:19.591016+00:00'
ORDER BY stage, id;

















SELECT * FROM flight_data;