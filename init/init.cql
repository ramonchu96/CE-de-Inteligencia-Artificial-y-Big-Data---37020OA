CREATE KEYSPACE IF NOT EXISTS smartmanutech
WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

USE smartmanutech;

CREATE TABLE IF NOT EXISTS machine_metrics (
    machine_id text,
    event_date date,
    ts timestamp,
    temperature double,
    vibration double,
    production_speed double,
    energy_consumption double,
    error_code text,
    anomaly_score double,
    is_anomaly boolean,
    PRIMARY KEY ((machine_id, event_date), ts)
) WITH CLUSTERING ORDER BY (ts DESC);

CREATE TABLE IF NOT EXISTS machine_status (
    machine_id text PRIMARY KEY,
    ts timestamp,
    status text,
    anomaly_score double,
    temperature double,
    vibration double,
    production_speed double,
    energy_consumption double,
    error_code text
);
