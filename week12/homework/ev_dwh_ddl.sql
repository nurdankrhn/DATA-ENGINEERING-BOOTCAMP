-- Task 5: EV charging star schema, PostgreSQL 16.
-- Run once in ev_charging after Task 4. No source tables are modified.
BEGIN;
CREATE SCHEMA IF NOT EXISTS ev_dwh;
CREATE EXTENSION IF NOT EXISTS btree_gist;
SET LOCAL search_path = ev_dwh, public, ev;

-- Calendar and hourly dimensions. Populate in Task 6 (Europe/Istanbul).
CREATE TABLE ev_dwh.dim_date (
    date_key INTEGER PRIMARY KEY, -- YYYYMMDD
    full_date DATE NOT NULL UNIQUE,
    year INTEGER NOT NULL,
    quarter SMALLINT NOT NULL CHECK (quarter BETWEEN 1 AND 4),
    month_number SMALLINT NOT NULL CHECK (month_number BETWEEN 1 AND 12),
    day_of_month SMALLINT NOT NULL CHECK (day_of_month BETWEEN 1 AND 31),
    day_of_week SMALLINT NOT NULL CHECK (day_of_week BETWEEN 1 AND 7), -- ISO
    is_weekend BOOLEAN NOT NULL
);
CREATE TABLE ev_dwh.dim_time (
    hour_key SMALLINT PRIMARY KEY CHECK (hour_key BETWEEN 0 AND 23)
);

-- SCD Type 1 dimensions (upsert by natural key, preserve surrogate keys).
-- No password hashes, phone numbers, or email addresses in the warehouse.
CREATE TABLE ev_dwh.dim_user (
    user_sk INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    user_nk INTEGER NOT NULL UNIQUE,
    registered_at TIMESTAMPTZ NOT NULL
);
CREATE TABLE ev_dwh.dim_vehicle (
    vehicle_sk INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    vehicle_nk INTEGER NOT NULL UNIQUE,
    make TEXT NOT NULL,
    model TEXT NOT NULL,
    model_year INTEGER NOT NULL,
    connector_type TEXT NOT NULL CHECK (connector_type IN ('CCS','CHAdeMO','Type 2','NACS')),
    battery_kwh NUMERIC(10,3) NOT NULL CHECK (battery_kwh > 0)
);
CREATE TABLE ev_dwh.dim_charger (
    charger_sk INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    charger_nk INTEGER NOT NULL UNIQUE,
    connector_type TEXT NOT NULL CHECK (connector_type IN ('CCS','CHAdeMO','Type 2','NACS')),
    max_power_kw NUMERIC(10,2) NOT NULL CHECK (max_power_kw > 0)
);

-- SCD Type 2: station and its network are denormalized into one dimension.
-- Each version covers [valid_from, valid_to); infinity marks the open version.
CREATE TABLE ev_dwh.dim_station (
    station_sk INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    station_nk INTEGER NOT NULL,
    station_name TEXT NOT NULL,
    network_nk INTEGER NOT NULL,
    network_name TEXT NOT NULL,
    address_line TEXT NOT NULL,
    city TEXT NOT NULL,
    country TEXT NOT NULL,
    latitude NUMERIC(9,6) NOT NULL CHECK (latitude BETWEEN -90 AND 90),
    longitude NUMERIC(9,6) NOT NULL CHECK (longitude BETWEEN -180 AND 180),
    opening_hours TEXT NOT NULL,
    price_per_kwh NUMERIC(12,3) NOT NULL CHECK (price_per_kwh >= 0),
    valid_from TIMESTAMPTZ NOT NULL,
    valid_to TIMESTAMPTZ NOT NULL DEFAULT 'infinity'::timestamptz,
    is_current BOOLEAN NOT NULL DEFAULT TRUE,
    UNIQUE (station_nk, valid_from),
    CHECK (valid_from < valid_to),
    CHECK (is_current = (valid_to = 'infinity'::timestamptz)),
    CONSTRAINT station_versions_no_overlap EXCLUDE USING gist (
        station_nk WITH =,
        tstzrange(valid_from, valid_to, '[)') WITH &&
    )
);
CREATE UNIQUE INDEX dim_station_one_current
    ON ev_dwh.dim_station (station_nk) WHERE is_current;

-- Junk dimension: small combinations of session/payment categorical attributes.
CREATE TABLE ev_dwh.dim_charging_status (
    status_sk INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    session_status TEXT NOT NULL CHECK (session_status IN ('In Progress','Completed','Interrupted')),
    payment_method TEXT NOT NULL CHECK (payment_method IN ('Credit Card','Debit Card','Mobile Wallet')),
    payment_status TEXT NOT NULL CHECK (payment_status IN ('Pending','Paid','Failed','Refunded')),
    UNIQUE (session_status, payment_method, payment_status)
);

-- Transaction fact: exactly one row per source charging session.
CREATE TABLE ev_dwh.fact_charging_sessions (
    charging_session_sk BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    session_id INTEGER NOT NULL UNIQUE, -- source ID / degenerate dimension
    date_key INTEGER NOT NULL REFERENCES ev_dwh.dim_date(date_key),
    hour_key SMALLINT NOT NULL REFERENCES ev_dwh.dim_time(hour_key),
    user_sk INTEGER NOT NULL REFERENCES ev_dwh.dim_user(user_sk),
    vehicle_sk INTEGER NOT NULL REFERENCES ev_dwh.dim_vehicle(vehicle_sk),
    charger_sk INTEGER NOT NULL REFERENCES ev_dwh.dim_charger(charger_sk),
    station_sk INTEGER NOT NULL REFERENCES ev_dwh.dim_station(station_sk),
    status_sk INTEGER NOT NULL REFERENCES ev_dwh.dim_charging_status(status_sk),
    start_time TIMESTAMPTZ NOT NULL,
    end_time TIMESTAMPTZ,
    energy_kwh NUMERIC(12,3) NOT NULL CHECK (energy_kwh >= 0),
    price_per_kwh NUMERIC(12,3) NOT NULL CHECK (price_per_kwh >= 0),
    total_cost NUMERIC(14,2) NOT NULL CHECK (total_cost = ROUND(energy_kwh * price_per_kwh, 2)),
    payment_amount NUMERIC(14,2) NOT NULL CHECK (payment_amount >= 0),
    duration_seconds NUMERIC(14,3) GENERATED ALWAYS AS
        (EXTRACT(EPOCH FROM (end_time - start_time))) STORED,
    session_count SMALLINT NOT NULL DEFAULT 1 CHECK (session_count = 1),
    CHECK (end_time IS NULL OR end_time > start_time)
);
CREATE INDEX ON ev_dwh.fact_charging_sessions (date_key);
CREATE INDEX ON ev_dwh.fact_charging_sessions (hour_key);
CREATE INDEX ON ev_dwh.fact_charging_sessions (user_sk);
CREATE INDEX ON ev_dwh.fact_charging_sessions (vehicle_sk);
CREATE INDEX ON ev_dwh.fact_charging_sessions (charger_sk);
CREATE INDEX ON ev_dwh.fact_charging_sessions (station_sk);
CREATE INDEX ON ev_dwh.fact_charging_sessions (status_sk);
COMMIT;
