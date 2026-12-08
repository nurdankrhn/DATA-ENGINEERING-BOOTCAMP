-- Diagram-only input. Import as PostgreSQL in drawDB.
-- Use ev_oltp_ddl.sql, NOT this file, to create the actual database.
CREATE TABLE networks (
    network_id INTEGER PRIMARY KEY,
    name TEXT NOT NULL,
    website TEXT NOT NULL
);
CREATE TABLE stations (
    station_id INTEGER PRIMARY KEY,
    network_id INTEGER NOT NULL REFERENCES networks(network_id),
    name TEXT NOT NULL,
    address_line TEXT NOT NULL,
    city TEXT NOT NULL,
    country TEXT NOT NULL,
    latitude NUMERIC(9,6) NOT NULL,
    longitude NUMERIC(9,6) NOT NULL,
    opening_hours TEXT NOT NULL,
    price_per_kwh NUMERIC(12,3) NOT NULL,
    phone TEXT
);
CREATE TABLE chargers (
    charger_id INTEGER PRIMARY KEY,
    station_id INTEGER NOT NULL REFERENCES stations(station_id),
    connector_type TEXT NOT NULL,
    max_power_kw NUMERIC(10,2) NOT NULL,
    status TEXT NOT NULL
);
CREATE TABLE users (
    user_id INTEGER PRIMARY KEY,
    full_name TEXT NOT NULL,
    email TEXT NOT NULL UNIQUE,
    phone TEXT NOT NULL,
    password_hash TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL
);
CREATE TABLE vehicles (
    vehicle_id INTEGER PRIMARY KEY,
    user_id INTEGER NOT NULL REFERENCES users(user_id),
    make TEXT NOT NULL,
    model TEXT NOT NULL,
    model_year INTEGER NOT NULL,
    connector_type TEXT NOT NULL,
    battery_kwh NUMERIC(10,3) NOT NULL
);
CREATE TABLE reservations (
    reservation_id INTEGER PRIMARY KEY,
    vehicle_id INTEGER NOT NULL REFERENCES vehicles(vehicle_id),
    charger_id INTEGER NOT NULL REFERENCES chargers(charger_id),
    start_time TIMESTAMPTZ NOT NULL,
    end_time TIMESTAMPTZ NOT NULL,
    status TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL
);
CREATE TABLE charging_sessions (
    session_id INTEGER PRIMARY KEY,
    user_id INTEGER NOT NULL REFERENCES users(user_id),
    vehicle_id INTEGER NOT NULL REFERENCES vehicles(vehicle_id),
    charger_id INTEGER NOT NULL REFERENCES chargers(charger_id),
    reservation_id INTEGER UNIQUE REFERENCES reservations(reservation_id),
    start_time TIMESTAMPTZ NOT NULL,
    end_time TIMESTAMPTZ,
    energy_kwh NUMERIC(12,3) NOT NULL,
    price_per_kwh NUMERIC(12,3) NOT NULL,
    total_cost NUMERIC(14,2),
    status TEXT NOT NULL
);
CREATE TABLE payments (
    payment_id INTEGER PRIMARY KEY,
    session_id INTEGER NOT NULL UNIQUE REFERENCES charging_sessions(session_id),
    method TEXT NOT NULL,
    amount NUMERIC(14,2) NOT NULL,
    status TEXT NOT NULL,
    transaction_reference TEXT,
    paid_at TIMESTAMPTZ
);
CREATE TABLE station_reviews (
    review_id INTEGER PRIMARY KEY,
    user_id INTEGER NOT NULL REFERENCES users(user_id),
    station_id INTEGER NOT NULL REFERENCES stations(station_id),
    rating INTEGER NOT NULL,
    comment TEXT NOT NULL,
    review_date TIMESTAMPTZ NOT NULL,
    UNIQUE (user_id, station_id)
);
CREATE TABLE trips (
    trip_id INTEGER PRIMARY KEY,
    vehicle_id INTEGER NOT NULL REFERENCES vehicles(vehicle_id),
    origin TEXT NOT NULL,
    destination TEXT NOT NULL,
    departure_time TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL
);
CREATE TABLE trip_stops (
    trip_stop_id INTEGER PRIMARY KEY,
    trip_id INTEGER NOT NULL REFERENCES trips(trip_id),
    stop_number INTEGER NOT NULL,
    station_id INTEGER NOT NULL REFERENCES stations(station_id),
    planned_arrival TIMESTAMPTZ NOT NULL,
    UNIQUE (trip_id, stop_number)
);
