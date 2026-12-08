-- Task 4: Initial CSV load into existing ev schema (PostgreSQL 16).
-- Run once against empty OLTP tables. All source files are mounted at /data.
BEGIN;
SET LOCAL TIME ZONE 'Europe/Istanbul';

-- Safety: do not append to previously loaded tables.
DO $$
DECLARE t text; has_rows boolean;
BEGIN
    IF current_database() <> 'ev_charging' THEN RAISE EXCEPTION 'Connect to ev_charging'; END IF;
    FOREACH t IN ARRAY ARRAY['networks', 'stations', 'chargers', 'users', 'vehicles', 'reservations', 'charging_sessions', 'payments', 'station_reviews', 'trips', 'trip_stops'] LOOP
        EXECUTE format('SELECT EXISTS (SELECT 1 FROM ev.%I)', t) INTO has_rows;
        IF has_rows THEN RAISE EXCEPTION 'ev.% already contains data; stop to avoid duplicate loading', t; END IF;
    END LOOP;
END $$;

COPY ev.networks (network_id, name, website)
FROM '/data/networks.csv' WITH (FORMAT csv, HEADER true, NULL '');

COPY ev.stations (station_id, network_id, name, address_line, city, country, latitude, longitude, opening_hours, price_per_kwh, phone)
FROM '/data/stations.csv' WITH (FORMAT csv, HEADER true, NULL '');

COPY ev.chargers (charger_id, station_id, connector_type, max_power_kw, status)
FROM '/data/chargers.csv' WITH (FORMAT csv, HEADER true, NULL '');

COPY ev.users (user_id, full_name, email, phone, password_hash, created_at)
FROM '/data/users.csv' WITH (FORMAT csv, HEADER true, NULL '');

COPY ev.vehicles (vehicle_id, user_id, make, model, model_year, connector_type, battery_kwh)
FROM '/data/vehicles.csv' WITH (FORMAT csv, HEADER true, NULL '');

-- reservations: stage original CSV before projection into the target.
CREATE TEMP TABLE stg_reservations ON COMMIT DROP AS
SELECT * FROM ev.reservations WITH NO DATA;
ALTER TABLE stg_reservations ADD COLUMN user_id INTEGER;
COPY stg_reservations (reservation_id, user_id, vehicle_id, charger_id, start_time, end_time, status, created_at)
FROM '/data/reservations.csv' WITH (FORMAT csv, HEADER true, NULL '');
DO $$ BEGIN
    IF EXISTS (SELECT 1 FROM stg_reservations s LEFT JOIN ev.vehicles v USING (vehicle_id)
               WHERE v.user_id IS DISTINCT FROM s.user_id OR v.vehicle_id IS NULL) THEN
        RAISE EXCEPTION 'Source reservations: vehicle owner mismatch';
    END IF;
END $$;
INSERT INTO ev.reservations (reservation_id, vehicle_id, charger_id, start_time, end_time, status, created_at)
SELECT reservation_id, vehicle_id, charger_id, start_time, end_time, status, created_at FROM stg_reservations;

-- charging_sessions: stage original CSV before projection into the target.
CREATE TEMP TABLE stg_charging_sessions ON COMMIT DROP AS
SELECT * FROM ev.charging_sessions WITH NO DATA;
COPY stg_charging_sessions (session_id, user_id, vehicle_id, charger_id, reservation_id, start_time, end_time, energy_kwh, price_per_kwh, total_cost, status)
FROM '/data/charging_sessions.csv' WITH (FORMAT csv, HEADER true, NULL '');
DO $$ BEGIN
    IF EXISTS (SELECT 1 FROM stg_charging_sessions
               WHERE total_cost IS DISTINCT FROM round(energy_kwh * price_per_kwh, 2)) THEN
        RAISE EXCEPTION 'Source session cost mismatch';
    END IF;
END $$;
INSERT INTO ev.charging_sessions (session_id, user_id, vehicle_id, charger_id, reservation_id, start_time, end_time, energy_kwh, price_per_kwh, status)
SELECT session_id, user_id, vehicle_id, charger_id, reservation_id, start_time, end_time, energy_kwh, price_per_kwh, status FROM stg_charging_sessions;

COPY ev.payments (payment_id, session_id, method, amount, status, transaction_reference, paid_at)
FROM '/data/payments.csv' WITH (FORMAT csv, HEADER true, NULL '');

COPY ev.station_reviews (review_id, user_id, station_id, rating, comment, review_date)
FROM '/data/station_reviews.csv' WITH (FORMAT csv, HEADER true, NULL '');

-- trips: stage original CSV before projection into the target.
CREATE TEMP TABLE stg_trips ON COMMIT DROP AS
SELECT * FROM ev.trips WITH NO DATA;
ALTER TABLE stg_trips ADD COLUMN user_id INTEGER;
COPY stg_trips (trip_id, user_id, vehicle_id, origin, destination, departure_time, created_at)
FROM '/data/trips.csv' WITH (FORMAT csv, HEADER true, NULL '');
DO $$ BEGIN
    IF EXISTS (SELECT 1 FROM stg_trips s LEFT JOIN ev.vehicles v USING (vehicle_id)
               WHERE v.user_id IS DISTINCT FROM s.user_id OR v.vehicle_id IS NULL) THEN
        RAISE EXCEPTION 'Source trips: vehicle owner mismatch';
    END IF;
END $$;
INSERT INTO ev.trips (trip_id, vehicle_id, origin, destination, departure_time, created_at)
SELECT trip_id, vehicle_id, origin, destination, departure_time, created_at FROM stg_trips;

COPY ev.trip_stops (trip_id, stop_number, station_id, planned_arrival)
FROM '/data/trip_stops.csv' WITH (FORMAT csv, HEADER true, NULL '');

-- Validate deferred one-payment-per-session constraints after both tables are loaded.
SET CONSTRAINTS ALL IMMEDIATE;

-- Compare loaded values with staged source costs.
DO $$ BEGIN
    IF EXISTS (SELECT 1 FROM stg_charging_sessions s LEFT JOIN ev.charging_sessions t USING (session_id)
               WHERE t.total_cost IS DISTINCT FROM s.total_cost) THEN
        RAISE EXCEPTION 'Loaded session costs differ from CSV';
    END IF;
END $$;

-- Verify every row count and the expected initial totals before commit.
DO $$
DECLARE r record; actual bigint;
BEGIN
    FOR r IN SELECT * FROM (VALUES
        ('networks', 3),
        ('stations', 12),
        ('chargers', 36),
        ('users', 30),
        ('vehicles', 40),
        ('reservations', 698),
        ('charging_sessions', 2234),
        ('payments', 2234),
        ('station_reviews', 140),
        ('trips', 20),
        ('trip_stops', 41)
    ) AS expected(table_name, row_count) LOOP
        EXECUTE format('SELECT count(*) FROM ev.%I', r.table_name) INTO actual;
        IF actual <> r.row_count THEN RAISE EXCEPTION 'Row count mismatch: % expected %, got %', r.table_name, r.row_count, actual; END IF;
    END LOOP;
    IF (SELECT sum(energy_kwh) FROM ev.charging_sessions) IS DISTINCT FROM 65728.992
       OR (SELECT sum(total_cost) FROM ev.charging_sessions) IS DISTINCT FROM 638720.35
       OR (SELECT sum(amount) FROM ev.payments WHERE status = 'Paid') IS DISTINCT FROM 600354.03 THEN
        RAISE EXCEPTION 'Initial totals mismatch';
    END IF;
END $$;

-- Explicit IDs do not advance identity sequences. Set each sequence to its highest ID.
SELECT setval(pg_get_serial_sequence('ev.networks', 'network_id'), max(network_id), true) FROM ev.networks;
SELECT setval(pg_get_serial_sequence('ev.stations', 'station_id'), max(station_id), true) FROM ev.stations;
SELECT setval(pg_get_serial_sequence('ev.chargers', 'charger_id'), max(charger_id), true) FROM ev.chargers;
SELECT setval(pg_get_serial_sequence('ev.users', 'user_id'), max(user_id), true) FROM ev.users;
SELECT setval(pg_get_serial_sequence('ev.vehicles', 'vehicle_id'), max(vehicle_id), true) FROM ev.vehicles;
SELECT setval(pg_get_serial_sequence('ev.reservations', 'reservation_id'), max(reservation_id), true) FROM ev.reservations;
SELECT setval(pg_get_serial_sequence('ev.charging_sessions', 'session_id'), max(session_id), true) FROM ev.charging_sessions;
SELECT setval(pg_get_serial_sequence('ev.payments', 'payment_id'), max(payment_id), true) FROM ev.payments;
SELECT setval(pg_get_serial_sequence('ev.station_reviews', 'review_id'), max(review_id), true) FROM ev.station_reviews;
SELECT setval(pg_get_serial_sequence('ev.trips', 'trip_id'), max(trip_id), true) FROM ev.trips;
SELECT setval(pg_get_serial_sequence('ev.trip_stops', 'trip_stop_id'), max(trip_stop_id), true) FROM ev.trip_stops;

COMMIT;
