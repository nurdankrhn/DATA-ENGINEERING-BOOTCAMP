-- Task 4: run after the initial load, before the Task 6 tariff change.
SET TIME ZONE 'Europe/Istanbul';

-- 1. Counts: all differences should be zero.
WITH counts AS (
    SELECT 'networks' AS table_name, 3 AS expected, count(*) AS actual FROM ev.networks
    UNION ALL
    SELECT 'stations' AS table_name, 12 AS expected, count(*) AS actual FROM ev.stations
    UNION ALL
    SELECT 'chargers' AS table_name, 36 AS expected, count(*) AS actual FROM ev.chargers
    UNION ALL
    SELECT 'users' AS table_name, 30 AS expected, count(*) AS actual FROM ev.users
    UNION ALL
    SELECT 'vehicles' AS table_name, 40 AS expected, count(*) AS actual FROM ev.vehicles
    UNION ALL
    SELECT 'reservations' AS table_name, 698 AS expected, count(*) AS actual FROM ev.reservations
    UNION ALL
    SELECT 'charging_sessions' AS table_name, 2234 AS expected, count(*) AS actual FROM ev.charging_sessions
    UNION ALL
    SELECT 'payments' AS table_name, 2234 AS expected, count(*) AS actual FROM ev.payments
    UNION ALL
    SELECT 'station_reviews' AS table_name, 140 AS expected, count(*) AS actual FROM ev.station_reviews
    UNION ALL
    SELECT 'trips' AS table_name, 20 AS expected, count(*) AS actual FROM ev.trips
    UNION ALL
    SELECT 'trip_stops' AS table_name, 41 AS expected, count(*) AS actual FROM ev.trip_stops
)
SELECT table_name, expected, actual, actual - expected AS difference
FROM counts
UNION ALL SELECT 'TOTAL', sum(expected), sum(actual), sum(actual - expected) FROM counts;

-- 2. Reconciliation: expected 2234 | 65728.992 | 638720.35 | 600354.03.
SELECT count(*) AS sessions, sum(energy_kwh) AS energy_kwh,
       sum(total_cost) AS total_cost,
       (SELECT sum(amount) FROM ev.payments WHERE status = 'Paid') AS paid_total
FROM ev.charging_sessions;

-- 3. Business-rule checks: all branches combined must return zero problem rows.
SELECT 'session_charger_overlap' AS rule, a.session_id::text AS problem_id
FROM ev.charging_sessions a JOIN ev.charging_sessions b
 ON a.session_id < b.session_id AND a.charger_id = b.charger_id
 AND tstzrange(a.start_time, a.end_time, '[)') && tstzrange(b.start_time, b.end_time, '[)')
UNION ALL
SELECT 'session_vehicle_overlap' AS rule, a.session_id::text AS problem_id
FROM ev.charging_sessions a JOIN ev.charging_sessions b
 ON a.session_id < b.session_id AND a.vehicle_id = b.vehicle_id
 AND tstzrange(a.start_time, a.end_time, '[)') && tstzrange(b.start_time, b.end_time, '[)')
UNION ALL
SELECT 'reservation_overlap' AS rule, a.reservation_id::text AS problem_id
FROM ev.reservations a JOIN ev.reservations b
 ON a.reservation_id < b.reservation_id AND a.charger_id = b.charger_id
 AND tstzrange(a.start_time, a.end_time, '[)') && tstzrange(b.start_time, b.end_time, '[)')
 WHERE a.status IN ('Confirmed','Completed') AND b.status IN ('Confirmed','Completed')
UNION ALL
SELECT 'session_connector_mismatch' AS rule, s.session_id::text AS problem_id
FROM ev.charging_sessions s JOIN ev.vehicles v USING (vehicle_id)
 JOIN ev.chargers c USING (charger_id)
 WHERE v.connector_type <> c.connector_type
UNION ALL
SELECT 'session_duration' AS rule, session_id::text AS problem_id
FROM ev.charging_sessions
 WHERE end_time <= start_time OR (end_time IS NULL AND status <> 'In Progress')
UNION ALL
SELECT 'reservation_duration' AS rule, reservation_id::text AS problem_id
FROM ev.reservations WHERE end_time <= start_time
UNION ALL
SELECT 'cost_mismatch' AS rule, session_id::text AS problem_id
FROM ev.charging_sessions
 WHERE total_cost IS DISTINCT FROM round(energy_kwh * price_per_kwh, 2)
UNION ALL
SELECT 'payment_count' AS rule, s.session_id::text AS problem_id
FROM ev.charging_sessions s LEFT JOIN ev.payments p USING (session_id)
 GROUP BY s.session_id HAVING count(p.payment_id) <> 1
UNION ALL
SELECT 'reservation_reused' AS rule, reservation_id::text AS problem_id
FROM ev.charging_sessions WHERE reservation_id IS NOT NULL
 GROUP BY reservation_id HAVING count(*) > 1
UNION ALL
SELECT 'reservation_link_mismatch' AS rule, s.session_id::text AS problem_id
FROM ev.charging_sessions s JOIN ev.reservations r USING (reservation_id)
 JOIN ev.vehicles v ON v.vehicle_id = r.vehicle_id
 WHERE s.vehicle_id <> r.vehicle_id OR s.charger_id <> r.charger_id OR s.user_id <> v.user_id
UNION ALL
SELECT 'duplicate_email' AS rule, min(user_id)::text AS problem_id
FROM ev.users GROUP BY email HAVING count(*) > 1
UNION ALL
SELECT 'rating_range' AS rule, review_id::text AS problem_id
FROM ev.station_reviews WHERE rating NOT BETWEEN 1 AND 5
UNION ALL
SELECT 'duplicate_review' AS rule, min(review_id)::text AS problem_id
FROM ev.station_reviews GROUP BY user_id, station_id HAVING count(*) > 1
UNION ALL
SELECT 'invalid_trip_stop' AS rule, trip_stop_id::text AS problem_id
FROM ev.trip_stops WHERE stop_number <= 0
UNION ALL
SELECT 'duplicate_trip_stop' AS rule, min(trip_stop_id)::text AS problem_id
FROM ev.trip_stops GROUP BY trip_id, stop_number HAVING count(*) > 1
UNION ALL
SELECT 'invalid_charger' AS rule, charger_id::text AS problem_id
FROM ev.chargers WHERE connector_type NOT IN ('CCS','CHAdeMO','Type 2','NACS')
 OR status NOT IN ('Available','Occupied','Out of Service') OR max_power_kw <= 0
UNION ALL
SELECT 'invalid_vehicle' AS rule, vehicle_id::text AS problem_id
FROM ev.vehicles WHERE connector_type NOT IN ('CCS','CHAdeMO','Type 2','NACS') OR battery_kwh <= 0
UNION ALL
SELECT 'invalid_reservation_status' AS rule, reservation_id::text AS problem_id
FROM ev.reservations WHERE status NOT IN ('Confirmed','Completed','Cancelled','No Show')
UNION ALL
SELECT 'invalid_session_status_or_measure' AS rule, session_id::text AS problem_id
FROM ev.charging_sessions WHERE status NOT IN ('In Progress','Completed','Interrupted')
 OR energy_kwh < 0 OR price_per_kwh < 0
UNION ALL
SELECT 'invalid_payment_status_or_method' AS rule, payment_id::text AS problem_id
FROM ev.payments WHERE status NOT IN ('Pending','Paid','Failed','Refunded')
 OR method NOT IN ('Credit Card','Debit Card','Mobile Wallet') OR amount < 0
UNION ALL
SELECT 'invalid_station_price_or_coordinates' AS rule, station_id::text AS problem_id
FROM ev.stations WHERE price_per_kwh < 0 OR latitude NOT BETWEEN -90 AND 90
 OR longitude NOT BETWEEN -180 AND 180;

-- 4. Initial snapshot only: all original sessions have the current exported tariff.
-- After Task 6, old sessions SHOULD differ from the current station price.
-- This is a snapshot consistency check, not a general historical tariff proof.
SELECT s.session_id, s.price_per_kwh AS billed_price, st.price_per_kwh AS exported_price
FROM ev.charging_sessions s JOIN ev.chargers c USING (charger_id)
JOIN ev.stations st USING (station_id)
WHERE s.price_per_kwh IS DISTINCT FROM st.price_per_kwh;

-- 5. FK integrity: every enforced FK must be validated.
SELECT conrelid::regclass AS table_name, conname
FROM pg_constraint
WHERE contype = 'f' AND connamespace = 'ev'::regnamespace AND NOT convalidated;

-- 6. Identity sequence positions (no nextval calls).
SELECT sequencename, last_value
FROM pg_sequences WHERE schemaname = 'ev' ORDER BY sequencename;
