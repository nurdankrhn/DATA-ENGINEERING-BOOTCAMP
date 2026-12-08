-- Task 7: Analytical queries after the SCD Type 2 demonstration.
-- PostgreSQL 16; read-only queries against the dimensional model.
SET TIME ZONE 'Europe/Istanbul';

-- Q1. Sessions, energy and revenue per network and month.
SELECT s.network_name, d.year, d.month_number,
       SUM(f.session_count) AS sessions,
       SUM(f.energy_kwh) AS energy_kwh,
       COALESCE(SUM(f.total_cost) FILTER (WHERE j.payment_status = 'Paid'), 0) AS revenue
FROM ev_dwh.fact_charging_sessions f
JOIN ev_dwh.dim_station s USING (station_sk)
JOIN ev_dwh.dim_date d USING (date_key)
JOIN ev_dwh.dim_charging_status j USING (status_sk)
GROUP BY s.network_nk, s.network_name, d.year, d.month_number
ORDER BY d.year, d.month_number, s.network_name;

-- Q2. Busiest hours by session start count (Turkey time).
SELECT t.hour_key AS hour_of_day,
       SUM(f.session_count) AS sessions
FROM ev_dwh.fact_charging_sessions f
JOIN ev_dwh.dim_time t USING (hour_key)
GROUP BY t.hour_key
ORDER BY sessions DESC, hour_of_day;

-- Q3. Average charging duration (minutes) and energy by connector type.
SELECT c.connector_type,
       COUNT(*) AS sessions,
       ROUND(AVG(f.duration_seconds) / 60.0, 2) AS avg_duration_minutes,
       ROUND(AVG(f.energy_kwh), 3) AS avg_energy_kwh
FROM ev_dwh.fact_charging_sessions f
JOIN ev_dwh.dim_charger c USING (charger_sk)
GROUP BY c.connector_type
ORDER BY c.connector_type;

-- Q4. Stations ranked by revenue; aggregate across SCD Type 2 versions.
SELECT s.station_nk AS station_id, s.station_name,
       SUM(f.session_count) AS sessions,
       COALESCE(SUM(f.total_cost) FILTER (WHERE j.payment_status = 'Paid'), 0) AS revenue
FROM ev_dwh.fact_charging_sessions f
JOIN ev_dwh.dim_station s USING (station_sk)
JOIN ev_dwh.dim_charging_status j USING (status_sk)
GROUP BY s.station_nk, s.station_name
ORDER BY revenue DESC, station_id;

-- Q5. Weekend versus weekday usage, based on the local session start date.
SELECT CASE WHEN d.is_weekend THEN 'Weekend' ELSE 'Weekday' END AS day_type,
       SUM(f.session_count) AS sessions,
       SUM(f.energy_kwh) AS energy_kwh,
       ROUND(100.0 * SUM(f.session_count) / SUM(SUM(f.session_count)) OVER (), 2) AS session_share_pct
FROM ev_dwh.fact_charging_sessions f
JOIN ev_dwh.dim_date d USING (date_key)
GROUP BY d.is_weekend
ORDER BY d.is_weekend;

-- Q6. Failed payments divided by all payment records per method.
SELECT j.payment_method,
       COUNT(*) AS total_payments,
       COUNT(*) FILTER (WHERE j.payment_status = 'Failed') AS failed_payments,
       ROUND(100.0 * COUNT(*) FILTER (WHERE j.payment_status = 'Failed')
             / NULLIF(COUNT(*), 0), 2) AS failure_rate_pct
FROM ev_dwh.fact_charging_sessions f
JOIN ev_dwh.dim_charging_status j USING (status_sk)
GROUP BY j.payment_method
ORDER BY failure_rate_pct DESC, j.payment_method;
