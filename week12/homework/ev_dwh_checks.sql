-- Task 6 checks: run after initial load AND after incremental load.
SET TIME ZONE 'Europe/Istanbul';

-- 1. Dimension and fact counts.
SELECT 'dim_date' AS table_name,count(*) AS row_count FROM ev_dwh.dim_date
UNION ALL SELECT 'dim_time',count(*) FROM ev_dwh.dim_time
UNION ALL SELECT 'dim_user',count(*) FROM ev_dwh.dim_user
UNION ALL SELECT 'dim_vehicle',count(*) FROM ev_dwh.dim_vehicle
UNION ALL SELECT 'dim_charger',count(*) FROM ev_dwh.dim_charger
UNION ALL SELECT 'dim_station',count(*) FROM ev_dwh.dim_station
UNION ALL SELECT 'dim_charging_status',count(*) FROM ev_dwh.dim_charging_status
UNION ALL SELECT 'fact_charging_sessions',count(*) FROM ev_dwh.fact_charging_sessions;

-- 2. Reconciliation: all differences should be zero at both phases.
WITH src AS (
    SELECT count(*) AS sessions,sum(s.energy_kwh) AS energy_kwh,sum(s.total_cost) AS total_cost,
           sum(s.total_cost) FILTER (WHERE p.status='Paid') AS revenue,
           sum(p.amount) FILTER (WHERE p.status='Paid') AS paid_total
    FROM ev.charging_sessions s JOIN ev.payments p USING(session_id)
), wh AS (
    SELECT count(*) AS sessions,sum(f.energy_kwh) AS energy_kwh,sum(f.total_cost) AS total_cost,
           sum(f.total_cost) FILTER (WHERE j.payment_status='Paid') AS revenue,
           sum(f.payment_amount) FILTER (WHERE j.payment_status='Paid') AS paid_total
    FROM ev_dwh.fact_charging_sessions f JOIN ev_dwh.dim_charging_status j USING(status_sk)
)
SELECT 'OLTP' AS layer,src.* FROM src
UNION ALL SELECT 'DWH',wh.* FROM wh
UNION ALL SELECT 'Difference',wh.sessions-src.sessions,wh.energy_kwh-src.energy_kwh,
    wh.total_cost-src.total_cost,wh.revenue-src.revenue,wh.paid_total-src.paid_total FROM src CROSS JOIN wh;

-- 3. Historical station versions and attached facts (204 old / 1 new after demo).
SELECT d.station_nk,d.station_sk,d.station_name,d.price_per_kwh,d.valid_from,d.valid_to,
       d.is_current,count(f.session_id) AS session_count
FROM ev_dwh.dim_station d LEFT JOIN ev_dwh.fact_charging_sessions f USING(station_sk)
WHERE d.station_nk=1
GROUP BY d.station_sk
ORDER BY d.valid_from;

-- 4. Invalid historical dimension references: expected zero rows.
SELECT f.session_id,f.start_time,d.station_sk,d.station_nk,d.valid_from,d.valid_to,
       f.price_per_kwh AS billed_price,d.price_per_kwh AS version_price
FROM ev_dwh.fact_charging_sessions f JOIN ev_dwh.dim_station d USING(station_sk)
JOIN ev.charging_sessions s USING(session_id) JOIN ev.chargers c ON c.charger_id=s.charger_id
WHERE f.start_time<d.valid_from OR f.start_time>=d.valid_to
   OR f.price_per_kwh IS DISTINCT FROM d.price_per_kwh OR c.station_id<>d.station_nk;

-- 5. New session details: empty before demo; one row afterwards.
SELECT f.session_id,f.start_time,f.end_time,d.station_sk,d.station_name,
       d.price_per_kwh AS station_version_price,f.energy_kwh,f.total_cost,
       j.payment_method,j.payment_status
FROM ev_dwh.fact_charging_sessions f JOIN ev_dwh.dim_station d USING(station_sk)
JOIN ev_dwh.dim_charging_status j USING(status_sk)
WHERE d.station_nk=1 AND f.start_time='2026-11-01 10:00:00+03'::timestamptz;
