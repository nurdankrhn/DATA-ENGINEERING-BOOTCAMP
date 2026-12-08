-- Task 6: install a reusable snapshot-based ETL procedure, then run the initial load.
-- Execute once before the demonstration. Subsequent loads use CALL with the actual
-- business-effective timestamp of the source change, not the ETL execution time.
CREATE OR REPLACE PROCEDURE ev_dwh.load_warehouse(p_effective_at timestamptz)
LANGUAGE plpgsql AS $$
BEGIN
    IF p_effective_at IS NULL THEN
        RAISE EXCEPTION 'A business-effective timestamp is required';
    END IF;
    -- Calendar: include every day between the earliest and latest session in Turkey.
    INSERT INTO ev_dwh.dim_date (date_key, full_date, year, quarter, month_number,
                                 day_of_month, day_of_week, is_weekend)
    SELECT to_char(d, 'YYYYMMDD')::integer, d, extract(year FROM d),
           extract(quarter FROM d), extract(month FROM d), extract(day FROM d),
           extract(isodow FROM d), extract(isodow FROM d) IN (6,7)
    FROM (
        SELECT min((start_time AT TIME ZONE 'Europe/Istanbul')::date) AS lo,
               max((start_time AT TIME ZONE 'Europe/Istanbul')::date) AS hi
        FROM ev.charging_sessions
    ) b CROSS JOIN LATERAL generate_series(0, b.hi-b.lo) g(i)
    CROSS JOIN LATERAL (SELECT b.lo + g.i AS d) dates
    ON CONFLICT (date_key) DO NOTHING;

    INSERT INTO ev_dwh.dim_time(hour_key)
    SELECT h FROM generate_series(0,23) g(h)
    ON CONFLICT (hour_key) DO NOTHING;

    -- Type 1: update attributes in place, preserving the existing surrogate key.
    INSERT INTO ev_dwh.dim_user(user_nk, registered_at)
    SELECT user_id, created_at FROM ev.users
    ON CONFLICT (user_nk) DO UPDATE SET registered_at = EXCLUDED.registered_at;

    INSERT INTO ev_dwh.dim_vehicle(vehicle_nk, make, model, model_year, connector_type, battery_kwh)
    SELECT vehicle_id, make, model, model_year, connector_type, battery_kwh FROM ev.vehicles
    ON CONFLICT (vehicle_nk) DO UPDATE SET make=EXCLUDED.make, model=EXCLUDED.model,
        model_year=EXCLUDED.model_year, connector_type=EXCLUDED.connector_type,
        battery_kwh=EXCLUDED.battery_kwh;

    INSERT INTO ev_dwh.dim_charger(charger_nk, connector_type, max_power_kw)
    SELECT charger_id, connector_type, max_power_kw FROM ev.chargers
    ON CONFLICT (charger_nk) DO UPDATE SET connector_type=EXCLUDED.connector_type,
        max_power_kw=EXCLUDED.max_power_kw;

    INSERT INTO ev_dwh.dim_charging_status(session_status, payment_method, payment_status)
    SELECT DISTINCT s.status, p.method, p.status
    FROM ev.charging_sessions s JOIN ev.payments p USING (session_id)
    ON CONFLICT (session_status, payment_method, payment_status) DO NOTHING;

    -- SCD2: one source snapshot for this load. Compare all tracked attributes.
    CREATE TEMP TABLE etl_station_snapshot ON COMMIT DROP AS
    SELECT s.station_id AS station_nk, s.name AS station_name,
           n.network_id AS network_nk, n.name AS network_name,
           s.address_line, s.city, s.country, s.latitude, s.longitude,
           s.opening_hours, s.price_per_kwh
    FROM ev.stations s JOIN ev.networks n USING(network_id);

    -- Close only changed current versions. An invalid effective timestamp violates
    -- valid_from < valid_to, rolling back the entire call rather than corrupting history.
    UPDATE ev_dwh.dim_station d
    SET valid_to=p_effective_at, is_current=false
    FROM etl_station_snapshot s
    WHERE d.station_nk=s.station_nk AND d.is_current
      AND ROW(d.station_name,d.network_nk,d.network_name,d.address_line,d.city,
              d.country,d.latitude,d.longitude,d.opening_hours,d.price_per_kwh)
          IS DISTINCT FROM
          ROW(s.station_name,s.network_nk,s.network_name,s.address_line,s.city,
              s.country,s.latitude,s.longitude,s.opening_hours,s.price_per_kwh);

    -- Insert new business keys and new versions for the keys just closed.
    INSERT INTO ev_dwh.dim_station(station_nk, station_name, network_nk, network_name,
        address_line, city, country, latitude, longitude, opening_hours, price_per_kwh,
        valid_from, valid_to, is_current)
    SELECT s.station_nk,s.station_name,s.network_nk,s.network_name,
           s.address_line,s.city,s.country,s.latitude,s.longitude,s.opening_hours,
           s.price_per_kwh,p_effective_at,'infinity'::timestamptz,true
    FROM etl_station_snapshot s
    WHERE NOT EXISTS (SELECT 1 FROM ev_dwh.dim_station d
                      WHERE d.station_nk=s.station_nk AND d.is_current);

    -- Resolve every surrogate key. In particular, look up the historical station
    -- version at session START, never just the current dimension row.
    CREATE TEMP TABLE etl_fact_source ON COMMIT DROP AS
    SELECT s.session_id, dd.date_key, dt.hour_key, du.user_sk, dv.vehicle_sk,
           dc.charger_sk, ds.station_sk, j.status_sk, s.start_time, s.end_time,
           s.energy_kwh, s.price_per_kwh, s.total_cost, p.amount AS payment_amount,
           ds.price_per_kwh AS station_version_price
    FROM ev.charging_sessions s
    JOIN ev.payments p USING(session_id)
    JOIN ev.chargers c ON c.charger_id=s.charger_id
    JOIN ev_dwh.dim_date dd ON dd.full_date=(s.start_time AT TIME ZONE 'Europe/Istanbul')::date
    JOIN ev_dwh.dim_time dt ON dt.hour_key=extract(hour FROM s.start_time AT TIME ZONE 'Europe/Istanbul')
    JOIN ev_dwh.dim_user du ON du.user_nk=s.user_id
    JOIN ev_dwh.dim_vehicle dv ON dv.vehicle_nk=s.vehicle_id
    JOIN ev_dwh.dim_charger dc ON dc.charger_nk=s.charger_id
    JOIN ev_dwh.dim_station ds ON ds.station_nk=c.station_id
         AND s.start_time>=ds.valid_from AND s.start_time<ds.valid_to
    JOIN ev_dwh.dim_charging_status j ON j.session_status=s.status
         AND j.payment_method=p.method AND j.payment_status=p.status;

    IF (SELECT count(*) FROM etl_fact_source) <> (SELECT count(*) FROM ev.charging_sessions)
       OR (SELECT count(DISTINCT session_id) FROM etl_fact_source) <> (SELECT count(*) FROM ev.charging_sessions)
       OR EXISTS (SELECT 1 FROM etl_fact_source WHERE price_per_kwh IS DISTINCT FROM station_version_price) THEN
        RAISE EXCEPTION 'Fact lookup failed: missing/duplicate dimension mapping or historical tariff mismatch';
    END IF;

    -- Re-read the source snapshot and upsert by session_id. No duplicate facts on replay.
    -- This deliberately does not implement CDC, source deletes or a watermark.
    INSERT INTO ev_dwh.fact_charging_sessions AS f (session_id,date_key,hour_key,user_sk,
        vehicle_sk,charger_sk,station_sk,status_sk,start_time,end_time,energy_kwh,
        price_per_kwh,total_cost,payment_amount)
    SELECT session_id,date_key,hour_key,user_sk,vehicle_sk,charger_sk,station_sk,status_sk,
           start_time,end_time,energy_kwh,price_per_kwh,total_cost,payment_amount
    FROM etl_fact_source
    ON CONFLICT (session_id) DO UPDATE SET
        date_key=EXCLUDED.date_key,hour_key=EXCLUDED.hour_key,user_sk=EXCLUDED.user_sk,
        vehicle_sk=EXCLUDED.vehicle_sk,charger_sk=EXCLUDED.charger_sk,station_sk=EXCLUDED.station_sk,
        status_sk=EXCLUDED.status_sk,start_time=EXCLUDED.start_time,end_time=EXCLUDED.end_time,
        energy_kwh=EXCLUDED.energy_kwh,price_per_kwh=EXCLUDED.price_per_kwh,
        total_cost=EXCLUDED.total_cost,payment_amount=EXCLUDED.payment_amount
    WHERE ROW(f.date_key,f.hour_key,f.user_sk,f.vehicle_sk,f.charger_sk,f.station_sk,f.status_sk,
              f.start_time,f.end_time,f.energy_kwh,f.price_per_kwh,f.total_cost,f.payment_amount)
          IS DISTINCT FROM ROW(EXCLUDED.date_key,EXCLUDED.hour_key,EXCLUDED.user_sk,
              EXCLUDED.vehicle_sk,EXCLUDED.charger_sk,EXCLUDED.station_sk,EXCLUDED.status_sk,
              EXCLUDED.start_time,EXCLUDED.end_time,EXCLUDED.energy_kwh,EXCLUDED.price_per_kwh,
              EXCLUDED.total_cost,EXCLUDED.payment_amount);

    IF (SELECT count(*) FROM ev_dwh.fact_charging_sessions) <> (SELECT count(*) FROM ev.charging_sessions) THEN
        RAISE EXCEPTION 'Source and warehouse row counts differ (source deletes are not supported)';
    END IF;
    DROP TABLE etl_fact_source;
    DROP TABLE etl_station_snapshot;
END;
$$;

-- Initial load: known source coverage starts on 1 August, not the actual load date.
-- Execute before changing the source tariff.
BEGIN ISOLATION LEVEL REPEATABLE READ;
CALL ev_dwh.load_warehouse('2026-08-01 00:00:00+03'::timestamptz);
COMMIT;
