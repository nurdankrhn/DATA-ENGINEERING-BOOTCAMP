-- Task 6: execute ONCE, only after verifying the initial DWH load.
-- All times and values follow the assignment; source change and ETL are atomic here.
BEGIN ISOLATION LEVEL REPEATABLE READ;
DO $$
DECLARE new_session_id integer; new_total numeric(14,2);
BEGIN
    IF (SELECT count(*) FROM ev_dwh.fact_charging_sessions) <> 2234
       OR (SELECT count(*) FROM ev.charging_sessions) <> 2234
       OR (SELECT count(*) FROM ev_dwh.dim_station) <> 12
       OR NOT EXISTS (SELECT 1 FROM ev_dwh.dim_station WHERE station_nk=1 AND is_current AND price_per_kwh=9.900) THEN
        RAISE EXCEPTION 'Expected untouched initial state; do not rerun the source demonstration';
    END IF;
    UPDATE ev.stations SET price_per_kwh=11.400
    WHERE station_id=1 AND price_per_kwh=9.900;
    IF NOT FOUND THEN RAISE EXCEPTION 'Original station tariff not found'; END IF;

    INSERT INTO ev.charging_sessions(user_id,vehicle_id,charger_id,reservation_id,
        start_time,end_time,energy_kwh,price_per_kwh,status)
    SELECT 1,1,c.charger_id,NULL,'2026-11-01 10:00:00+03'::timestamptz,
        '2026-11-01 10:30:00+03'::timestamptz,20.000,st.price_per_kwh,'Completed'
    FROM ev.chargers c JOIN ev.stations st USING(station_id)
    WHERE c.charger_id=2 AND st.station_id=1
    RETURNING session_id,total_cost INTO STRICT new_session_id,new_total;

    INSERT INTO ev.payments(session_id,method,amount,status,transaction_reference,paid_at)
    VALUES(new_session_id,'Credit Card',new_total,'Paid','SCD2-DEMO-20261101',
           '2026-11-01 10:30:00+03'::timestamptz);
END;
$$;
-- Change is effective at 09:00, not the new session's 10:00 start or today's date.
CALL ev_dwh.load_warehouse('2026-11-01 09:00:00+03'::timestamptz);
COMMIT;

-- Optional replay test (run separately; do not re-insert the source session):
-- CALL ev_dwh.load_warehouse('2026-11-01 09:00:00+03'::timestamptz);
