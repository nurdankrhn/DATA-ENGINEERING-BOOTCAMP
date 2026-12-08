# EV Charging App — Data Modeling Solution

## Task 1: Conceptual Model (OLTP)

### Entities

| Entity | Description |
|---|---|
| Network | A charging network operates charging stations shown in the application. |
| Station | A station is a physical charging location belonging to a network. |
| Charger | A charger is a charging unit at a station with a connector type, power rating and current status. |
| User | A user is an application account holder who can register vehicles and use charging services. |
| Vehicle | A vehicle is an electric vehicle registered by a user. |
| Reservation | A reservation books a charger for a user's vehicle during a specified time window. |
| Charging Session | A charging session records a vehicle charging on a charger, initiated by a user. |
| Payment | A payment records the payment associated with a charging session. |
| Station Review | A station review records a user's rating and comment about a station. |
| Trip | A trip represents a journey planned by a user with one of their vehicles. |
| Trip Stop | A trip stop represents an ordered planned charging stop at a station along a trip. |

### Conceptual ER diagram

```mermaid
erDiagram
    NETWORK ||--|{ STATION : operates
    STATION ||--|{ CHARGER : contains
    USER ||--o{ VEHICLE : registers
    USER ||--o{ RESERVATION : makes
    VEHICLE ||--o{ RESERVATION : is_booked_for
    CHARGER ||--o{ RESERVATION : is_reserved_in
    USER ||--o{ CHARGING_SESSION : starts
    VEHICLE ||--o{ CHARGING_SESSION : charges_in
    CHARGER ||--o{ CHARGING_SESSION : serves
    RESERVATION o|--o| CHARGING_SESSION : may_lead_to
    CHARGING_SESSION ||--|| PAYMENT : has
    USER ||--o{ STATION_REVIEW : writes
    STATION ||--o{ STATION_REVIEW : receives
    USER ||--o{ TRIP : plans
    VEHICLE ||--o{ TRIP : is_used_for
    TRIP ||--o{ TRIP_STOP : includes
    STATION ||--o{ TRIP_STOP : is_planned_at
```

### Cardinality and business rules

- Each station belongs to exactly one network at a given time; a network operates one or more stations.
- Each charger belongs to exactly one station; a station contains one or more chargers.
- A user may register zero or more vehicles; each vehicle belongs to exactly one user.
- Each reservation and each charging session is associated with exactly one user, one vehicle and one charger; each of these entities can participate in many reservations or sessions over time.
- A reservation may lead to at most one charging session; a session may have no reservation.
- Each charging session has exactly one payment, and each payment belongs to exactly one session.
- Each review belongs to exactly one user and one station; a user may review a given station only once.
- Each trip belongs to exactly one user and one vehicle; a trip may have multiple ordered stops, each associated with exactly one station.

Modeling assumptions: The conceptual diagram shows current network ownership; historical station attributes will be handled in the dimensional model. A trip is allowed to have zero stops while it is being planned, since no minimum number is specified. A network and a station are modeled with at least one station and charger, respectively, following the business requirements. Connector compatibility, vehicle ownership, non-overlapping time windows and price-at-session-start rules will be addressed in the logical/physical models; cardinalities alone do not enforce them.

## Task 2: Logical Model (OLTP)

### 2.1 Source profiling and modeling scope

All 11 CSV files were inspected using Python's CSV reader. The export contains 5,488 records. There are 1,584 sessions without reservations, 5 stations without a phone number, and 126 payments without a transaction reference or payment timestamp. The user IDs in all reservations, trips and sessions match their registered vehicles' owner IDs in this export. All 2,234 session costs equal energy multiplied by the billed price, rounded to two decimal places (half-up).

The logical model uses generic types (Integer, String, Decimal, Timestamp). Timestamp means a point in time with an offset, to be implemented with PostgreSQL TIMESTAMPTZ. The model retains the 11 source entities; the source files for reservations and trips will be staged so that redundant owner IDs can be validated before loading. A charging session retains its initiating user as an explicit event attribute: the requirements identify the initiating user but do not explicitly restrict sessions to the registered owner. The source happens to contain only owner-initiated sessions.

### 2.2 Logical tables

All attributes are required unless marked optional. PK = primary key, FK = foreign key, UQ = unique. An ID marked PK will be implemented as an identity column in Task 3, except the natural composite key of trip_stops. The derived total_cost is shown as a logical derived attribute, not an independent input.

| Table | Integer | String | Decimal | Timestamp | Keys and constraints |
|---|---|---|---|---|---|
| networks | network_id | name, website | — | — | PK(network_id) |
| stations | station_id, network_id | name, address_line, city, country, opening_hours, phone (optional) | latitude, longitude, price_per_kwh | — | PK(station_id); FK(network_id) → networks |
| chargers | charger_id, station_id | connector_type, status | max_power_kw | — | PK(charger_id); FK(station_id) → stations |
| users | user_id | full_name, email, phone, password_hash | — | created_at | PK(user_id); UQ(email) |
| vehicles | vehicle_id, user_id, model_year | make, model, connector_type | battery_kwh | — | PK(vehicle_id); FK(user_id) → users |
| reservations | reservation_id, vehicle_id, charger_id | status | — | start_time, end_time, created_at | PK(reservation_id); FK(vehicle_id) → vehicles; FK(charger_id) → chargers |
| charging_sessions | session_id, user_id, vehicle_id, charger_id, reservation_id (optional) | status | energy_kwh, price_per_kwh, total_cost (derived) | start_time, end_time (optional while in progress) | PK(session_id); FK(user_id) → users; FK(vehicle_id) → vehicles; FK(charger_id) → chargers; FK(reservation_id) → reservations; UQ(reservation_id) |
| payments | payment_id, session_id | method, status, transaction_reference (optional) | amount | paid_at (optional) | PK(payment_id); FK(session_id) → charging_sessions; UQ(session_id) |
| station_reviews | review_id, user_id, station_id, rating | comment | — | review_date | PK(review_id); FK(user_id) → users; FK(station_id) → stations; UQ(user_id, station_id) |
| trips | trip_id, vehicle_id | origin, destination | — | departure_time, created_at | PK(trip_id); FK(vehicle_id) → vehicles |
| trip_stops | trip_id, stop_number, station_id | — | — | planned_arrival | PK(trip_id, stop_number); FK(trip_id) → trips; FK(station_id) → stations |

The source contains no unfinished sessions. A nullable end_time is nevertheless necessary to support the specified In Progress status. Other nullable fields are based on the export; additional optional profile/comment fields could be allowed if business requirements change.

### 2.3 Logical relationships

```mermaid
erDiagram
    NETWORKS ||--|{ STATIONS : operates
    STATIONS ||--|{ CHARGERS : contains
    USERS ||--o{ VEHICLES : registers
    VEHICLES ||--o{ RESERVATIONS : booked_for
    CHARGERS ||--o{ RESERVATIONS : reserved_in
    USERS ||--o{ CHARGING_SESSIONS : initiates
    VEHICLES ||--o{ CHARGING_SESSIONS : charges_in
    CHARGERS ||--o{ CHARGING_SESSIONS : serves
    RESERVATIONS o|--o| CHARGING_SESSIONS : may_lead_to
    CHARGING_SESSIONS ||--|| PAYMENTS : has
    USERS ||--o{ STATION_REVIEWS : writes
    STATIONS ||--o{ STATION_REVIEWS : receives
    VEHICLES ||--o{ TRIPS : used_for
    TRIPS ||--o{ TRIP_STOPS : includes
    STATIONS ||--o{ TRIP_STOPS : hosts
    NETWORKS {
        Integer network_id PK
    }
    STATIONS {
        Integer station_id PK
        Integer network_id FK
    }
    CHARGERS {
        Integer charger_id PK
        Integer station_id FK
    }
    USERS {
        Integer user_id PK
    }
    VEHICLES {
        Integer vehicle_id PK
        Integer user_id FK
    }
    RESERVATIONS {
        Integer reservation_id PK
        Integer vehicle_id FK
        Integer charger_id FK
    }
    CHARGING_SESSIONS {
        Integer session_id PK
        Integer user_id FK
        Integer vehicle_id FK
        Integer charger_id FK
        Integer reservation_id FK,UK
    }
    PAYMENTS {
        Integer payment_id PK
        Integer session_id FK,UK
    }
    STATION_REVIEWS {
        Integer review_id PK
        Integer user_id FK
        Integer station_id FK
    }
    TRIPS {
        Integer trip_id PK
        Integer vehicle_id FK
    }
    TRIP_STOPS {
        Integer trip_id PK,FK
        Integer stop_number PK
        Integer station_id FK
    }
```

The conceptual user-to-reservation and user-to-trip relationships are realized indirectly through vehicles in the logical model. A reservation or trip's user is the vehicle owner. This assumes ownership remains stable for the scope of this exercise; ownership transfers or historical booking actors would require an extended model. The diagram shows keys; all attributes and their generic types are listed above.

### 2.4 Normalization and design decisions

1. **Connector types (1NF).** A station can have multiple chargers, each with exactly one connector type. Storing connector types as comma-separated text in stations would make filtering, updates and integrity checks difficult. Each charger is a separate row and connector_type is a single atomic value; the station's available connector types are derived from its chargers. Vehicles also store exactly one connector type. A CHECK constraint can enforce the four allowed values without introducing an unnecessary lookup table.
2. **Ordered trip stops (2NF).** A trip may visit many stations and a station may appear in many trips. The trip_stops junction entity resolves this M:N relationship. Its composite key (trip_id, stop_number) makes the sequence unique within a trip and permits a station to occur more than once in that trip. station_id and planned_arrival depend on the entire key, not on trip_id or stop_number alone.
3. **Avoid transitive dependencies (3NF).** Station details belong to stations, network details to networks, charger details to chargers, and vehicle ownership to vehicles. Since vehicle_id determines user_id for a reservation and a trip, the owner ID is not stored again in those tables. The CSV owner IDs will be checked before being omitted during ingestion. The charging_sessions.user_id is retained as the initiating actor, which is a separate business concept from vehicle ownership under the stated model. Station and network IDs are not repeated in charging_sessions because they can be derived through chargers and stations.
4. **Historical billing price.** stations.price_per_kwh represents the current tariff, whereas charging_sessions.price_per_kwh represents the price actually applied at session start. It must not be recomputed from the current station price when historical sessions are queried. total_cost is a derived value, ROUND(energy_kwh * price_per_kwh, 2), to be exposed as a generated stored column or otherwise controlled in the physical implementation. The source total_cost values will be verified during ingestion. A historical tariff audit or a controlled pricing workflow is needed to independently prove the price-at-start rule for arbitrary historical events; the export does not include tariff/network change history. For the specified SCD demonstration, the exact effective change timestamp is supplied by the assignment.
5. **Optional reservations and one payment.** A nullable, unique reservation_id allows walk-in sessions and guarantees at most one session per reservation. Payment.session_id is mandatory and unique, guaranteeing at most one payment per session; exactly one also requires a transaction-level check (e.g., a deferred constraint trigger) or a controlled creation transaction plus reconciliation. A linked session must match the reserved vehicle and charger; the actor must match the reservation owner under the assumed reservation fulfillment rule.

The independently stored base attributes follow 1NF, 2NF and 3NF under the stated business dependencies. The derived total_cost is an intentional computed attribute required by the business, not an independently maintained duplicate. The model does not assume extra functional dependencies from coincidental values in the sample data.

### 2.5 Business constraints to implement or verify in Task 3/4

| Rule | Logical constraint / planned enforcement |
|---|---|
| Unique user email | UNIQUE(email) |
| One review per user and station | UNIQUE(user_id, station_id); rating between 1 and 5 |
| Allowed connector types | CCS, CHAdeMO, Type 2, NACS |
| Charger status | Available, Occupied, Out of Service |
| Reservation status | Confirmed, Completed, Cancelled, No Show |
| Session status | In Progress, Completed, Interrupted |
| Payment status and method | Pending, Paid, Failed, Refunded; Credit Card, Debit Card, Mobile Wallet |
| Positive duration | end_time > start_time when end exists; NULL end allowed only for an In Progress session |
| No overlapping confirmed/completed reservations for one charger | Half-open time windows [start, end); exclusion constraint |
| No overlapping sessions for a charger or vehicle | Half-open time windows; exclusion constraints; open-ended active sessions |
| Connector compatibility | Cross-table validation / trigger; compare vehicle and charger connector_type |
| Optional reservation linkage | Nullable UNIQUE FK; cross-table validation for booked vehicle/charger and owner |
| Every session has one payment | NOT NULL UNIQUE FK on payment, plus total-participation enforcement or validation |
| Historical billing | Capture price at start; retain price on session; verify computed total against source |
| Ordered trip stops | Composite PK(trip_id, stop_number); stop_number > 0 |
| Numeric domains | Valid coordinates, positive power and battery capacity, nonnegative energy and monetary amounts |

Task 2 is a design and source-profiling step only. No PostgreSQL schema has been created or tested yet. Physical constraints, staging imports, and reconciliation will be implemented in subsequent tasks.


## Task 3: Physical Model (PostgreSQL 16 / drawDB)

### 3.1 Physical design decisions

The operational model uses schema `ev`, integer identity primary keys (`GENERATED BY DEFAULT AS IDENTITY`), exact decimal types, timezone-aware timestamps and explicit integrity constraints. `BY DEFAULT` permits the original CSV IDs to be loaded; their sequences will be synchronized in Task 4.

Physical refinement of Task 2: `trip_stops` receives a new identity primary key `trip_stop_id` to satisfy the assignment's identity-PK requirement. `(trip_id, stop_number)` remains a NOT NULL unique candidate key, preserving ordered stops and the logical model's uniqueness rule. The source has no standalone trip-stop ID; it will be generated during loading. The other ten source identifiers will be preserved.

| Data | Physical type |
|---|---|
| Identifiers | INTEGER GENERATED BY DEFAULT AS IDENTITY for primary keys; INTEGER for foreign keys |
| Text | TEXT |
| Energy, tariff | NUMERIC(12,3) |
| Total cost, payment amount | NUMERIC(14,2) |
| Battery capacity | NUMERIC(10,3) |
| Charger power | NUMERIC(10,2) |
| Coordinates | NUMERIC(9,6) |
| Points in time | TIMESTAMPTZ |
| Derived session cost | GENERATED ALWAYS AS (round(energy_kwh * price_per_kwh, 2)) STORED |

Telephone numbers and payment references are text, not arithmetic values. A missing reservation, station phone, payment reference or payment timestamp is permitted. Sessions in progress may have an open-ended time interval. The schema does not store a full tariff history in OLTP; the application must capture the applicable station price when a new session starts. Historical CSV sessions must retain their original billed tariff, which cannot be independently verified against a missing historical tariff ledger. Changes to vehicle/charger connector attributes or reservation details that would invalidate existing sessions must be prevented by application policy or further cross-table enforcement; the session trigger validates writes to sessions, not all possible parent updates. The model assumes the registered vehicle owner remains stable for reservations/trips.

### 3.2 drawDB diagram and export

The PostgreSQL OLTP diagram was created in drawDB using the visualization import script. The diagram PNG was exported and saved by the student at the relative path below.

![OLTP physical model exported from drawDB](screenShots/02-export-oltp-physical-model.png)

The original PostgreSQL SQL export (`ev_drawdb_export.sql`) still needs to be saved and compared with the adjusted DDL below. The visualization import script omits advanced SQL features and schema qualifiers for import compatibility. The DDL below is hand-authored, not the actual drawDB export.

### PostgreSQL environment

The homework-specific `docker-compose.yaml` extends the lecture setup while keeping PostgreSQL 16 and drawDB v1.9.0. It uses `ev_postgresql` on host port 5434, `ev_drawdb` on host port 3001, a separate persistent volume, and a read-only `./data:/data:ro` bind mount. The database `ev_charging` is initialized automatically on a new volume; the source schema is `ev`, and the target schema is `ev_dwh`. Both schemas are in the same database for direct SQL ETL. The database time zone is Europe/Istanbul.

```bash
docker compose up -d
docker compose ps
```

Connect to `ev_charging` on localhost:5434 as `train`, using the local Compose password. Execute `ev_oltp_ddl.sql` once. The student has shown all eleven OLTP tables in DBeaver.

![OLTP tables in PostgreSQL](screenShots/03-oltp-tables-in-postgresql.png)

### 3.3 PostgreSQL 16 DDL (hand-adjusted implementation draft)

Execute the entire script in a fresh database, with permissions to create a schema and install the `btree_gist` extension. Do not execute the diagram-only import script in the database. The student has shown the eleven tables in PostgreSQL via DBeaver; the subsequent Task 4 execution verifies the initial data load and the displayed business-rule checks.

```sql
-- Task 3: PostgreSQL 16 physical DDL (hand-authored, ready for local testing).
-- Run once in a fresh homework database; no DROP statements.
BEGIN;
CREATE SCHEMA ev;
CREATE EXTENSION IF NOT EXISTS btree_gist;
SET LOCAL search_path = ev, public;

CREATE TABLE ev.networks (
    network_id INTEGER GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
    name TEXT NOT NULL,
    website TEXT NOT NULL
);
CREATE TABLE ev.stations (
    station_id INTEGER GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
    network_id INTEGER NOT NULL REFERENCES ev.networks(network_id),
    name TEXT NOT NULL,
    address_line TEXT NOT NULL,
    city TEXT NOT NULL,
    country TEXT NOT NULL,
    latitude NUMERIC(9,6) NOT NULL CHECK (latitude BETWEEN -90 AND 90),
    longitude NUMERIC(9,6) NOT NULL CHECK (longitude BETWEEN -180 AND 180),
    opening_hours TEXT NOT NULL,
    price_per_kwh NUMERIC(12,3) NOT NULL CHECK (price_per_kwh >= 0),
    phone TEXT
);
CREATE TABLE ev.chargers (
    charger_id INTEGER GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
    station_id INTEGER NOT NULL REFERENCES ev.stations(station_id),
    connector_type TEXT NOT NULL CHECK (connector_type IN ('CCS', 'CHAdeMO', 'Type 2', 'NACS')),
    max_power_kw NUMERIC(10,2) NOT NULL CHECK (max_power_kw > 0),
    status TEXT NOT NULL CHECK (status IN ('Available', 'Occupied', 'Out of Service'))
);
CREATE TABLE ev.users (
    user_id INTEGER GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
    full_name TEXT NOT NULL,
    email TEXT NOT NULL UNIQUE,
    phone TEXT NOT NULL,
    password_hash TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL
);
CREATE TABLE ev.vehicles (
    vehicle_id INTEGER GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
    user_id INTEGER NOT NULL REFERENCES ev.users(user_id),
    make TEXT NOT NULL,
    model TEXT NOT NULL,
    model_year INTEGER NOT NULL CHECK (model_year > 0),
    connector_type TEXT NOT NULL CHECK (connector_type IN ('CCS', 'CHAdeMO', 'Type 2', 'NACS')),
    battery_kwh NUMERIC(10,3) NOT NULL CHECK (battery_kwh > 0)
);
CREATE TABLE ev.reservations (
    reservation_id INTEGER GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
    vehicle_id INTEGER NOT NULL REFERENCES ev.vehicles(vehicle_id),
    charger_id INTEGER NOT NULL REFERENCES ev.chargers(charger_id),
    start_time TIMESTAMPTZ NOT NULL,
    end_time TIMESTAMPTZ NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('Confirmed', 'Completed', 'Cancelled', 'No Show')),
    created_at TIMESTAMPTZ NOT NULL,
    CONSTRAINT reservation_positive_duration CHECK (end_time > start_time)
);
CREATE TABLE ev.charging_sessions (
    session_id INTEGER GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
    user_id INTEGER NOT NULL REFERENCES ev.users(user_id),
    vehicle_id INTEGER NOT NULL REFERENCES ev.vehicles(vehicle_id),
    charger_id INTEGER NOT NULL REFERENCES ev.chargers(charger_id),
    reservation_id INTEGER UNIQUE REFERENCES ev.reservations(reservation_id),
    start_time TIMESTAMPTZ NOT NULL,
    end_time TIMESTAMPTZ,
    energy_kwh NUMERIC(12,3) NOT NULL CHECK (energy_kwh >= 0),
    price_per_kwh NUMERIC(12,3) NOT NULL CHECK (price_per_kwh >= 0),
    total_cost NUMERIC(14,2) GENERATED ALWAYS AS
        (round(energy_kwh * price_per_kwh, 2)) STORED,
    status TEXT NOT NULL CHECK (status IN ('In Progress', 'Completed', 'Interrupted')),
    CONSTRAINT session_positive_duration CHECK (end_time IS NULL OR end_time > start_time),
    CONSTRAINT session_end_required CHECK (status = 'In Progress' OR end_time IS NOT NULL)
);
CREATE TABLE ev.payments (
    payment_id INTEGER GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
    session_id INTEGER NOT NULL UNIQUE REFERENCES ev.charging_sessions(session_id),
    method TEXT NOT NULL CHECK (method IN ('Credit Card', 'Debit Card', 'Mobile Wallet')),
    amount NUMERIC(14,2) NOT NULL CHECK (amount >= 0),
    status TEXT NOT NULL CHECK (status IN ('Pending', 'Paid', 'Failed', 'Refunded')),
    transaction_reference TEXT,
    paid_at TIMESTAMPTZ
);
CREATE TABLE ev.station_reviews (
    review_id INTEGER GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
    user_id INTEGER NOT NULL REFERENCES ev.users(user_id),
    station_id INTEGER NOT NULL REFERENCES ev.stations(station_id),
    rating INTEGER NOT NULL CHECK (rating BETWEEN 1 AND 5),
    comment TEXT NOT NULL,
    review_date TIMESTAMPTZ NOT NULL,
    UNIQUE (user_id, station_id)
);
CREATE TABLE ev.trips (
    trip_id INTEGER GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
    vehicle_id INTEGER NOT NULL REFERENCES ev.vehicles(vehicle_id),
    origin TEXT NOT NULL,
    destination TEXT NOT NULL,
    departure_time TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL
);
CREATE TABLE ev.trip_stops (
    trip_stop_id INTEGER GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
    trip_id INTEGER NOT NULL REFERENCES ev.trips(trip_id),
    stop_number INTEGER NOT NULL CHECK (stop_number > 0),
    station_id INTEGER NOT NULL REFERENCES ev.stations(station_id),
    planned_arrival TIMESTAMPTZ NOT NULL,
    UNIQUE (trip_id, stop_number)
);

-- FK indexes not already covered by a PK/UNIQUE index.
CREATE INDEX ON ev.stations (network_id);
CREATE INDEX ON ev.chargers (station_id);
CREATE INDEX ON ev.vehicles (user_id);
CREATE INDEX ON ev.reservations (vehicle_id);
CREATE INDEX ON ev.reservations (charger_id);
CREATE INDEX ON ev.charging_sessions (user_id);
CREATE INDEX ON ev.charging_sessions (vehicle_id);
CREATE INDEX ON ev.charging_sessions (charger_id);
CREATE INDEX ON ev.station_reviews (station_id);
CREATE INDEX ON ev.trips (vehicle_id);
CREATE INDEX ON ev.trip_stops (station_id);
-- payments.session_id and charging_sessions.reservation_id already have UNIQUE indexes.
-- station_reviews.user_id and trip_stops.trip_id are leading columns of UNIQUE indexes.

-- Half-open ranges allow adjacent reservations/sessions; NULL upper bound is unbounded.
ALTER TABLE ev.reservations ADD CONSTRAINT reservations_no_overlap
    EXCLUDE USING gist (charger_id WITH =, tstzrange(start_time, end_time, '[)') WITH &&)
    WHERE (status IN ('Confirmed', 'Completed'));
ALTER TABLE ev.charging_sessions ADD CONSTRAINT sessions_charger_no_overlap
    EXCLUDE USING gist (charger_id WITH =, tstzrange(start_time, end_time, '[)') WITH &&);
ALTER TABLE ev.charging_sessions ADD CONSTRAINT sessions_vehicle_no_overlap
    EXCLUDE USING gist (vehicle_id WITH =, tstzrange(start_time, end_time, '[)') WITH &&);

-- Cross-table validation on session creation or modification.
CREATE FUNCTION ev.validate_session() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM ev.vehicles v CROSS JOIN ev.chargers c
        WHERE v.vehicle_id = NEW.vehicle_id AND c.charger_id = NEW.charger_id
          AND v.connector_type = c.connector_type
    ) THEN
        RAISE EXCEPTION 'Vehicle and charger connector types must match';
    END IF;
    IF NEW.reservation_id IS NOT NULL AND NOT EXISTS (
        SELECT 1 FROM ev.reservations r JOIN ev.vehicles v USING (vehicle_id)
        WHERE r.reservation_id = NEW.reservation_id
          AND r.vehicle_id = NEW.vehicle_id AND r.charger_id = NEW.charger_id
          AND v.user_id = NEW.user_id
    ) THEN
        RAISE EXCEPTION 'Session must match its reservation vehicle, charger and owner';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER validate_session_before_write
    BEFORE INSERT OR UPDATE OF vehicle_id, charger_id, user_id, reservation_id
    ON ev.charging_sessions FOR EACH ROW EXECUTE FUNCTION ev.validate_session();

-- Exactly one payment: UNIQUE enforces at most one; deferred triggers enforce at least one.
-- Create the session and its payment within the SAME transaction, including during CSV loading.
CREATE FUNCTION ev.assert_session_has_payment(p_session_id INTEGER)
RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM ev.charging_sessions WHERE session_id = p_session_id)
       AND NOT EXISTS (SELECT 1 FROM ev.payments WHERE session_id = p_session_id) THEN
        RAISE EXCEPTION 'Session % must have a payment', p_session_id;
    END IF;
END;
$$;
CREATE FUNCTION ev.check_session_payment() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP <> 'DELETE' THEN
        PERFORM ev.assert_session_has_payment(NEW.session_id);
    END IF;
    IF TG_OP <> 'INSERT' THEN
        PERFORM ev.assert_session_has_payment(OLD.session_id);
    END IF;
    RETURN NULL;
END;
$$;
CREATE CONSTRAINT TRIGGER session_requires_payment
    AFTER INSERT OR UPDATE ON ev.charging_sessions
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION ev.check_session_payment();
CREATE CONSTRAINT TRIGGER payment_preserves_session_link
    AFTER UPDATE OR DELETE ON ev.payments
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION ev.check_session_payment();

COMMIT;
```

### 3.4 Constraint strategy

- Primary and unique keys automatically create indexes; additional B-tree indexes cover the remaining foreign-key columns. Composite unique indexes cover their leading foreign-key columns.
- GiST exclusion constraints use half-open `[start, end)` ranges. Adjacent sessions are allowed; overlapping sessions for the same charger or vehicle are rejected. Only Confirmed/Completed reservations participate in the reservation exclusion constraint. An open-ended session blocks subsequent overlapping sessions until closed.
- The session trigger validates connector compatibility and the matching vehicle, charger and owner for a linked reservation. The deferred payment triggers enforce one payment per existing session at transaction end for normal row-level writes; `UNIQUE(session_id)` enforces at most one. Session and payment inserts must be committed in the same transaction (including the SCD demonstration). Administrative TRUNCATE or disabling triggers is outside this guarantee.
- The stored generated column computes session cost using exact decimal arithmetic. During Task 4, compare every source total_cost to the calculated amount; do not explicitly insert into the generated column.
- Reservation/trip source owner IDs must be checked against vehicle ownership in staging before dropping those redundant fields. Tariff capture for new sessions must use the station price at the effective start; arbitrary historical price/network validation requires change history not present in the CSV export.

### 3.5 Preliminary source checks (Python, not database execution)

| Check | Problem count |
|---|---:|
| Overlapping active reservations | 0 |
| Overlapping charger sessions | 0 |
| Overlapping vehicle sessions | 0 |
| Connector mismatch | 0 |
| Reservation link mismatch | 0 |
| Session without exactly one payment | 0 |
| Cost mismatch | 0 |
| Nonpositive duration | 0 |
| Duplicate trip stop positions | 0 |

These checks were computed from the provided CSVs to screen the physical design for obvious conflicts. They do not replace PostgreSQL execution, constraint tests or the SQL reconciliation required in Task 4. The original drawDB SQL export and independent runtime testing remain unverified. The student has shown all eleven tables in DBeaver and subsequently loaded all 5,488 records successfully, as documented in Task 4. The student reported saving the exported diagram PNG; its contents have not been independently inspected here.


## Task 4: Load the Data (OLTP)

### 4.1 Loading strategy

The 11 CSV files are mounted at `/data` inside `ev_postgresql`. Load parent tables before dependent tables. Use `COPY` for eight tables and temporary staging tables for reservations, trips and charging sessions, whose physical structures differ from the CSVs. Check the source owner IDs against vehicles before omitting them and compare every source session cost against the generated column. The original IDs are preserved; trip stops have no source surrogate ID, so the new identity is generated automatically. Session and payment rows are loaded in the same transaction to satisfy the deferred payment trigger. Do not disable constraints. The loader intentionally rejects nonempty targets and checks expected counts and totals before committing. Identity sequences are synchronized to each maximum ID; sequence changes themselves are not rolled back by PostgreSQL.

```bash
docker compose exec -T postgresql ls -l /data
docker compose exec -T postgresql psql -U train -d ev_charging -v ON_ERROR_STOP=1 < ev_oltp_load.sql
docker compose exec -T postgresql psql -U train -d ev_charging -v ON_ERROR_STOP=1 < ev_oltp_checks.sql
```

### 4.2 Load script (`ev_oltp_load.sql`)

```sql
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
```

### 4.3 Validation queries (`ev_oltp_checks.sql`)

```sql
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
```

### 4.4 Source baseline and actual PostgreSQL results

The initial load was executed by the student in PostgreSQL using DBeaver. The submitted screenshots show that the row counts and reconciliation totals match the source CSVs and the homework expectations exactly.

![CSV load script execution](screenShots/04-oltp-csv-load.png)

| Table | Expected rows | Actual rows | Difference |
|---|---:|---:|---:|
| networks | 3 | 3 | 0 |
| stations | 12 | 12 | 0 |
| chargers | 36 | 36 | 0 |
| users | 30 | 30 | 0 |
| vehicles | 40 | 40 | 0 |
| reservations | 698 | 698 | 0 |
| charging_sessions | 2234 | 2234 | 0 |
| payments | 2234 | 2234 | 0 |
| station_reviews | 140 | 140 | 0 |
| trips | 20 | 20 | 0 |
| trip_stops | 41 | 41 | 0 |
| TOTAL | 5488 | 5488 | 0 |

![OLTP row counts](screenShots/05-oltp-row-counts.webp)

| Metric | Expected | Actual | Difference |
|---|---:|---:|---:|
| Charging sessions | 2234 | 2234 | 0 |
| Energy (kWh) | 65728.992 | 65728.992 | 0 |
| Total cost (TRY) | 638720.35 | 638720.35 | 0 |
| Paid payments (TRY) | 600354.03 | 600354.03 | 0 |

![OLTP reconciliation](screenShots/06-oltp-reconciliation.webp)

### 4.5 Business-rule and foreign-key validation

The corrected business-rule screenshot (query 3) returned zero problem rows. The initial snapshot tariff query (query 4) also returned zero rows. The earlier screenshot of query 5 showed zero unvalidated foreign keys; it was replaced locally with the business-rule screenshot.

![Business-rule checks: zero problem rows](screenShots/07-oltp-business-rule-checks.webp)

![Initial tariff validation: zero mismatches](screenShots/09-oltp-initial-price-validation.webp)

| Check | Actual PostgreSQL result |
|---|---|
| Combined business-rule checks (query 3) | 0 rows |
| Initial snapshot tariff consistency (query 4) | 0 rows |
| Unvalidated foreign keys (query 5) | 0 rows |

The initial tariff check is limited to the export snapshot; it is not a general proof of historical tariffs because the source does not contain a tariff/network history ledger. After Task 6, old sessions should differ from the current station price. Reservation and trip owner checks and source-cost comparisons are performed inside the load transaction.

### 4.6 Identity sequences

The following sequence positions are visible in the student's PostgreSQL output:

| Sequence | Last value |
|---|---:|
| chargers_charger_id_seq | 36 |
| charging_sessions_session_id_seq | 2234 |
| networks_network_id_seq | 3 |
| payments_payment_id_seq | 2234 |
| reservations_reservation_id_seq | 698 |
| station_reviews_review_id_seq | 140 |
| stations_station_id_seq | 12 |
| trip_stops_trip_stop_id_seq | 41 |
| trips_trip_id_seq | 20 |
| users_user_id_seq | 30 |
| vehicles_vehicle_id_seq | 40 |

![Identity sequence positions](screenShots/08-oltp-identity-sequences.webp)

Task 4 is complete: the initial load, row counts, financial reconciliation, business-rule checks, initial tariff check, foreign-key validation and sequence positions have been verified from the submitted PostgreSQL screenshots. The original Task 3 drawDB SQL export remains unverified.

## Task 5: Dimensional Model (Star Schema)

### 5.1 Business process and grain

**Business process:** EV charging.

**Grain:** Each row in `ev_dwh.fact_charging_sessions` represents one individual charging session performed by a user with a vehicle on a specific charger.

All session statuses are included. A session has exactly one payment, so payment measures and statuses can be joined at the same grain without multiplying rows. Reservations, reviews and trips are separate business processes and are not modeled as facts in this assignment. The source `session_id` is retained as a unique degenerate dimension for drill-through and idempotent fact loading.

### 5.2 Dimensions

| Dimension | Key | Attributes / role | Change strategy |
|---|---|---|---|
| dim_date | date_key (YYYYMMDD) | Calendar day, year, quarter, month, ISO weekday, weekend flag | Static calendar |
| dim_time | hour_key (0–23) | Local start hour; hourly reporting | Static hour lookup |
| dim_user | user_sk | user_nk, registration timestamp | Type 1 |
| dim_vehicle | vehicle_sk | vehicle_nk, make, model, model year, connector type, battery capacity | Type 1 |
| dim_charger | charger_sk | charger_nk, connector type, maximum power | Type 1 |
| dim_station | station_sk | station_nk, name, location, network ID and name, tariff, validity interval | **Type 2** |
| dim_charging_status | status_sk | Session status, payment method, payment status (junk dimension) | Stable combination lookup |

The station dimension includes network attributes instead of referencing a separate network dimension, keeping the model a star rather than snowflaking it. A network takeover must not reassign old revenue to the new operator. Current charger availability is not copied into the analytical model because it does not describe historical availability. The user dimension excludes credentials and unnecessary contact details. Type 1 dimensions intentionally describe the latest known attributes; upserts preserve their surrogate keys. The hourly and calendar keys describe the session **start** in `Europe/Istanbul`, not UTC or the payment date.

### 5.3 Measures

| Measure | Aggregation behavior |
|---|---|
| session_count (always 1) | Additive; SUM or COUNT(*) |
| energy_kwh | Additive |
| total_cost | Additive; cost of all sessions, regardless of payment status |
| payment_amount | Additive; filter Paid for collected payment amount |
| duration_seconds | Additive as summed session time; AVG for average duration, not an elapsed wall-clock interval across simultaneous sessions; NULL for open sessions |
| price_per_kwh | Non-additive; retain the original billed rate, do not SUM; weighted rate = SUM(total_cost)/NULLIF(SUM(energy_kwh),0) (rounded costs may introduce small differences) |
| revenue (derived measure) | SUM(CASE WHEN payment_status = 'Paid' THEN total_cost ELSE 0 END); per assignment |
| payment failure rate (derived) | 100.0 * failed session payments / NULLIF(all session payments,0); never sum percentages |

### 5.4 Star schema diagram

```mermaid
erDiagram
    DIM_DATE ||--o{ FACT_CHARGING_SESSIONS : start_date
    DIM_TIME ||--o{ FACT_CHARGING_SESSIONS : start_hour
    DIM_USER ||--o{ FACT_CHARGING_SESSIONS : starts
    DIM_VEHICLE ||--o{ FACT_CHARGING_SESSIONS : charges
    DIM_CHARGER ||--o{ FACT_CHARGING_SESSIONS : serves
    DIM_STATION ||--o{ FACT_CHARGING_SESSIONS : historical_version
    DIM_CHARGING_STATUS ||--o{ FACT_CHARGING_SESSIONS : describes
    DIM_DATE {
        int date_key PK
        date full_date
        int year
        int month_number
        boolean is_weekend
    }
    DIM_TIME {
        int hour_key PK
    }
    DIM_USER {
        int user_sk PK
        int user_nk UK
    }
    DIM_VEHICLE {
        int vehicle_sk PK
        int vehicle_nk UK
        string make
        string model
    }
    DIM_CHARGER {
        int charger_sk PK
        int charger_nk UK
        string connector_type
    }
    DIM_STATION {
        int station_sk PK
        int station_nk
        string station_name
        int network_nk
        string network_name
        decimal price_per_kwh
        timestamp valid_from
        timestamp valid_to
        boolean is_current
    }
    DIM_CHARGING_STATUS {
        int status_sk PK
        string session_status
        string payment_method
        string payment_status
    }
    FACT_CHARGING_SESSIONS {
        int charging_session_sk PK
        int session_id UK
        int date_key FK
        int hour_key FK
        int user_sk FK
        int vehicle_sk FK
        int charger_sk FK
        int station_sk FK
        int status_sk FK
        decimal energy_kwh
        decimal price_per_kwh
        decimal total_cost
        decimal payment_amount
        decimal duration_seconds
        int session_count
    }
```

The diagram displays principal attributes; the physical DDL below contains all columns. Each dimension version has a one-to-many relationship to the fact. There are no dimension-to-dimension foreign keys.

### 5.5 SCD Type 2 — historical station context

If Type 1 overwrote the station tariff and network, reports joining old facts to the station dimension would see the latest price and operator instead of the values valid when the session began. The stored billed cost would still be correct, but historical tariff analysis and network-level revenue attribution could be wrong. Type 2 preserves each station version with a new surrogate key while keeping the source station ID as the natural key.

For the initial load, use `2026-08-01 00:00:00+03` as the baseline validity start. The homework source contains a current snapshot and sessions from August through October, not a complete historical station ledger. The baseline assumes the exported network membership was valid for that period; the initial tariff check confirms all billed rates equal the exported rates. History before the baseline is not inferred. The ETL must use the actual effective change time (provided for the demonstration), not the ETL run time or the current system clock. For future production changes, capture every effective-dated change through CDC or a source history table; a snapshot cannot reconstruct missed intermediate changes.

Illustrative expected station 1 versions after Task 6 (surrogate keys will be generated, not hard-coded):

| station_sk | station_nk | price_per_kwh | valid_from (Turkey) | valid_to (Turkey) | is_current | Expected fact rows |
|---|---:|---:|---|---|---|---:|
| old SK | 1 | 9.900 | 2026-08-01 00:00+03 | 2026-11-01 09:00+03 | false | 204 |
| new SK | 1 | 11.400 | 2026-11-01 09:00+03 | infinity | true | 1 |

Validity intervals use `[valid_from, valid_to)` so a session exactly at the change time belongs to the new version. The partial unique index prevents multiple current versions; the exclusion constraint prevents overlapping intervals. These constraints do not by themselves guarantee contiguous intervals or that every fact matches the correct version; Task 6 will perform those checks. The fact lookup must include `station_nk` and `session.start_time >= valid_from AND session.start_time < valid_to`; it must not join only on `is_current`. The initial count of 204 sessions and the subsequent distribution of 204 historical sessions and one new session were verified in PostgreSQL (see Task 6). The new session costs 20.000 × 11.400 = 228.00 TRY.

### 5.6 PostgreSQL physical DDL

Execute `ev_dwh_ddl.sql` once in the existing database `ev_charging`. The script creates seven dimensions and one fact table in schema `ev_dwh`, which is already present in the student's database. The previously loaded `ev` tables are not modified. The date/time dimensions will be populated in Task 6. All report queries will use the fact and its dimensions, not direct OLTP joins.

```sql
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
```

### 5.7 Physical model verification

```sql
SELECT table_name
FROM information_schema.tables
WHERE table_schema = 'ev_dwh' AND table_type = 'BASE TABLE'
ORDER BY table_name;
```

Observed in the student’s PostgreSQL 16 environment: all eight tables (seven dimensions and one fact) were created. The DBeaver ER diagram shows all seven dimensions linked to the fact. The zero-fact count before the initial load was not separately shown.

![DWH tables in PostgreSQL](screenShots/10-dwh-tables-in-postgresql.png)

![DWH star schema exported from DBeaver](screenShots/11-dwh-star-schema.png)



## Task 6: ETL — Initial Load and Incremental SCD Type 2

The source is `ev` and the target is `ev_dwh` in the same database. Load calendar and Type 1 dimensions first, then the station dimension, then resolve surrogate keys for the fact. The first known station version is effective from 2026-08-01 00:00 Turkey time (source coverage assumption). Subsequent station changes use the actual business-effective timestamp. The snapshot-based procedure closes changed current station versions and inserts new versions; fact upsert uses the source session ID and a time-range station lookup. It is replay-safe for unchanged source data, but scans the source snapshot rather than implementing CDC, a watermark, or source deletes. It assumes one effective timestamp for changes in a batch and no unobserved intermediate changes. Run the scripts serially with no concurrent source writes. In DBeaver, enable auto-commit and execute the procedure definition and initial CALL as separate statements. The initial CALL is atomic; the demonstration uses a single DO block containing both the source change and the incremental CALL, so they roll back together on error. This avoids changing the isolation level inside an already active transaction (SQLSTATE 25001). The local example uses the default READ COMMITTED isolation and assumes stable source data during each run.

### 6.1 Initial load (install procedure and execute before the tariff change)

```sql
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
-- Execute CALL as its own statement with auto-commit enabled.
-- Run serially, with no concurrent source changes (local homework).
CALL ev_dwh.load_warehouse('2026-08-01 00:00:00+03'::timestamptz);
```

### 6.2 Reconciliation and history checks (run before and after the demonstration)

```sql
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
```

### 6.3 SCD Type 2 demonstration (execute once, after initial reconciliation)

```sql
-- Task 6: execute ONCE, only after verifying the initial DWH load.
-- All times and values follow the assignment; source change and ETL are atomic here.
-- Run as one statement with auto-commit enabled; no concurrent source writes.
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
    -- Change is effective at 09:00, not the session start or execution time.
    CALL ev_dwh.load_warehouse('2026-11-01 09:00:00+03'::timestamptz);
END;
$$;

-- Optional replay test (run separately; do not re-insert the source session):
-- CALL ev_dwh.load_warehouse('2026-11-01 09:00:00+03'::timestamptz);
```

### 6.4 Initial and incremental load results

| Metric | Initial (observed) | Incremental (observed) |
|---|---:|---:|
| Sessions | 2234 | 2235 |
| Energy (kWh) | 65728.992 | 65748.992 |
| Total cost (TRY) | 638720.35 | 638948.35 |
| Paid revenue (TRY) | 600354.03 | 600582.03 |
| Station dimension rows | 12 | 13 |
| Station 1 old tariff sessions | 204 | 204 |
| Station 1 new tariff sessions | 0 | 1 |

All source-to-target reconciliation differences must be zero. Old and new station versions must have distinct surrogate keys and the boundary 2026-11-01 09:00+03.

### 6.5 Initial load — observed PostgreSQL results

The initial ETL succeeded in the student's PostgreSQL environment after the transaction isolation issue was resolved. The fact contains 2,234 records. Dimension counts are 92 (date), 24 (time), 30 (user), 40 (vehicle), 36 (charger), 12 (station), and 12 (charging status). The OLTP and DWH reconciliation matches exactly for sessions, energy, total cost, paid revenue and paid total; all five differences are zero. Paid total is 600354.03 TRY in both layers.

Station 1 (VoltWay Kadikoy) has one current version with `station_sk = 1`, `station_nk = 1`, `price_per_kwh = 9.900`, `valid_from = 2026-08-01 00:00:00+03`, `valid_to = infinity`, and 204 associated fact rows.

![Initial fact row count](screenShots/12-dwh-initial-load.webp)

![Initial dimension and fact row counts](screenShots/13-dwh-initial-row-counts.png)

![Initial OLTP and DWH reconciliation](screenShots/14-dwh-initial-reconciliation.png)

![Initial station version](screenShots/15-dwh-initial-station-version.png)

The fourth and fifth initial validation result sets were not separately shown. The post-change results below were verified from the student's PostgreSQL screenshots.


### 6.6 Incremental load — observed PostgreSQL results

The SCD Type 2 demonstration was executed successfully in PostgreSQL. The dimension and fact counts after the change are:

| Table | Initial | Incremental |
|---|---:|---:|
| dim_date | 92 | 93 |
| dim_time | 24 | 24 |
| dim_user | 30 | 30 |
| dim_vehicle | 40 | 40 |
| dim_charger | 36 | 36 |
| dim_station | 12 | 13 |
| dim_charging_status | 12 | 12 |
| fact_charging_sessions | 2234 | 2235 |

![Incremental dimension and fact counts](screenShots/16-scd2-incremental-load.png)

Station 1 (VoltWay Kadikoy) retains its natural key and now has two versions. The old version retains its original surrogate key and all 204 historical sessions; the new version has surrogate key 13 and one session.

| station_nk | station_sk | price_per_kwh (TRY) | valid_from (Turkey time) | valid_to (Turkey time) | is_current | session_count |
|---:|---:|---:|---|---|---|---:|
| 1 | 1 | 9.900 | 2026-08-01 00:00+03 | 2026-11-01 09:00+03 | false | 204 |
| 1 | 13 | 11.400 | 2026-11-01 09:00+03 | infinity | true | 1 |

![Station SCD Type 2 history](screenShots/17-scd2-station-history.png)

The source and target match for every reconciliation metric:

| Layer | Sessions | Energy (kWh) | Total cost (TRY) | Revenue (TRY) | Paid total (TRY) |
|---|---:|---:|---:|---:|---:|
| OLTP | 2235 | 65748.992 | 638948.35 | 600582.03 | 600582.03 |
| DWH | 2235 | 65748.992 | 638948.35 | 600582.03 | 600582.03 |
| Difference | 0 | 0 | 0 | 0 | 0 |

![Incremental reconciliation](screenShots/18-dwh-incremental-reconciliation.png)

The new session (session_id 2235) started at 2026-11-01 10:00+03 and ended at 10:30+03. It is linked to station_sk 13, used 20.000 kWh at 11.400 TRY/kWh, cost 228.00 TRY, and was paid by Credit Card with payment status Paid.

![New session and historical key lookup](screenShots/19-scd2-new-session.png)

The invalid historical dimension references query returned zero rows, demonstrating that the checked fact records refer to the station version valid at session start with the matching billed price and station business key.

![Historical validation — zero invalid references](screenShots/20-scd2-historical-validation.png)

All required Task 6 demonstration results match the assignment. The optional replay test below confirms unchanged aggregate totals; station row counts after replay were not independently shown.

### 6.7 Optional ETL replay test

With no further source changes, execute only the reusable procedure (not the source-change demonstration script):

```sql
CALL ev_dwh.load_warehouse('2026-11-01 09:00:00+03'::timestamptz);
```

Then execute `ev_dwh_checks.sql` again. Expected results: 2235 fact rows, 13 station dimension rows, the same two station versions (keys 1 and 13, with 204 and 1 sessions), unchanged reconciliation totals, zero invalid historical references, and exactly one new-session result. This checks logical replay idempotency; identity sequences may advance during upserts, even without new logical records.

The replay reconciliation screenshot shows unchanged totals: 2235 sessions, 65748.992 kWh, 638948.35 TRY total cost and 600582.03 TRY revenue/paid total, with all differences zero. Full row-level equality and post-replay station counts were not separately demonstrated.

![Replay reconciliation](screenShots/21-dwh-idempotency-test.png)

## Task 7: Analytic Queries

All six reports use the dimensional model after the Task 6 demonstration (2,235 sessions). Revenue is the total cost of sessions whose payment is Paid. Calendar dates and hours are based on session start in Europe/Istanbul. The tables below were independently calculated from the original CSV files and the specified new session. Reports 7.1–7.5 have now been cross-checked against the actual PostgreSQL 16 results shown in DBeaver; all displayed values match (ignoring trailing decimal zeros). For report 7.6, the reference output is provided below; the corrected PostgreSQL screenshot was saved by the student and its numeric values have not been independently rechecked.

### 7.1 Sessions, energy and revenue per network and month.

```sql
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
```

| network_name | year | month_number | sessions | energy_kwh | revenue |
| --- | --- | --- | --- | --- | --- |
| ChargeHub | 2026 | 8 | 270 | 7659.974 | 72066.24 |
| GreenPlug | 2026 | 8 | 207 | 5882.630 | 46012.94 |
| VoltWay | 2026 | 8 | 249 | 7470.378 | 71770.87 |
| ChargeHub | 2026 | 9 | 258 | 7235.470 | 71071.50 |
| GreenPlug | 2026 | 9 | 224 | 6493.596 | 51912.69 |
| VoltWay | 2026 | 9 | 283 | 8811.700 | 84655.52 |
| ChargeHub | 2026 | 10 | 255 | 7175.024 | 69110.01 |
| GreenPlug | 2026 | 10 | 214 | 6682.030 | 52519.90 |
| VoltWay | 2026 | 10 | 274 | 8318.190 | 81234.36 |
| VoltWay | 2026 | 11 | 1 | 20.000 | 228.00 |

![Network and monthly revenue](screenShots/22-analytics-network-month.png)

### 7.2 Busiest hours by session start count (Turkey time).

```sql
SELECT t.hour_key AS hour_of_day,
       SUM(f.session_count) AS sessions
FROM ev_dwh.fact_charging_sessions f
JOIN ev_dwh.dim_time t USING (hour_key)
GROUP BY t.hour_key
ORDER BY sessions DESC, hour_of_day;
```

| hour_of_day | sessions |
| --- | --- |
| 12 | 108 |
| 18 | 105 |
| 5 | 104 |
| 13 | 104 |
| 20 | 104 |
| 17 | 103 |
| 6 | 102 |
| 0 | 101 |
| 14 | 97 |
| 16 | 97 |
| 9 | 94 |
| 22 | 94 |
| 8 | 92 |
| 19 | 92 |
| 2 | 91 |
| 1 | 90 |
| 4 | 90 |
| 3 | 88 |
| 10 | 86 |
| 21 | 84 |
| 15 | 83 |
| 23 | 82 |
| 7 | 73 |
| 11 | 71 |

![Busiest charging hours](screenShots/23-analytics-busiest-hours.png)

### 7.3 Average charging duration (minutes) and energy by connector type.

```sql
SELECT c.connector_type,
       COUNT(*) AS sessions,
       ROUND(AVG(f.duration_seconds) / 60.0, 2) AS avg_duration_minutes,
       ROUND(AVG(f.energy_kwh), 3) AS avg_energy_kwh
FROM ev_dwh.fact_charging_sessions f
JOIN ev_dwh.dim_charger c USING (charger_sk)
GROUP BY c.connector_type
ORDER BY c.connector_type;
```

| connector_type | sessions | avg_duration_minutes | avg_energy_kwh |
| --- | --- | --- | --- |
| CCS | 1234 | 38.02 | 36.162 |
| CHAdeMO | 274 | 34.19 | 19.119 |
| Type 2 | 727 | 163.62 | 21.852 |

![Average duration and energy by connector](screenShots/24-analytics-connector-type.png)

### 7.4 Stations ranked by revenue; aggregate across SCD Type 2 versions.

```sql
SELECT s.station_nk AS station_id, s.station_name,
       SUM(f.session_count) AS sessions,
       COALESCE(SUM(f.total_cost) FILTER (WHERE j.payment_status = 'Paid'), 0) AS revenue
FROM ev_dwh.fact_charging_sessions f
JOIN ev_dwh.dim_station s USING (station_sk)
JOIN ev_dwh.dim_charging_status j USING (status_sk)
GROUP BY s.station_nk, s.station_name
ORDER BY revenue DESC, station_id;
```

| station_id | station_name | sessions | revenue |
| --- | --- | --- | --- |
| 4 | ChargeHub Esenboga | 205 | 69697.58 |
| 11 | ChargeHub Afyon Highway | 254 | 69221.71 |
| 10 | VoltWay Bolu Highway | 194 | 65710.78 |
| 1 | VoltWay Kadikoy | 205 | 61796.20 |
| 7 | VoltWay Nilufer | 209 | 59238.78 |
| 5 | GreenPlug Alsancak | 270 | 57725.18 |
| 2 | VoltWay Levent | 199 | 51142.99 |
| 8 | ChargeHub Lara | 188 | 43418.90 |
| 6 | GreenPlug Bornova | 125 | 32932.85 |
| 12 | GreenPlug Konak | 122 | 30050.56 |
| 3 | ChargeHub Cankaya | 136 | 29909.56 |
| 9 | GreenPlug Odunpazari | 128 | 29736.94 |

![Station revenue ranking](screenShots/25-analytics-station-revenue.png)

### 7.5 Weekend versus weekday usage, based on the local session start date.

```sql
SELECT CASE WHEN d.is_weekend THEN 'Weekend' ELSE 'Weekday' END AS day_type,
       SUM(f.session_count) AS sessions,
       SUM(f.energy_kwh) AS energy_kwh,
       ROUND(100.0 * SUM(f.session_count) / SUM(SUM(f.session_count)) OVER (), 2) AS session_share_pct
FROM ev_dwh.fact_charging_sessions f
JOIN ev_dwh.dim_date d USING (date_key)
GROUP BY d.is_weekend
ORDER BY d.is_weekend;
```

| day_type | sessions | energy_kwh | session_share_pct |
| --- | --- | --- | --- |
| Weekday | 1580 | 46032.473 | 70.69 |
| Weekend | 655 | 19716.519 | 29.31 |

![Weekday versus weekend usage](screenShots/26-analytics-weekday-weekend.png)

### 7.6 Failed payments divided by all payment records per method.

```sql
SELECT j.payment_method,
       COUNT(*) AS total_payments,
       COUNT(*) FILTER (WHERE j.payment_status = 'Failed') AS failed_payments,
       ROUND(100.0 * COUNT(*) FILTER (WHERE j.payment_status = 'Failed')
             / NULLIF(COUNT(*), 0), 2) AS failure_rate_pct
FROM ev_dwh.fact_charging_sessions f
JOIN ev_dwh.dim_charging_status j USING (status_sk)
GROUP BY j.payment_method
ORDER BY failure_rate_pct DESC, j.payment_method;
```

| payment_method | total_payments | failed_payments | failure_rate_pct |
| --- | --- | --- | --- |
| Mobile Wallet | 738 | 72 | 9.76 |
| Debit Card | 733 | 44 | 6.00 |
| Credit Card | 764 | 10 | 1.31 |

![Payment failure rate by method](screenShots/27-analytics-payment-failure-rate.png)

**Interpretation:** Busiest hours are measured by the number of sessions started, not concurrent charger occupancy. Average duration excludes NULL end times. Weekend/weekday totals are raw usage, not normalized per calendar day. Payment failure rate counts Failed only, divided by all payments for the method (including Pending and Refunded if present). Station revenue combines both tariff versions by the natural station identifier and name; no current-version filter is applied. November includes only the demonstration session.
