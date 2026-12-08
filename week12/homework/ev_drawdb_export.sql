CREATE TABLE IF NOT EXISTS "networks" (
	"network_id" INTEGER,
	"name" TEXT NOT NULL,
	"website" TEXT NOT NULL,
	PRIMARY KEY("network_id")
);

CREATE TABLE IF NOT EXISTS "stations" (
	"station_id" INTEGER,
	"network_id" INTEGER NOT NULL,
	"name" TEXT NOT NULL,
	"address_line" TEXT NOT NULL,
	"city" TEXT NOT NULL,
	"country" TEXT NOT NULL,
	"latitude" NUMERIC(9,6) NOT NULL,
	"longitude" NUMERIC(9,6) NOT NULL,
	"opening_hours" TEXT NOT NULL,
	"price_per_kwh" NUMERIC(12,3) NOT NULL,
	"phone" TEXT,
	PRIMARY KEY("station_id")
);

CREATE TABLE IF NOT EXISTS "chargers" (
	"charger_id" INTEGER,
	"station_id" INTEGER NOT NULL,
	"connector_type" TEXT NOT NULL,
	"max_power_kw" NUMERIC(10,2) NOT NULL,
	"status" TEXT NOT NULL,
	PRIMARY KEY("charger_id")
);

CREATE TABLE IF NOT EXISTS "users" (
	"user_id" INTEGER,
	"full_name" TEXT NOT NULL,
	"email" TEXT NOT NULL UNIQUE,
	"phone" TEXT NOT NULL,
	"password_hash" TEXT NOT NULL,
	"created_at" TIMESTAMPTZ NOT NULL,
	PRIMARY KEY("user_id")
);

CREATE TABLE IF NOT EXISTS "vehicles" (
	"vehicle_id" INTEGER,
	"user_id" INTEGER NOT NULL,
	"make" TEXT NOT NULL,
	"model" TEXT NOT NULL,
	"model_year" INTEGER NOT NULL,
	"connector_type" TEXT NOT NULL,
	"battery_kwh" NUMERIC(10,3) NOT NULL,
	PRIMARY KEY("vehicle_id")
);

CREATE TABLE IF NOT EXISTS "reservations" (
	"reservation_id" INTEGER,
	"vehicle_id" INTEGER NOT NULL,
	"charger_id" INTEGER NOT NULL,
	"start_time" TIMESTAMPTZ NOT NULL,
	"end_time" TIMESTAMPTZ NOT NULL,
	"status" TEXT NOT NULL,
	"created_at" TIMESTAMPTZ NOT NULL,
	PRIMARY KEY("reservation_id")
);

CREATE TABLE IF NOT EXISTS "charging_sessions" (
	"session_id" INTEGER,
	"user_id" INTEGER NOT NULL,
	"vehicle_id" INTEGER NOT NULL,
	"charger_id" INTEGER NOT NULL,
	"reservation_id" INTEGER UNIQUE,
	"start_time" TIMESTAMPTZ NOT NULL,
	"end_time" TIMESTAMPTZ,
	"energy_kwh" NUMERIC(12,3) NOT NULL,
	"price_per_kwh" NUMERIC(12,3) NOT NULL,
	"total_cost" NUMERIC(14,2),
	"status" TEXT NOT NULL,
	PRIMARY KEY("session_id")
);

CREATE TABLE IF NOT EXISTS "payments" (
	"payment_id" INTEGER,
	"session_id" INTEGER NOT NULL UNIQUE,
	"method" TEXT NOT NULL,
	"amount" NUMERIC(14,2) NOT NULL,
	"status" TEXT NOT NULL,
	"transaction_reference" TEXT,
	"paid_at" TIMESTAMPTZ,
	PRIMARY KEY("payment_id")
);

CREATE TABLE IF NOT EXISTS "station_reviews" (
	"review_id" INTEGER,
	"user_id" INTEGER NOT NULL,
	"station_id" INTEGER NOT NULL,
	"rating" INTEGER NOT NULL,
	"comment" TEXT NOT NULL,
	"review_date" TIMESTAMPTZ NOT NULL,
	PRIMARY KEY("review_id"),
	CONSTRAINT "station_reviews_unique_0" UNIQUE ("user_id", "station_id")
);

CREATE TABLE IF NOT EXISTS "trips" (
	"trip_id" INTEGER,
	"vehicle_id" INTEGER NOT NULL,
	"origin" TEXT NOT NULL,
	"destination" TEXT NOT NULL,
	"departure_time" TIMESTAMPTZ NOT NULL,
	"created_at" TIMESTAMPTZ NOT NULL,
	PRIMARY KEY("trip_id")
);

CREATE TABLE IF NOT EXISTS "trip_stops" (
	"trip_stop_id" INTEGER,
	"trip_id" INTEGER NOT NULL,
	"stop_number" INTEGER NOT NULL,
	"station_id" INTEGER NOT NULL,
	"planned_arrival" TIMESTAMPTZ NOT NULL,
	PRIMARY KEY("trip_stop_id"),
	CONSTRAINT "trip_stops_unique_0" UNIQUE ("trip_id", "stop_number")
);

ALTER TABLE "stations"
ADD FOREIGN KEY("network_id") REFERENCES "networks"("network_id")
ON UPDATE NO ACTION ON DELETE NO ACTION;
ALTER TABLE "chargers"
ADD FOREIGN KEY("station_id") REFERENCES "stations"("station_id")
ON UPDATE NO ACTION ON DELETE NO ACTION;
ALTER TABLE "vehicles"
ADD FOREIGN KEY("user_id") REFERENCES "users"("user_id")
ON UPDATE NO ACTION ON DELETE NO ACTION;
ALTER TABLE "reservations"
ADD FOREIGN KEY("vehicle_id") REFERENCES "vehicles"("vehicle_id")
ON UPDATE NO ACTION ON DELETE NO ACTION;
ALTER TABLE "reservations"
ADD FOREIGN KEY("charger_id") REFERENCES "chargers"("charger_id")
ON UPDATE NO ACTION ON DELETE NO ACTION;
ALTER TABLE "charging_sessions"
ADD FOREIGN KEY("user_id") REFERENCES "users"("user_id")
ON UPDATE NO ACTION ON DELETE NO ACTION;
ALTER TABLE "charging_sessions"
ADD FOREIGN KEY("vehicle_id") REFERENCES "vehicles"("vehicle_id")
ON UPDATE NO ACTION ON DELETE NO ACTION;
ALTER TABLE "charging_sessions"
ADD FOREIGN KEY("charger_id") REFERENCES "chargers"("charger_id")
ON UPDATE NO ACTION ON DELETE NO ACTION;
ALTER TABLE "charging_sessions"
ADD FOREIGN KEY("reservation_id") REFERENCES "reservations"("reservation_id")
ON UPDATE NO ACTION ON DELETE NO ACTION;
ALTER TABLE "payments"
ADD FOREIGN KEY("session_id") REFERENCES "charging_sessions"("session_id")
ON UPDATE NO ACTION ON DELETE NO ACTION;
ALTER TABLE "station_reviews"
ADD FOREIGN KEY("user_id") REFERENCES "users"("user_id")
ON UPDATE NO ACTION ON DELETE NO ACTION;
ALTER TABLE "station_reviews"
ADD FOREIGN KEY("station_id") REFERENCES "stations"("station_id")
ON UPDATE NO ACTION ON DELETE NO ACTION;
ALTER TABLE "trips"
ADD FOREIGN KEY("vehicle_id") REFERENCES "vehicles"("vehicle_id")
ON UPDATE NO ACTION ON DELETE NO ACTION;
ALTER TABLE "trip_stops"
ADD FOREIGN KEY("trip_id") REFERENCES "trips"("trip_id")
ON UPDATE NO ACTION ON DELETE NO ACTION;
ALTER TABLE "trip_stops"
ADD FOREIGN KEY("station_id") REFERENCES "stations"("station_id")
ON UPDATE NO ACTION ON DELETE NO ACTION;