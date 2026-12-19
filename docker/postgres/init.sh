#!/bin/bash
# Bases, rôles à privilèges minimaux, tables opérationnelles et schéma de service.
set -e
psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d postgres <<SQL
CREATE ROLE airflow LOGIN PASSWORD '$AIRFLOW_DB_PASSWORD';
CREATE ROLE superset LOGIN PASSWORD '$SUPERSET_DB_PASSWORD';
CREATE ROLE pipeline LOGIN PASSWORD '$PIPELINE_PASSWORD';
CREATE ROLE debezium LOGIN REPLICATION PASSWORD '$DEBEZIUM_PASSWORD';
CREATE ROLE bi_reader LOGIN PASSWORD '$BI_READER_PASSWORD';
CREATE DATABASE airflow OWNER airflow;
CREATE DATABASE superset OWNER superset;
CREATE DATABASE taxi;
SQL
psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d taxi <<'SQL'
CREATE SCHEMA ops;
CREATE SCHEMA serving AUTHORIZATION pipeline;
CREATE TABLE ops.trips_live (
  id bigserial PRIMARY KEY, vendor_id int, pickup_ts timestamp, dropoff_ts timestamp, passenger_count int,
  distance_mi numeric(10,2), pu_zone int, do_zone int, payment_type int, fare numeric(10,2), tip numeric(10,2),
  total numeric(10,2));
-- Chauffeurs FICTIFS : les données TLC n'en contiennent aucun.
CREATE TABLE ops.drivers (
  driver_id int PRIMARY KEY, full_name text NOT NULL, email text NOT NULL, phone text NOT NULL, licence_no text NOT NULL,
  birth_year int NOT NULL, home_zone int NOT NULL, status text NOT NULL CHECK (status IN ('available','busy','off')));
SELECT setseed(0.42);
INSERT INTO ops.drivers
SELECT i, (ARRAY['Alex','Sam','Noor','Maria','Chen','Omar','Lina','Ivan'])[1+floor(random()*8)::int] || ' Test' || i,
       'driver' || i || '@example.com', '555-' || lpad(i::text, 7, '0'), 'LIC' || lpad(i::text, 6, '0'),
       1955 + floor(random()*48)::int,
       -- 70 % de la flotte basée dans des zones à forte demande
       CASE WHEN random() < 0.7 THEN (ARRAY[161,162,163,164,170,186,230,234,236,237,48,68,79,107,132,138,142,239])[1+floor(random()*18)::int]
            ELSE 1 + floor(random()*263)::int END,
       (ARRAY['available','available','busy','off'])[1+floor(random()*4)::int]
FROM generate_series(1, 4000) i;
CREATE PUBLICATION taxi_pub FOR TABLE ops.trips_live, ops.drivers;

SET ROLE pipeline;
CREATE TABLE serving.rt_demand (zone_id int, pickup_hour timestamp, trips bigint, revenue double precision,
  avg_duration_min double precision, PRIMARY KEY (zone_id, pickup_hour));
CREATE TABLE serving.rt_metrics (batch_id bigint PRIMARY KEY, processed_at timestamptz DEFAULT now(), rows_in int,
  rows_rejected int, rows_duplicate int, rows_inserted int, latency_p50_s real, latency_p95_s real, event_ts timestamp);
CREATE TABLE serving.gdpr_log (subject_key text, erased_at timestamptz DEFAULT now());
RESET ROLE;

REVOKE ALL ON SCHEMA public FROM PUBLIC;
GRANT USAGE ON SCHEMA ops TO pipeline, debezium;
GRANT SELECT ON ALL TABLES IN SCHEMA ops TO debezium;
GRANT SELECT, INSERT ON ops.trips_live TO pipeline;
GRANT USAGE ON SEQUENCE ops.trips_live_id_seq TO pipeline;
GRANT SELECT (driver_id), UPDATE (status), DELETE ON ops.drivers TO pipeline;
-- La BI ne voit que `serving`, jamais `ops` (données personnelles)
GRANT USAGE ON SCHEMA serving TO bi_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA serving TO bi_reader;
ALTER DEFAULT PRIVILEGES FOR ROLE pipeline IN SCHEMA serving GRANT SELECT ON TABLES TO bi_reader;
SQL
