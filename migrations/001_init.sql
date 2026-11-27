CREATE TABLE IF NOT EXISTS meters (meter_id text PRIMARY KEY, feeder text NOT NULL, location text, created_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS meter_readings (meter_id text NOT NULL REFERENCES meters(meter_id), reading_type text NOT NULL, ts timestamptz NOT NULL, value double precision NOT NULL, unit text NOT NULL, quality text NOT NULL, is_late boolean NOT NULL DEFAULT false, source_id text NOT NULL, flow_id text NOT NULL, ingested_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY(meter_id,reading_type,ts));
CREATE INDEX IF NOT EXISTS meter_readings_ts_idx ON meter_readings(ts);
CREATE TABLE IF NOT EXISTS schema_migrations (filename text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now());
