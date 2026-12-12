BEGIN;

CREATE TABLE IF NOT EXISTS dwh.fact_trip (
    source_month date NOT NULL,
    source_hash text NOT NULL CHECK (length(source_hash) = 64),
    row_group integer NOT NULL CHECK (row_group >= 0),
    row_in_group integer NOT NULL CHECK (row_in_group >= 0),
    build_id text NOT NULL,
    pickup_zone_key integer NOT NULL REFERENCES dwh.dim_zone(zone_key),
    dropoff_zone_key integer NOT NULL REFERENCES dwh.dim_zone(zone_key),
    pickup_zone_code_raw integer,
    dropoff_zone_code_raw integer,
    payment_key integer NOT NULL REFERENCES dwh.dim_payment(payment_key),
    payment_code_raw integer,
    pickup_local_wall timestamp,
    dropoff_local_wall timestamp,
    pickup_utc timestamptz NOT NULL,
    dropoff_utc timestamptz NOT NULL,
    hour_start_utc timestamptz NOT NULL REFERENCES dwh.dim_hour(hour_start_utc),
    distance_miles double precision,
    duration_seconds bigint NOT NULL CHECK (duration_seconds >= 0),
    fare_amount numeric(14,2),
    total_amount numeric(14,2),
    zero_distance boolean,
    zero_duration boolean,
    PRIMARY KEY (source_month, source_hash, row_group, row_in_group)
) PARTITION BY RANGE (source_month);

CREATE TABLE IF NOT EXISTS dwh.fact_trip_2024_01
    PARTITION OF dwh.fact_trip
    FOR VALUES FROM ('2024-01-01') TO ('2024-02-01');

CREATE TABLE IF NOT EXISTS dwh.fact_trip_2024_02
    PARTITION OF dwh.fact_trip
    FOR VALUES FROM ('2024-02-01') TO ('2024-03-01');

CREATE TABLE IF NOT EXISTS dwh.fact_trip_2024_03
    PARTITION OF dwh.fact_trip
    FOR VALUES FROM ('2024-03-01') TO ('2024-04-01');

CREATE INDEX IF NOT EXISTS fact_trip_pickup_hour_zone_idx
    ON dwh.fact_trip (hour_start_utc, pickup_zone_key);

CREATE TABLE IF NOT EXISTS dwh.fact_weather_hour (
    site_key text NOT NULL REFERENCES dwh.dim_weather_site(site_key),
    hour_start_utc timestamptz NOT NULL REFERENCES dwh.dim_hour(hour_start_utc),
    source_month date NOT NULL,
    temperature_c numeric(8,2),
    rain_mm numeric(10,2) NOT NULL CHECK (rain_mm >= 0),
    precip_mm numeric(10,2) NOT NULL CHECK (precip_mm >= 0),
    snow_cm numeric(10,2),
    weather_class text NOT NULL
        CHECK (weather_class IN ('wet', 'dry', 'other_precip', 'unknown')),
    rain_observed_at_utc timestamptz NOT NULL,
    temperature_observed_at_utc timestamptz NOT NULL,
    build_id text NOT NULL,
    PRIMARY KEY (site_key, hour_start_utc)
);

CREATE INDEX IF NOT EXISTS fact_weather_month_idx
    ON dwh.fact_weather_hour (source_month);

INSERT INTO ops.schema_migration (version)
VALUES ('002_facts')
ON CONFLICT (version) DO NOTHING;

COMMIT;
