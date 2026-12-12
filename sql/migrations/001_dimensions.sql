BEGIN;

CREATE SCHEMA IF NOT EXISTS dwh;
CREATE SCHEMA IF NOT EXISTS ops;
CREATE SCHEMA IF NOT EXISTS mart;

CREATE TABLE IF NOT EXISTS ops.schema_migration (
    version text PRIMARY KEY,
    applied_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS dwh.dim_zone (
    zone_key integer PRIMARY KEY,
    zone_name text NOT NULL,
    borough text NOT NULL,
    service_zone text,
    is_mappable boolean NOT NULL DEFAULT false,
    lookup_version text NOT NULL
);

CREATE TABLE IF NOT EXISTS dwh.dim_hour (
    hour_start_utc timestamptz PRIMARY KEY,
    local_date date NOT NULL,
    local_hour smallint NOT NULL CHECK (local_hour BETWEEN 0 AND 23),
    iso_weekday smallint NOT NULL CHECK (iso_weekday BETWEEN 1 AND 7),
    month_start_local date NOT NULL,
    utc_offset_minutes smallint NOT NULL
);

CREATE TABLE IF NOT EXISTS dwh.dim_weather_site (
    site_key text PRIMARY KEY,
    site_name text NOT NULL,
    requested_latitude numeric(9,6) NOT NULL,
    requested_longitude numeric(9,6) NOT NULL,
    weather_model text NOT NULL,
    coverage_note text NOT NULL
);

CREATE TABLE IF NOT EXISTS dwh.dim_payment (
    payment_key integer PRIMARY KEY,
    payment_code integer UNIQUE,
    payment_name text NOT NULL
);

INSERT INTO dwh.dim_zone
    (zone_key, zone_name, borough, service_zone, is_mappable, lookup_version)
VALUES (0, 'Unknown', 'Unknown', NULL, false, 'system')
ON CONFLICT (zone_key) DO NOTHING;

INSERT INTO dwh.dim_weather_site
    (site_key, site_name, requested_latitude, requested_longitude,
     weather_model, coverage_note)
VALUES (
    'central_park', 'Central Park city weather',
    40.781200, -73.966500, 'era5',
    'One city-wide weather estimate for every taxi zone'
)
ON CONFLICT (site_key) DO NOTHING;

INSERT INTO dwh.dim_payment (payment_key, payment_code, payment_name)
VALUES
    (-1, NULL, 'Unknown or missing code'),
    (0, 0, 'Flex fare trip'),
    (1, 1, 'Credit card'),
    (2, 2, 'Cash'),
    (3, 3, 'No charge'),
    (4, 4, 'Dispute'),
    (5, 5, 'Unknown'),
    (6, 6, 'Voided trip')
ON CONFLICT (payment_key) DO NOTHING;

INSERT INTO ops.schema_migration (version)
VALUES ('001_dimensions')
ON CONFLICT (version) DO NOTHING;

COMMIT;
