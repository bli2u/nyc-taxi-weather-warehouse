BEGIN;

CREATE TABLE IF NOT EXISTS mart.zone_hour_demand (
    source_month date NOT NULL,
    hour_start_utc timestamptz NOT NULL,
    pickup_zone_key integer NOT NULL,
    trip_count bigint NOT NULL CHECK (trip_count >= 0),
    signed_total_amount numeric(18,2) NOT NULL,
    PRIMARY KEY (source_month, hour_start_utc, pickup_zone_key),
    FOREIGN KEY (hour_start_utc) REFERENCES dwh.dim_hour(hour_start_utc),
    FOREIGN KEY (pickup_zone_key) REFERENCES dwh.dim_zone(zone_key)
);

CREATE TABLE IF NOT EXISTS mart.unmapped_zone_hour (
    source_month date NOT NULL,
    hour_start_utc timestamptz NOT NULL,
    pickup_zone_key integer NOT NULL,
    trip_count bigint NOT NULL CHECK (trip_count > 0),
    signed_total_amount numeric(18,2) NOT NULL,
    PRIMARY KEY (source_month, hour_start_utc, pickup_zone_key)
);

CREATE OR REPLACE VIEW mart.zone_hour_weather AS
SELECT
    z.source_month,
    z.hour_start_utc,
    z.pickup_zone_key,
    dz.zone_name,
    dz.borough,
    z.trip_count,
    z.signed_total_amount,
    w.weather_class,
    w.temperature_c,
    w.rain_mm,
    w.precip_mm
FROM mart.zone_hour_demand AS z
JOIN dwh.dim_zone AS dz ON dz.zone_key = z.pickup_zone_key
JOIN dwh.fact_weather_hour AS w
  ON w.source_month = z.source_month
 AND w.hour_start_utc = z.hour_start_utc
 AND w.site_key = 'central_park';

INSERT INTO ops.schema_migration (version)
VALUES ('004_marts')
ON CONFLICT (version) DO NOTHING;

COMMIT;
