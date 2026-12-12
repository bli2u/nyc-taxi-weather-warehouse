BEGIN;

INSERT INTO dwh.dim_zone
    (zone_key, zone_name, borough, is_mappable, lookup_version)
VALUES
    (1, 'Fixture A', 'Test', true, 'fixture'),
    (264, 'Fixture B', 'Test', false, 'fixture');

INSERT INTO dwh.dim_hour
    (hour_start_utc, local_date, local_hour, iso_weekday,
     month_start_local, utc_offset_minutes)
VALUES
    ('2024-01-08 13:00+00', '2024-01-08', 8, 1, '2024-01-01', -300),
    ('2024-01-15 13:00+00', '2024-01-15', 8, 1, '2024-01-01', -300),
    ('2024-01-22 13:00+00', '2024-01-22', 8, 1, '2024-01-01', -300);

INSERT INTO dwh.fact_weather_hour
    (site_key, hour_start_utc, source_month, temperature_c,
     rain_mm, precip_mm, snow_cm, weather_class,
     rain_observed_at_utc, temperature_observed_at_utc, build_id)
VALUES
    ('central_park', '2024-01-08 13:00+00', '2024-01-01',
     5, 2, 2, 0, 'wet', '2024-01-08 14:00+00', '2024-01-08 13:00+00', 'fixture'),
    ('central_park', '2024-01-15 13:00+00', '2024-01-01',
     5, 0, 0, 0, 'dry', '2024-01-15 14:00+00', '2024-01-15 13:00+00', 'fixture'),
    ('central_park', '2024-01-22 13:00+00', '2024-01-01',
     5, 0, 0, 0, 'dry', '2024-01-22 14:00+00', '2024-01-22 13:00+00', 'fixture');

INSERT INTO dwh.fact_trip
    (source_month, source_hash, row_group, row_in_group, build_id,
     pickup_zone_key, dropoff_zone_key, payment_key,
     pickup_utc, dropoff_utc, hour_start_utc,
     duration_seconds, fare_amount, total_amount)
SELECT
    DATE '2024-01-01', repeat('a', 64), 0, v.id, 'fixture',
    v.zone_key, 1, 1,
    v.pickup_at, v.pickup_at + interval '10 minutes', v.pickup_at,
    600, v.amount, v.amount
FROM (VALUES
    (1, 1, '2024-01-08 13:00+00'::timestamptz, 15::numeric),
    (2, 1, '2024-01-08 13:00+00'::timestamptz, 15::numeric),
    (3, 1, '2024-01-22 13:00+00'::timestamptz, 25::numeric),
    (4, 1, '2024-01-22 13:00+00'::timestamptz, 25::numeric),
    (5, 264, '2024-01-08 13:00+00'::timestamptz, 10::numeric)
) AS v(id, zone_key, pickup_at, amount);

SELECT mart.refresh_month(DATE '2024-01-01');
SELECT mart.refresh_trip_measures(DATE '2024-01-01');

DO $$
DECLARE
    result record;
    zero_hours bigint;
    unmapped bigint;
    city_rain numeric;
BEGIN
    SELECT * INTO result
    FROM mart.wet_dry_comparison
    WHERE source_month = DATE '2024-01-01'
      AND pickup_zone_key = 1
      AND iso_weekday = 1 AND local_hour = 8;

    SELECT count(*) INTO zero_hours
    FROM mart.zone_hour_demand
    WHERE source_month = DATE '2024-01-01' AND trip_count = 0;

    SELECT coalesce(sum(trip_count), 0) INTO unmapped
    FROM mart.unmapped_zone_hour
    WHERE source_month = DATE '2024-01-01';

    SELECT sum(rain_mm) INTO city_rain
    FROM dwh.fact_weather_hour
    WHERE source_month = DATE '2024-01-01';

    IF result.wet_hours IS DISTINCT FROM 1
       OR result.dry_hours IS DISTINCT FROM 2
       OR result.wet_trips IS DISTINCT FROM 2
       OR result.dry_trips IS DISTINCT FROM 2
       OR result.pct_change IS DISTINCT FROM 100
       OR zero_hours IS DISTINCT FROM 1
       OR unmapped IS DISTINCT FROM 1
       OR city_rain IS DISTINCT FROM 2 THEN
        RAISE EXCEPTION 'Production mart fixture failed';
    END IF;

    RAISE NOTICE 'PRODUCTION_MART_FIXTURE=PASS';
END $$;

ROLLBACK;
