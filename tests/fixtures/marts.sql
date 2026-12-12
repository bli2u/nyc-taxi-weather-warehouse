BEGIN;

CREATE TEMP TABLE fixture_hour (
    hour_start_utc timestamptz PRIMARY KEY,
    weather_class text NOT NULL,
    rain_mm numeric NOT NULL
) ON COMMIT DROP;

CREATE TEMP TABLE fixture_trip (
    trip_id integer PRIMARY KEY,
    pickup_zone text NOT NULL,
    hour_start_utc timestamptz,
    total_amount numeric NOT NULL
) ON COMMIT DROP;

INSERT INTO fixture_hour VALUES
    ('2024-01-08 13:00+00', 'wet', 2),
    ('2024-01-15 13:00+00', 'dry', 0),
    ('2024-01-22 13:00+00', 'dry', 0);

INSERT INTO fixture_trip VALUES
    (1, 'A', '2024-01-08 13:00+00', 15),
    (2, 'A', '2024-01-08 13:00+00', 15),
    (3, 'A', '2024-01-22 13:00+00', 25),
    (4, 'A', '2024-01-22 13:00+00', 25),
    (5, 'B', '2024-01-08 13:00+00', 10),
    (6, 'A', NULL, 999);

DO $$
DECLARE
    raw_count integer;
    accepted_count integer;
    quarantined_count integer;
    accepted_amount numeric;
    a_trips integer;
    a_amount numeric;
    wet_hours integer;
    dry_hours integer;
    wet_trips integer;
    dry_trips integer;
    pct_change numeric;
    city_rain numeric;
BEGIN
    SELECT count(*),
           count(*) FILTER (WHERE hour_start_utc IS NOT NULL),
           count(*) FILTER (WHERE hour_start_utc IS NULL),
           sum(total_amount) FILTER (WHERE hour_start_utc IS NOT NULL)
    INTO raw_count, accepted_count, quarantined_count, accepted_amount
    FROM fixture_trip;

    SELECT count(*), sum(total_amount)
    INTO a_trips, a_amount
    FROM fixture_trip
    WHERE pickup_zone = 'A' AND hour_start_utc IS NOT NULL;

    SELECT
        count(*) FILTER (WHERE h.weather_class = 'wet'),
        count(*) FILTER (WHERE h.weather_class = 'dry'),
        coalesce(sum(x.trips) FILTER (WHERE h.weather_class = 'wet'), 0),
        coalesce(sum(x.trips) FILTER (WHERE h.weather_class = 'dry'), 0)
    INTO wet_hours, dry_hours, wet_trips, dry_trips
    FROM fixture_hour AS h
    LEFT JOIN LATERAL (
        SELECT count(*) AS trips
        FROM fixture_trip AS t
        WHERE t.pickup_zone = 'A'
          AND t.hour_start_utc = h.hour_start_utc
    ) AS x ON true;

    pct_change := 100 * (
        wet_trips::numeric / wet_hours
        - dry_trips::numeric / dry_hours
    ) / NULLIF(dry_trips::numeric / dry_hours, 0);

    SELECT sum(rain_mm) INTO city_rain FROM fixture_hour;

    IF (raw_count, accepted_count, quarantined_count, accepted_amount)
       IS DISTINCT FROM (6, 5, 1, 90)
       OR (a_trips, a_amount) IS DISTINCT FROM (4, 80)
       OR (wet_hours, dry_hours, wet_trips, dry_trips)
          IS DISTINCT FROM (1, 2, 2, 2)
       OR pct_change IS DISTINCT FROM 100
       OR city_rain IS DISTINCT FROM 2 THEN
        RAISE EXCEPTION 'Mart fixture failed';
    END IF;

    RAISE NOTICE 'MART_FIXTURE=PASS; A=4 trips/$80; wet=2/h; dry=1/h; change=+100%%; city_rain=2mm';
END $$;

ROLLBACK;
