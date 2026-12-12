BEGIN;

CREATE OR REPLACE VIEW mart.weather_comparison AS
SELECT
    z.source_month,
    z.pickup_zone_key,
    h.iso_weekday,
    h.local_hour,
    w.weather_class,
    count(*) AS observed_hours,
    sum(z.trip_count) AS trips,
    sum(z.trip_count)::numeric / NULLIF(count(*), 0) AS trips_per_hour
FROM mart.zone_hour_demand AS z
JOIN dwh.dim_hour AS h
  ON h.hour_start_utc = z.hour_start_utc
JOIN dwh.fact_weather_hour AS w
  ON w.hour_start_utc = z.hour_start_utc
 AND w.source_month = z.source_month
 AND w.site_key = 'central_park'
GROUP BY
    z.source_month, z.pickup_zone_key,
    h.iso_weekday, h.local_hour, w.weather_class;

CREATE OR REPLACE VIEW mart.wet_dry_comparison AS
SELECT
    source_month,
    pickup_zone_key,
    iso_weekday,
    local_hour,
    max(observed_hours) FILTER (WHERE weather_class = 'wet') AS wet_hours,
    max(trips) FILTER (WHERE weather_class = 'wet') AS wet_trips,
    max(observed_hours) FILTER (WHERE weather_class = 'dry') AS dry_hours,
    max(trips) FILTER (WHERE weather_class = 'dry') AS dry_trips,
    max(trips_per_hour) FILTER (WHERE weather_class = 'wet') AS wet_rate,
    max(trips_per_hour) FILTER (WHERE weather_class = 'dry') AS dry_rate,
    100 * (
        max(trips_per_hour) FILTER (WHERE weather_class = 'wet')
        - max(trips_per_hour) FILTER (WHERE weather_class = 'dry')
    ) / NULLIF(
        max(trips_per_hour) FILTER (WHERE weather_class = 'dry'), 0
    ) AS pct_change
FROM mart.weather_comparison
WHERE weather_class IN ('wet', 'dry')
GROUP BY source_month, pickup_zone_key, iso_weekday, local_hour;

INSERT INTO ops.schema_migration (version)
VALUES ('006_weather_comparison')
ON CONFLICT (version) DO NOTHING;

COMMIT;
