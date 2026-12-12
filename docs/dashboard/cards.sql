-- Each section is a separate Metabase SQL question.
-- month: Date; zone/weather: Text; all optional.

-- Total Accepted Trips (Number)
SELECT sum(accepted_rows) AS total_trips FROM ops.published_month
WHERE true [[AND source_month={{month}}]];

-- Signed Total Amount (USD Number)
SELECT sum(signed_total_amount) AS total_amount FROM ops.published_month
WHERE true [[AND source_month={{month}}]];

-- Weather Coverage Hours (Number)
SELECT count(*) AS weather_hours FROM dwh.fact_weather_hour
WHERE site_key='central_park' [[AND source_month={{month}}]];

-- City Rainfall (mm) (Number)
SELECT sum(rain_mm) AS city_rain_mm FROM dwh.fact_weather_hour
WHERE site_key='central_park' [[AND source_month={{month}}]];

-- Hourly Taxi Demand (two axes: trips left, rain_mm right)
WITH trips_by_hour AS (
    SELECT source_month,hour_start_utc,sum(trip_count) AS trips
    FROM (
        SELECT source_month,hour_start_utc,trip_count FROM mart.zone_hour_demand
        UNION ALL
        SELECT source_month,hour_start_utc,trip_count FROM mart.unmapped_zone_hour
    ) t
    GROUP BY source_month,hour_start_utc
)
SELECT w.hour_start_utc,coalesce(t.trips,0) AS trips,w.rain_mm
FROM dwh.fact_weather_hour w
LEFT JOIN trips_by_hour t
 ON t.source_month=w.source_month AND t.hour_start_utc=w.hour_start_utc
WHERE w.site_key='central_park'
[[AND w.source_month={{month}}]]
ORDER BY w.hour_start_utc;

-- Wet vs Dry — Hourly Demand (Table)
SELECT z.zone_name,c.iso_weekday,c.local_hour,c.wet_hours,c.dry_hours,
 round(c.wet_trips::numeric/nullif(c.wet_hours,0),2) AS wet_trips_per_hour,
 round(c.dry_trips::numeric/nullif(c.dry_hours,0),2) AS dry_trips_per_hour,
 round(c.pct_change::numeric,2) AS pct_change
FROM mart.wet_dry_comparison c
JOIN dwh.dim_zone z ON z.zone_key=c.pickup_zone_key
WHERE true [[AND c.source_month={{month}}]]
[[AND c.pickup_zone_key=CAST({{zone}} AS integer)]]
ORDER BY z.zone_name,c.iso_weekday,c.local_hour;

-- Taxi Demand by Zone (Region map)
SELECT m.pickup_zone_key AS location_id,sum(m.trip_count) AS trips
FROM mart.zone_hour_demand m
JOIN dwh.fact_weather_hour w ON w.hour_start_utc=m.hour_start_utc
 AND w.source_month=m.source_month AND w.site_key='central_park'
WHERE true [[AND m.source_month={{month}}]]
[[AND m.pickup_zone_key=CAST({{zone}} AS integer)]]
[[AND w.weather_class={{weather}}]]
GROUP BY m.pickup_zone_key ORDER BY m.pickup_zone_key;

-- Trips Outside Map (Number)
SELECT coalesce(sum(u.trip_count),0) AS unmapped_trips
FROM mart.unmapped_zone_hour u
JOIN dwh.fact_weather_hour w ON w.hour_start_utc=u.hour_start_utc
 AND w.source_month=u.source_month AND w.site_key='central_park'
WHERE true [[AND u.source_month={{month}}]]
[[AND u.pickup_zone_key=CAST({{zone}} AS integer)]]
[[AND w.weather_class={{weather}}]];

-- Mapped Zones — Average Fare & Duration (Table)
SELECT round(sum(m.eligible_fare_sum)/nullif(sum(m.eligible_fare_count),0),2)
 AS avg_eligible_fare_usd,
 round(sum(m.duration_sum_seconds)::numeric/nullif(sum(m.duration_count),0)/60,2)
 AS avg_duration_minutes
FROM mart.zone_hour_demand m
JOIN dwh.fact_weather_hour w ON w.hour_start_utc=m.hour_start_utc
 AND w.source_month=m.source_month AND w.site_key='central_park'
WHERE true [[AND m.source_month={{month}}]]
[[AND m.pickup_zone_key=CAST({{zone}} AS integer)]]
[[AND w.weather_class={{weather}}]];

-- Published Data Quality (Table)
SELECT p.source_month,p.accepted_rows,p.quarantined_rows,
 (SELECT count(*) FROM dwh.fact_weather_hour w
  WHERE w.source_month=p.source_month AND w.site_key='central_park') AS weather_hours,
 (SELECT max(q.checked_at) FROM ops.quality_result q
  WHERE q.run_id=p.run_id AND q.passed) AS last_passed_check,
 p.published_at
FROM ops.published_month p WHERE true [[AND p.source_month={{month}}]]
ORDER BY p.source_month DESC;
