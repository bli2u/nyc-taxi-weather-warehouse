# Dashboard KPIs

All trip counts describe recorded Yellow Taxi pickups. They do not measure
ride requests that did not become trips. Weather is one city-wide estimate.

## Recorded trips

For a month, use `sum(trip_count)` from `mart.zone_hour_demand` plus
`sum(trip_count)` from `mart.unmapped_zone_hour`. This must equal the count
in `dwh.fact_trip`. Map visuals use only mappable zones and disclose the
unmapped count separately.

## Signed total amount

Use `sum(signed_total_amount)` across the same two mart tables. Preserve
negative adjustments. Compare with `sum(total_amount)` in `dwh.fact_trip`.

## Eligible average fare

For a mappable zone and selected hours:

`sum(eligible_fare_sum) / nullif(sum(eligible_fare_count), 0)`

Only non-NULL `fare_amount >= 0` contributes. The denominator is the count
of eligible fares, not the count of trips. A zero denominator displays N/A.

## Average trip duration

`sum(duration_sum_seconds) / nullif(sum(duration_count), 0) / 60`

The result is minutes. The denominator counts non-NULL durations.

## Wet versus dry recorded pickups

Filter to one month, pickup zone, local weekday, and local hour. Query
`mart.wet_dry_comparison`: wet rate is wet trips / wet observed hours;
dry rate is dry trips / dry observed hours. The displayed percentage is
`100 * (wet_rate - dry_rate) / dry_rate`. If either class has no observed
hours, or dry rate is zero, display N/A. Zero-trip hours remain in the
denominator. This is a descriptive comparison, not a causal estimate.

## City rain

Read `sum(rain_mm)` directly from `dwh.fact_weather_hour` for the
`central_park` site and selected hours. Do not sum rain from a trip join
or zone grid: one city weather observation appears in multiple rows there.
January 2024 has 744 observations and 117.90 mm in the current source.
