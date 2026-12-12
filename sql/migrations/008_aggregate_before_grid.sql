BEGIN;

CREATE OR REPLACE FUNCTION mart.refresh_month(p_month date)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    expected_trips bigint;
    actual_trips bigint;
    expected_amount numeric;
    actual_amount numeric;
    expected_grid bigint;
    actual_grid bigint;
BEGIN
    DELETE FROM mart.zone_hour_demand WHERE source_month = p_month;
    DELETE FROM mart.unmapped_zone_hour WHERE source_month = p_month;

    INSERT INTO mart.zone_hour_demand
        (source_month, hour_start_utc, pickup_zone_key,
         trip_count, signed_total_amount,
         eligible_fare_sum, eligible_fare_count,
         duration_sum_seconds, duration_count)
    SELECT p_month, h.hour_start_utc, z.zone_key,
           coalesce(t.trip_count, 0),
           coalesce(t.signed_total_amount, 0),
           coalesce(t.eligible_fare_sum, 0),
           coalesce(t.eligible_fare_count, 0),
           coalesce(t.duration_sum_seconds, 0),
           coalesce(t.duration_count, 0)
    FROM dwh.fact_weather_hour h
    CROSS JOIN dwh.dim_zone z
    LEFT JOIN (
        SELECT hour_start_utc, pickup_zone_key,
               count(*) AS trip_count,
               coalesce(sum(total_amount), 0) AS signed_total_amount,
               coalesce(sum(fare_amount) FILTER (WHERE fare_amount >= 0), 0)
                   AS eligible_fare_sum,
               count(fare_amount) FILTER (WHERE fare_amount >= 0)
                   AS eligible_fare_count,
               coalesce(sum(duration_seconds), 0) AS duration_sum_seconds,
               count(duration_seconds) AS duration_count
        FROM dwh.fact_trip
        WHERE source_month = p_month
        GROUP BY hour_start_utc, pickup_zone_key
    ) t ON t.hour_start_utc = h.hour_start_utc
       AND t.pickup_zone_key = z.zone_key
    WHERE h.source_month = p_month
      AND h.site_key = 'central_park'
      AND z.is_mappable
    ORDER BY h.hour_start_utc, z.zone_key;

    INSERT INTO mart.unmapped_zone_hour
        (source_month, hour_start_utc, pickup_zone_key,
         trip_count, signed_total_amount)
    SELECT
        p_month, t.hour_start_utc, t.pickup_zone_key,
        count(*), coalesce(sum(t.total_amount), 0)
    FROM dwh.fact_trip AS t
    JOIN dwh.dim_zone AS z ON z.zone_key = t.pickup_zone_key
    WHERE t.source_month = p_month
      AND NOT z.is_mappable
    GROUP BY t.hour_start_utc, t.pickup_zone_key;

    SELECT count(*), coalesce(sum(total_amount), 0)
    INTO expected_trips, expected_amount
    FROM dwh.fact_trip WHERE source_month = p_month;

    SELECT coalesce(sum(trip_count), 0),
           coalesce(sum(signed_total_amount), 0)
    INTO actual_trips, actual_amount
    FROM (
        SELECT trip_count, signed_total_amount
        FROM mart.zone_hour_demand WHERE source_month = p_month
        UNION ALL
        SELECT trip_count, signed_total_amount
        FROM mart.unmapped_zone_hour WHERE source_month = p_month
    ) AS all_zones;

    SELECT
        (SELECT count(*) FROM dwh.fact_weather_hour
         WHERE source_month = p_month AND site_key = 'central_park')
        *
        (SELECT count(*) FROM dwh.dim_zone WHERE is_mappable)
    INTO expected_grid;

    SELECT count(*) INTO actual_grid
    FROM mart.zone_hour_demand WHERE source_month = p_month;

    IF actual_trips <> expected_trips
       OR actual_amount <> expected_amount
       OR actual_grid <> expected_grid THEN
        RAISE EXCEPTION
          'Mart reconciliation failed for %: trips %/% amount %/% grid %/%',
          p_month, actual_trips, expected_trips,
          actual_amount, expected_amount, actual_grid, expected_grid;
    END IF;
END;
$$;

INSERT INTO ops.schema_migration (version)
VALUES ('008_aggregate_before_grid')
ON CONFLICT (version) DO NOTHING;

COMMIT;
