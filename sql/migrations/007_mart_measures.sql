BEGIN;

ALTER TABLE mart.zone_hour_demand
    ADD COLUMN IF NOT EXISTS eligible_fare_sum numeric(18,2) NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS eligible_fare_count bigint NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS duration_sum_seconds numeric(20,0) NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS duration_count bigint NOT NULL DEFAULT 0;

CREATE OR REPLACE FUNCTION mart.refresh_trip_measures(p_month date)
RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    UPDATE mart.zone_hour_demand AS m
    SET eligible_fare_sum = 0,
        eligible_fare_count = 0,
        duration_sum_seconds = 0,
        duration_count = 0
    WHERE m.source_month = p_month;

    UPDATE mart.zone_hour_demand AS m
    SET eligible_fare_sum = t.eligible_fare_sum,
        eligible_fare_count = t.eligible_fare_count,
        duration_sum_seconds = t.duration_sum_seconds,
        duration_count = t.duration_count
    FROM (
        SELECT
            hour_start_utc,
            pickup_zone_key,
            coalesce(sum(fare_amount) FILTER (WHERE fare_amount >= 0), 0)
                AS eligible_fare_sum,
            count(fare_amount) FILTER (WHERE fare_amount >= 0)
                AS eligible_fare_count,
            coalesce(sum(duration_seconds), 0) AS duration_sum_seconds,
            count(duration_seconds) AS duration_count
        FROM dwh.fact_trip
        WHERE source_month = p_month
        GROUP BY hour_start_utc, pickup_zone_key
    ) AS t
    WHERE m.source_month = p_month
      AND m.hour_start_utc = t.hour_start_utc
      AND m.pickup_zone_key = t.pickup_zone_key;
END;
$$;

INSERT INTO ops.schema_migration (version)
VALUES ('007_mart_measures')
ON CONFLICT (version) DO NOTHING;

COMMIT;
