import csv
import io
import json
import os
import shutil
import sys
import uuid
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo

import psycopg2
import pyarrow.parquet as pq
from psycopg2.extras import execute_values

sys.path.insert(0, "/opt/airflow")
from src.warehouse.dimensions import load_dimensions


LAKE = Path(os.environ.get("WAREHOUSE_LAKE", "/lake"))
COLUMNS = (
    "source_month", "source_hash", "row_group", "row_in_group", "build_id",
    "pickup_zone_key", "dropoff_zone_key", "pickup_zone_code_raw",
    "dropoff_zone_code_raw", "payment_key", "payment_code_raw",
    "pickup_local_wall", "dropoff_local_wall", "pickup_utc", "dropoff_utc",
    "hour_start_utc", "distance_miles", "duration_seconds",
    "fare_amount", "total_amount", "zero_distance", "zero_duration",
)


def silver_input(month):
    root = LAKE / "silver/trips" / f"source_month={month}"
    pointer = json.loads((root / "published.json").read_text())
    folder = Path(pointer["path"])
    manifest = json.loads((folder / "_manifest.json").read_text())
    return folder, manifest


def stage_trips(cursor, folder, month):
    copy_sql = (
        "COPY stage_trip (" + ", ".join(COLUMNS)
        + ") FROM STDIN WITH (FORMAT CSV, NULL '\\N')"
    )
    count = 0
    for file in sorted(folder.glob("*.parquet")):
        parquet = pq.ParquetFile(file)
        for batch in parquet.iter_batches(batch_size=20_000):
            values = {
                name: batch.column(batch.schema.names.index(name)).to_pylist()
                for name in batch.schema.names
            }
            buffer = io.StringIO()
            writer = csv.writer(buffer, lineterminator="\n")
            for index in range(batch.num_rows):
                code = values["payment_code_raw"][index]
                payment_key = int(code) if code in range(7) else -1
                row = {
                    **{name: column[index] for name, column in values.items()},
                    "source_month": f"{month}-01",
                    "payment_key": payment_key,
                }
                writer.writerow([
                    r"\N" if row.get(column) is None else row[column]
                    for column in COLUMNS
                ])
            buffer.seek(0)
            cursor.copy_expert(copy_sql, buffer)
            count += batch.num_rows
            if count % 500_000 < batch.num_rows:
                print(f"COPIED_TRIPS={count}", flush=True)
    return count


def load(month):
    month_date = date.fromisoformat(month + "-01")
    try:
        folder, trip_manifest = silver_input(month)
    except FileNotFoundError as exc:
        with psycopg2.connect(
            host="postgres",
            dbname=os.environ.get("WAREHOUSE_DB_NAME", "warehouse"),
            user="warehouse_user",
            password=os.environ["WAREHOUSE_DB_PASSWORD"],
        ) as waiting_connection:
            with waiting_connection.cursor() as waiting_cursor:
                waiting_cursor.execute(
                    "INSERT INTO ops.pipeline_run "
                    "(run_id,source_month,build_id,status,finished_at,error_message) "
                    "VALUES (%s,%s,%s,'waiting_source',now(),%s)",
                    (str(uuid.uuid4()), month_date, "pending_source", str(exc)[:1000]),
                )
        print(f"WAITING_SOURCE={month}", flush=True)
        raise
    weather_files = list(
        (LAKE / "silver/weather" / f"source_month={month}")
        .glob("build=*/weather.parquet")
    )
    selected_hash = os.environ.get("WEATHER_SOURCE_SHA256")
    if not selected_hash or len(selected_hash) != 64:
        raise ValueError("WEATHER_SOURCE_SHA256 must be a 64-character hash")
    weather_files = [
        path for path in weather_files
        if json.loads((path.parent / "manifest.json").read_text())[
            "source_hash"
        ] == selected_hash
    ]
    if len(weather_files) != 1:
        raise ValueError("Expected one Silver build for selected weather hash")
    weather_file = weather_files[0]
    weather_manifest = json.loads(
        (weather_file.parent / "manifest.json").read_text()
    )
    weather_raw_files = list(
        (LAKE / "bronze/weather/site=central_park" / f"month={month}")
        .glob("sha256=*/manifest.json")
    )
    taxi_raw_files = list(
        (LAKE / "bronze/taxi/yellow" / f"month={month}")
        .glob("sha256=*/manifest.json")
    )
    weather_raw_files = [
        path for path in weather_raw_files
        if path.parent.name == f"sha256={selected_hash}"
    ]
    if len(weather_raw_files) != 1 or len(taxi_raw_files) != 1:
        raise ValueError("Expected one selected weather and one taxi manifest")
    weather_raw = json.loads(weather_raw_files[0].read_text())
    taxi_raw = json.loads(taxi_raw_files[0].read_text())
    run_id = str(uuid.uuid4())

    dbname = os.environ.get("WAREHOUSE_DB_NAME", "warehouse")
    fault = os.environ.get("WAREHOUSE_TEST_FAULT")
    if fault and dbname == "warehouse":
        raise ValueError("Fault injection requires an isolated warehouse database")
    connection = psycopg2.connect(
        host="postgres", dbname=dbname, user="warehouse_user",
        password=os.environ["WAREHOUSE_DB_PASSWORD"],
    )
    try:
        # Hold the month lock across both the publication check and the load.
        # It is released when the connection closes, including on failure.
        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT pg_advisory_lock(hashtext(%s))",
                ("taxi-" + month,),
            )
        with connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    "SELECT run_id, trip_build_id, weather_build_id "
                    "FROM ops.published_month WHERE source_month=%s",
                    (month_date,),
                )
                existing = cursor.fetchone()
                requested_builds = (
                    trip_manifest["build_id"], weather_manifest["build_id"]
                )
                force = os.environ.get("WAREHOUSE_FORCE_REBUILD") == "1"
                if existing and existing[1:] == requested_builds and not force:
                    print(f"ALREADY_PUBLISHED={month}")
                    return
                if existing:
                    expected_run = os.environ.get("EXPECTED_PUBLISHED_RUN_ID")
                    if expected_run != str(existing[0]):
                        raise ValueError(
                            f"Published version changed for {month}; "
                            "set EXPECTED_PUBLISHED_RUN_ID to the current run_id "
                            "for an intentional replacement"
                        )
                free = shutil.disk_usage(LAKE).free
                if free < 3 * 1024**3:
                    raise RuntimeError(f"Need at least 3 GiB free, have {free} bytes")
                cursor.execute(
                    "INSERT INTO ops.pipeline_run "
                    "(run_id, source_month, build_id, status, raw_rows, "
                    "accepted_rows, quarantined_rows) "
                    "VALUES (%s,%s,%s,'running',%s,%s,%s)",
                    (
                        run_id, month_date, trip_manifest["build_id"],
                        trip_manifest["raw_rows"],
                        trip_manifest["accepted_rows"],
                        trip_manifest["quarantined_rows"],
                    ),
                )

        try:
            with connection:
                with connection.cursor() as cursor:
                    cursor.execute("SET LOCAL TIME ZONE 'UTC'")
                    cursor.execute("SET LOCAL temp_tablespaces = taxi_temp")
                    zones, _ = load_dimensions(cursor, month, selected_hash)
                    cursor.execute(
                        "CREATE TEMP TABLE stage_trip "
                        "(LIKE dwh.fact_trip INCLUDING DEFAULTS) ON COMMIT DROP"
                    )
                    copied = stage_trips(cursor, folder, month)
                    if fault == "after_copy":
                        raise RuntimeError("TEST_FAULT=after_copy")
                    cursor.execute(
                        "SELECT count(*), coalesce(sum(total_amount),0), "
                        "count(total_amount) FROM stage_trip"
                    )
                    staged_count, staged_sum, non_null = cursor.fetchone()
                    if (
                        copied != staged_count
                        or staged_count != trip_manifest["accepted_rows"]
                        or staged_sum != Decimal(
                            trip_manifest["signed_total_amount"]
                        )
                        or non_null != trip_manifest["non_null_total_count"]
                        or (
                            trip_manifest["accepted_rows"]
                            + trip_manifest["quarantined_rows"]
                            != trip_manifest["raw_rows"]
                        )
                    ):
                        raise ValueError("Staging differs from Silver manifest")
                    if shutil.disk_usage(LAKE).free < 2 * 1024**3:
                        raise RuntimeError("Less than 2 GiB free after staging")

                    cursor.execute(
                        "DELETE FROM dwh.fact_trip WHERE source_month=%s",
                        (month_date,),
                    )
                    cursor.execute(
                        "DELETE FROM dwh.fact_weather_hour WHERE source_month=%s",
                        (month_date,),
                    )
                    cursor.execute(
                        "INSERT INTO dwh.fact_trip SELECT * FROM stage_trip"
                    )
                    if cursor.rowcount != staged_count:
                        raise ValueError("Fact trip insert count differs")
                    weather = pq.read_table(weather_file).to_pylist()
                    year, number = map(int, month.split("-"))
                    ny = ZoneInfo("America/New_York")
                    start = datetime(year, number, 1, tzinfo=ny).astimezone(timezone.utc)
                    end = datetime(
                        year + (number == 12), number % 12 + 1, 1, tzinfo=ny
                    ).astimezone(timezone.utc)
                    expected_hours = {
                        start + timedelta(hours=offset)
                        for offset in range(int((end - start).total_seconds() // 3600))
                    }
                    actual_hours = {record["hour_start_utc"] for record in weather}
                    if len(weather) != len(expected_hours) or actual_hours != expected_hours:
                        raise ValueError("Weather hours are missing or duplicated")
                    weather_values = [
                        (
                            "central_park", record["hour_start_utc"],
                            month_date, record["temperature_c"],
                            record["rain_mm"], record["precip_mm"],
                            record["snow_cm"], record["weather_class"],
                            record["rain_observed_at_utc"],
                            record["temperature_observed_at_utc"],
                            weather_manifest["build_id"],
                        )
                        for record in weather
                    ]
                    execute_values(
                        cursor,
                        "INSERT INTO dwh.fact_weather_hour "
                        "(site_key, hour_start_utc, source_month, "
                        "temperature_c, rain_mm, precip_mm, snow_cm, "
                        "weather_class, rain_observed_at_utc, "
                        "temperature_observed_at_utc, build_id) VALUES %s",
                        weather_values,
                        page_size=200,
                    )
                    cursor.execute(
                        "SELECT count(*), coalesce(sum(total_amount),0) "
                        "FROM dwh.fact_trip WHERE source_month=%s",
                        (month_date,),
                    )
                    actual_count, actual_sum = cursor.fetchone()
                    cursor.execute(
                        "SELECT count(*) FROM dwh.fact_weather_hour "
                        "WHERE source_month=%s", (month_date,)
                    )
                    actual_weather = cursor.fetchone()[0]
                    if (
                        actual_count != staged_count
                        or actual_sum != staged_sum
                        or actual_weather != weather_manifest["rows"]
                    ):
                        raise ValueError("Warehouse reconciliation failed")

                    cursor.execute(
                        "SELECT mart.refresh_month(%s)", (month_date,)
                    )
                    if fault == "before_commit":
                        raise RuntimeError("TEST_FAULT=before_commit")
                    inputs = [
                        (
                            "taxi_yellow", taxi_raw["sha256"], month_date,
                            taxi_raw["url"], taxi_raw["bytes"],
                            taxi_raw["rows"], str(taxi_raw_files[0]),
                        ),
                        (
                            "weather_era5", weather_raw["sha256"], month_date,
                            weather_raw["url"], weather_raw["bytes"],
                            weather_raw["response_hours"],
                            str(weather_raw_files[0]),
                        ),
                    ]
                    execute_values(
                        cursor,
                        "INSERT INTO ops.input_file "
                        "(source_kind,source_hash,source_month,source_url,"
                        "byte_count,row_count,manifest_path) VALUES %s "
                        "ON CONFLICT (source_kind,source_hash) DO NOTHING",
                        inputs,
                    )
                    cursor.execute(
                        "INSERT INTO ops.quality_result "
                        "(run_id,check_name,passed,expected_value,actual_value) "
                        "VALUES (%s,'trip_count_and_sum',true,%s,%s),"
                        "(%s,'weather_hour_count',true,%s,%s)",
                        (
                            run_id, str((staged_count, staged_sum)),
                            str((actual_count, actual_sum)),
                            run_id, str(weather_manifest["rows"]),
                            str(actual_weather),
                        ),
                    )
                    cursor.execute(
                        "INSERT INTO ops.published_month "
                        "(source_month,run_id,trip_build_id,weather_build_id,"
                        "trip_source_hash,weather_source_hash,accepted_rows,"
                        "quarantined_rows,signed_total_amount) "
                        "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s) "
                        "ON CONFLICT (source_month) DO UPDATE SET "
                        "run_id=EXCLUDED.run_id,"
                        "trip_build_id=EXCLUDED.trip_build_id,"
                        "weather_build_id=EXCLUDED.weather_build_id,"
                        "trip_source_hash=EXCLUDED.trip_source_hash,"
                        "weather_source_hash=EXCLUDED.weather_source_hash,"
                        "accepted_rows=EXCLUDED.accepted_rows,"
                        "quarantined_rows=EXCLUDED.quarantined_rows,"
                        "signed_total_amount=EXCLUDED.signed_total_amount,"
                        "published_at=now()",
                        (
                            month_date, run_id, trip_manifest["build_id"],
                            weather_manifest["build_id"],
                            trip_manifest["source_hash"],
                            weather_manifest["source_hash"],
                            staged_count, trip_manifest["quarantined_rows"],
                            staged_sum,
                        ),
                    )
                    cursor.execute(
                        "UPDATE ops.pipeline_run "
                        "SET status='published',finished_at=now() "
                        "WHERE run_id=%s", (run_id,),
                    )
            if fault == "after_commit":
                raise RuntimeError("TEST_FAULT=after_commit")
            print(f"PUBLISHED_MONTH={month}")
            print(f"FACT_TRIPS={actual_count}")
            print(f"FACT_WEATHER_HOURS={actual_weather}")
            print(f"SIGNED_TOTAL_AMOUNT={actual_sum}")
        except Exception as exc:
            if fault == "after_commit" and str(exc) == "TEST_FAULT=after_commit":
                raise
            with connection:
                with connection.cursor() as cursor:
                    cursor.execute(
                        "UPDATE ops.pipeline_run SET status='failed',"
                        "finished_at=now(),error_message=%s "
                        "WHERE run_id=%s",
                        (str(exc)[:1000], run_id),
                    )
            raise
    finally:
        connection.close()


if __name__ == "__main__":
    load(sys.argv[1])
