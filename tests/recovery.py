"""Small, isolated end-to-end recovery checks for the monthly publisher."""

import json
import os
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo

import psycopg2
import pyarrow as pa
import pyarrow.parquet as pq


ROOT = Path("/recovery")
MONTH = "2024-01"
DATE = "2024-01-01"
WEATHER_HASH = "b" * 64
LOADER = "/opt/airflow/src/warehouse/load_month.py"


def write_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value))


def fixture(name, amount, weather_issue=None):
    lake = ROOT / name
    zone = lake / "bronze/zones/version=fixture"
    zone.mkdir(parents=True, exist_ok=True)
    (zone / "lookup.csv").write_text(
        "LocationID,Borough,Zone,service_zone\n1,Test,Fixture,Yellow Zone\n"
    )
    write_json(zone / "boundaries.geojson", {
        "type": "FeatureCollection",
        "features": [{"properties": {"LocationID": 1}}],
    })
    write_json(lake / "bronze/zones/published.json", {
        "version": "fixture", "path": str(zone),
    })

    source_hash = (name[0] if name[0] in "abcdef" else "a") * 64
    trip = lake / f"silver/trips/source_month={MONTH}/build={name}"
    trip.mkdir(parents=True, exist_ok=True)
    first = datetime(2024, 1, 1, 5, tzinfo=timezone.utc)
    rows = [
        {
            "source_hash": source_hash, "row_group": 0, "row_in_group": index,
            "build_id": name, "pickup_zone_key": 1, "dropoff_zone_key": 1,
            "pickup_zone_code_raw": 1, "dropoff_zone_code_raw": 1,
            "payment_code_raw": 1,
            "pickup_local_wall": (first + timedelta(hours=index)).replace(tzinfo=None),
            "dropoff_local_wall": (first + timedelta(hours=index, minutes=10)).replace(tzinfo=None),
            "pickup_utc": first + timedelta(hours=index),
            "dropoff_utc": first + timedelta(hours=index, minutes=10),
            "hour_start_utc": first + timedelta(hours=index),
            "distance_miles": 1.0, "duration_seconds": 600,
            "fare_amount": Decimal(amount), "total_amount": Decimal(amount),
            "zero_distance": False, "zero_duration": False,
        }
        for index in range(2)
    ]
    pq.write_table(pa.Table.from_pylist(rows), trip / "part-000.parquet")
    write_json(trip / "_manifest.json", {
        "build_id": name, "source_hash": source_hash,
        "raw_rows": 2, "accepted_rows": 2, "quarantined_rows": 0,
        "signed_total_amount": str(Decimal(amount) * 2),
        "non_null_total_count": 2,
    })
    write_json(trip.parent / "published.json", {"path": str(trip), "build_id": name})
    write_json(
        lake / f"bronze/taxi/yellow/month={MONTH}/sha256={source_hash}/manifest.json",
        {"sha256": source_hash, "url": "fixture://taxi", "bytes": 1, "rows": 2},
    )

    start = datetime(2024, 1, 1, tzinfo=ZoneInfo("America/New_York")).astimezone(timezone.utc)
    hours = [
        start + timedelta(hours=i)
        for i in range(744)
    ]
    if weather_issue == "missing":
        hours.pop()
    if weather_issue == "duplicate":
        hours.append(hours[-1])
    weather = [
        {
            "hour_start_utc": hour, "temperature_c": Decimal("5.00"),
            "rain_mm": Decimal("0.00"), "precip_mm": Decimal("0.00"),
            "snow_cm": Decimal("0.00"), "weather_class": "dry",
            "rain_observed_at_utc": hour + timedelta(hours=1),
            "temperature_observed_at_utc": hour,
        }
        for hour in hours
    ]
    silver_weather = lake / f"silver/weather/source_month={MONTH}/build=weather"
    silver_weather.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(weather), silver_weather / "weather.parquet")
    write_json(silver_weather / "manifest.json", {
        "source_hash": WEATHER_HASH, "build_id": "weather", "rows": len(hours),
    })
    write_json(
        lake / f"bronze/weather/site=central_park/month={MONTH}/sha256={WEATHER_HASH}/manifest.json",
        {"sha256": WEATHER_HASH, "url": "fixture://weather", "bytes": 1,
         "response_hours": len(hours)},
    )
    return lake


def connection():
    return psycopg2.connect(
        host="postgres", dbname="warehouse_recovery", user="warehouse_user",
        password=os.environ["WAREHOUSE_DB_PASSWORD"],
    )


def state():
    with connection() as db, db.cursor() as cursor:
        cursor.execute(
            "SELECT p.run_id::text,p.trip_build_id,p.accepted_rows,"
            "p.signed_total_amount,count(t.*),coalesce(sum(t.total_amount),0) "
            "FROM ops.published_month p JOIN dwh.fact_trip t "
            "ON t.source_month=p.source_month "
            "WHERE p.source_month=%s GROUP BY p.run_id,p.trip_build_id,"
            "p.accepted_rows,p.signed_total_amount", (DATE,),
        )
        return cursor.fetchone()


def run(lake, expected=None, fault=None, force=False):
    env = os.environ.copy()
    env.update(WAREHOUSE_LAKE=str(lake), WAREHOUSE_DB_NAME="warehouse_recovery",
               WEATHER_SOURCE_SHA256=WEATHER_HASH)
    if expected:
        env["EXPECTED_PUBLISHED_RUN_ID"] = expected
    if fault:
        env["WAREHOUSE_TEST_FAULT"] = fault
    if force:
        env["WAREHOUSE_FORCE_REBUILD"] = "1"
    return subprocess.run([sys.executable, LOADER, MONTH], env=env,
                          text=True, capture_output=True)


def require(result, success, message):
    if (result.returncode == 0) != success or (message not in result.stdout + result.stderr):
        raise AssertionError(f"Unexpected load result: {result.stdout}\n{result.stderr}")


def main():
    a = fixture("alpha", "10.00")
    b = fixture("beta", "15.00")
    c = fixture("charlie", "20.00")
    missing = fixture("delta", "25.00", "missing")
    duplicate = fixture("echo", "25.00", "duplicate")

    require(run(a), True, "PUBLISHED_MONTH=2024-01")
    baseline = state()
    assert baseline[1:] == ("alpha", 2, Decimal("20.00"), 2, Decimal("20.00"))
    require(run(a), True, "ALREADY_PUBLISHED=2024-01")
    assert state() == baseline
    require(run(a, baseline[0], force=True), True, "PUBLISHED_MONTH=2024-01")
    rebuilt = state()
    assert rebuilt[0] != baseline[0] and rebuilt[1:] == baseline[1:]
    print("RECOVERY_IDEMPOTENT_FORCE=PASS", flush=True)

    for fault in ("after_copy", "before_commit"):
        require(run(b, rebuilt[0], fault=fault), False, f"TEST_FAULT={fault}")
        assert state() == rebuilt
    for bad in (missing, duplicate):
        require(run(bad, rebuilt[0]), False, "Weather hours are missing or duplicated")
        assert state() == rebuilt
    print("RECOVERY_ROLLBACK_WEATHER=PASS", flush=True)

    require(run(b, rebuilt[0], fault="after_commit"), False, "TEST_FAULT=after_commit")
    committed = state()
    assert committed[1:] == ("beta", 2, Decimal("30.00"), 2, Decimal("30.00"))
    require(run(b), True, "ALREADY_PUBLISHED=2024-01")
    assert state() == committed
    require(run(a, rebuilt[0]), False, "Published version changed")
    assert state() == committed
    assert (a / f"bronze/taxi/yellow/month={MONTH}").exists()
    print("RECOVERY_POST_COMMIT_STALE=PASS", flush=True)

    # An external holder forces both contenders to wait for the same lock.
    lock = connection()
    lock.autocommit = True
    with lock.cursor() as cursor:
        cursor.execute("SELECT pg_advisory_lock(hashtext(%s))", ("taxi-" + MONTH,))
    envs = []
    for lake in (a, c):
        env = os.environ.copy()
        env.update(WAREHOUSE_LAKE=str(lake), WAREHOUSE_DB_NAME="warehouse_recovery",
                   WEATHER_SOURCE_SHA256=WEATHER_HASH,
                   EXPECTED_PUBLISHED_RUN_ID=committed[0],
                   WAREHOUSE_FORCE_REBUILD="1")
        envs.append(env)
    contenders = [
        subprocess.Popen([sys.executable, LOADER, MONTH], env=env,
                         stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        for env in envs
    ]
    time.sleep(1)
    lock.close()
    outputs = [process.communicate(timeout=120) for process in contenders]
    codes = [process.returncode for process in contenders]
    assert sorted(codes) == [0, 1], (codes, outputs)
    assert state()[0] != committed[0]
    print("RECOVERY_CONCURRENT=PASS", flush=True)


def delayed_source():
    lake = fixture("foxtrot", "30.00")
    pointer = lake / f"silver/trips/source_month={MONTH}/published.json"
    saved = pointer.read_bytes()
    before = state()
    pointer.unlink()
    try:
        require(run(lake), False, "WAITING_SOURCE=2024-01")
        assert state() == before
        with connection() as db, db.cursor() as cursor:
            cursor.execute(
                "SELECT count(*) FROM ops.pipeline_run "
                "WHERE source_month=%s AND status='waiting_source' "
                "AND error_message LIKE '%%published.json%%'", (DATE,),
            )
            assert cursor.fetchone()[0] >= 1
    finally:
        pointer.write_bytes(saved)
    require(run(lake, before[0]), True, "PUBLISHED_MONTH=2024-01")
    assert state()[1:] == ("foxtrot", 2, Decimal("60.00"), 2, Decimal("60.00"))
    published = state()
    require(run(lake), True, "ALREADY_PUBLISHED=2024-01")
    assert state() == published
    print("RECOVERY_DELAYED_SOURCE=PASS", flush=True)



if __name__ == "__main__":
    main()
    delayed_source()
