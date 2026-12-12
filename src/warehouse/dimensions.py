import csv
import json
import os
from datetime import timezone
from pathlib import Path

import pyarrow.parquet as pq
from psycopg2.extras import execute_values
from zoneinfo import ZoneInfo


LAKE = Path(os.environ.get("WAREHOUSE_LAKE", "/lake"))
NEW_YORK = ZoneInfo("America/New_York")


def load_dimensions(cursor, month, weather_hash):
    pointer = json.loads(
        (LAKE / "bronze/zones/published.json").read_text()
    )
    zone_dir = Path(pointer["path"])
    mapped = {
        feature["properties"]["LocationID"]
        for feature in json.loads(
            (zone_dir / "boundaries.geojson").read_text()
        )["features"]
    }
    with (zone_dir / "lookup.csv").open(
        newline="", encoding="utf-8-sig"
    ) as stream:
        rows = list(csv.DictReader(stream))

    zone_values = [
        (
            int(row["LocationID"]),
            row["Zone"],
            row["Borough"],
            row["service_zone"],
            int(row["LocationID"]) in mapped,
            pointer["version"],
        )
        for row in rows
    ]
    execute_values(
        cursor,
        """
        INSERT INTO dwh.dim_zone
            (zone_key, zone_name, borough, service_zone,
             is_mappable, lookup_version)
        VALUES %s
        ON CONFLICT (zone_key) DO UPDATE SET
            zone_name=EXCLUDED.zone_name,
            borough=EXCLUDED.borough,
            service_zone=EXCLUDED.service_zone,
            is_mappable=EXCLUDED.is_mappable,
            lookup_version=EXCLUDED.lookup_version
        """,
        zone_values,
    )

    weather_files = list(
        (LAKE / "silver/weather" / f"source_month={month}")
        .glob("build=*/weather.parquet")
    )

    weather_files = [
        path for path in weather_files
        if json.loads((path.parent / "manifest.json").read_text())[
            "source_hash"
        ] == weather_hash
    ]
    if len(weather_files) != 1:
        raise ValueError("Expected one Silver build for selected weather hash")
    weather = pq.read_table(weather_files[0]).to_pylist()
    hour_values = []
    for record in weather:
        instant = record["hour_start_utc"]
        if instant.tzinfo is None:
            instant = instant.replace(tzinfo=timezone.utc)
        local = instant.astimezone(NEW_YORK)
        hour_values.append((
            instant,
            local.date(),
            local.hour,
            local.isoweekday(),
            local.date().replace(day=1),
            int(local.utcoffset().total_seconds() // 60),
        ))
    execute_values(
        cursor,
        """
        INSERT INTO dwh.dim_hour
            (hour_start_utc, local_date, local_hour,
             iso_weekday, month_start_local, utc_offset_minutes)
        VALUES %s
        ON CONFLICT (hour_start_utc) DO NOTHING
        """,
        hour_values,
        page_size=500,
    )
    print(f"ZONE_DIM_INPUT={len(zone_values)}")
    print(f"HOUR_DIM_INPUT={len(hour_values)}")
    return pointer, weather_files[0]
