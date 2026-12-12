import hashlib
import json
import os
import sys
import tempfile
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.parquet as pq


RAW = Path("/lake/bronze/weather/site=central_park")
SILVER = Path("/lake/silver/weather")
NY = ZoneInfo("America/New_York")
RULE_VERSION = "weather-hour-v1"


def following_month(year, month):
    return date(year + (month == 12), month % 12 + 1, 1)


def transform(month):
    selected_hash = os.environ.get("WEATHER_SOURCE_SHA256")
    if not selected_hash or len(selected_hash) != 64:
        raise ValueError("WEATHER_SOURCE_SHA256 must be a 64-character hash")
    source = RAW / f"month={month}" / f"sha256={selected_hash}" / "response.json"
    if not source.is_file():
        raise FileNotFoundError(f"Selected weather version missing: {source}")
    manifest = json.loads((source.parent / "manifest.json").read_text())
    data = json.loads(source.read_text())
    hourly = data["hourly"]
    times = {
        datetime.fromisoformat(value).replace(tzinfo=timezone.utc): index
        for index, value in enumerate(hourly["time"])
    }

    year, number = map(int, month.split("-"))
    start = datetime(year, number, 1, tzinfo=NY).astimezone(timezone.utc)
    end = datetime.combine(
        following_month(year, number), datetime.min.time(), NY
    ).astimezone(timezone.utc)

    build = hashlib.sha256(
        (manifest["sha256"] + RULE_VERSION).encode()
    ).hexdigest()[:16]
    month_dir = SILVER / f"source_month={month}"
    month_dir.mkdir(parents=True, exist_ok=True)
    target = month_dir / f"build={build}"
    if target.exists():
        rows = pq.ParquetFile(target / "weather.parquet").metadata.num_rows
        print(f"WEATHER_SILVER_ROWS={rows}")
        print(f"WEATHER_BUILD={build}")
        return

    records = []
    hour = start
    while hour < end:
        current = times[hour]
        following = times[hour + timedelta(hours=1)]
        rain = hourly["rain"][following]
        precipitation = hourly["precipitation"][following]
        if rain is None or precipitation is None:
            raise ValueError(f"Missing precipitation at {hour}")
        category = (
            "wet" if rain > 0
            else "dry" if precipitation == 0
            else "other_precip"
        )
        records.append({
            "hour_start_utc": hour,
            "local_date": hour.astimezone(NY).date(),
            "local_hour": hour.astimezone(NY).hour,
            "temperature_c": hourly["temperature_2m"][current],
            "rain_mm": rain,
            "precip_mm": precipitation,
            "snow_cm": hourly["snowfall"][following],
            "weather_class": category,
            "rain_observed_at_utc": hour + timedelta(hours=1),
            "temperature_observed_at_utc": hour,
            "source_hash": manifest["sha256"],
            "build_id": build,
        })
        hour += timedelta(hours=1)

    if len(records) != manifest["hours_expected"]:
        raise ValueError("Silver hour count differs from raw coverage")
    with tempfile.TemporaryDirectory(prefix="weather-", dir=month_dir) as work:
        staging = Path(work)
        pq.write_table(
            pa.Table.from_pylist(records),
            staging / "weather.parquet",
            compression="snappy",
        )
        (staging / "manifest.json").write_text(json.dumps({
            "source_month": month,
            "source_hash": manifest["sha256"],
            "build_id": build,
            "rows": len(records),
            "rules_version": RULE_VERSION,
        }, indent=2))
        os.chmod(staging, 0o755)
        os.replace(staging, target)

    print(f"WEATHER_SILVER_ROWS={len(records)}")
    print(f"WEATHER_BUILD={build}")
    print(f"WET_HOURS={sum(r['weather_class'] == 'wet' for r in records)}")
    print(f"DRY_HOURS={sum(r['weather_class'] == 'dry' for r in records)}")


if __name__ == "__main__":
    transform(sys.argv[1])
