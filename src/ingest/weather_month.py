import hashlib
import json
import os
import shutil
import sys
import tempfile
import urllib.parse
import urllib.request
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import yaml


ROOT = Path("/lake/bronze/weather/site=central_park")
CONFIG = Path("/opt/airflow/project-config/sources.yml")
NY = ZoneInfo("America/New_York")


def next_month(year, month):
    return date(year + (month == 12), month % 12 + 1, 1)


def main(month):
    config = yaml.safe_load(CONFIG.read_text())
    taxi = config["taxi"]
    weather = config["weather"]
    if not (
        len(month) == 7
        and month[4] == "-"
        and taxi["month_start"] <= month <= taxi["month_end"]
    ):
        raise ValueError("Month outside configured range")

    year, number = map(int, month.split("-"))
    start = datetime(year, number, 1, tzinfo=NY).astimezone(timezone.utc)
    end = datetime.combine(
        next_month(year, number), datetime.min.time(), NY
    ).astimezone(timezone.utc)
    expected = [
        start + timedelta(hours=hour)
        for hour in range(int((end - start).total_seconds() // 3600))
    ]

    params = {
        "latitude": weather["latitude"],
        "longitude": weather["longitude"],
        "start_date": start.date().isoformat(),
        "end_date": end.date().isoformat(),
        "hourly": ",".join(weather["hourly"]),
        "models": weather["model"],
        "timezone": weather["timezone"],
    }
    url = weather["archive_url"] + "?" + urllib.parse.urlencode(params)
    request = urllib.request.Request(
        url, headers={"User-Agent": "nyc-taxi-weather-warehouse/1.0"}
    )
    with urllib.request.urlopen(request, timeout=120) as response:
        body = response.read()
    data = json.loads(body)
    hourly = data["hourly"]
    units = data["hourly_units"]
    times = [
        datetime.fromisoformat(value).replace(tzinfo=timezone.utc)
        for value in hourly["time"]
    ]
    if len(times) != len(set(times)):
        raise ValueError("Duplicate weather timestamps")
    if weather["timezone"] != "GMT" or data.get("utc_offset_seconds") != 0:
        raise ValueError("Weather response is not in GMT")

    for field in weather["hourly"]:
        if len(hourly[field]) != len(times):
            raise ValueError(f"Length mismatch: {field}")
    if units["rain"] != "mm" or units["precipitation"] != "mm":
        raise ValueError(f"Unexpected precipitation units: {units}")
    if units["snowfall"] != "cm":
        raise ValueError(f"Unexpected snowfall unit: {units}")

    by_time = {moment: index for index, moment in enumerate(times)}
    missing = []
    for hour in expected:
        current = by_time.get(hour)
        following = by_time.get(hour + timedelta(hours=1))
        if (
            current is None
            or following is None
            or hourly["temperature_2m"][current] is None
            or hourly["rain"][following] is None
            or hourly["precipitation"][following] is None
        ):
            missing.append(hour.isoformat())
    if missing:
        raise ValueError(f"Missing city-weather coverage: {missing[:5]}")

    month_dir = ROOT / f"month={month}"
    month_dir.mkdir(parents=True, exist_ok=True)
    digest = hashlib.sha256(body).hexdigest()
    version_dir = month_dir / f"sha256={digest}"
    work = Path(tempfile.mkdtemp(prefix="incoming-", dir=month_dir))
    work.chmod(0o755)
    try:
        (work / "response.json").write_bytes(body)
        manifest = {
            "source": "Open-Meteo Historical Weather",
            "source_month": month,
            "url": url,
            "sha256": digest,
            "bytes": len(body),
            "model": weather["model"],
            "requested_site": [weather["latitude"], weather["longitude"]],
            "response_site": [data["latitude"], data["longitude"]],
            "units": units,
            "hours_expected": len(expected),
            "response_hours": len(times),
            "first_hour_utc": expected[0].isoformat(),
            "last_hour_utc": expected[-1].isoformat(),
            "downloaded_at_utc": datetime.now(timezone.utc).isoformat(),
        }
        (work / "manifest.json").write_text(
            json.dumps(manifest, indent=2) + "\n"
        )
        if version_dir.exists():
            existing = (version_dir / "response.json").read_bytes()
            if hashlib.sha256(existing).hexdigest() != digest:
                raise ValueError("Existing weather version failed checksum")
            shutil.rmtree(work)
        else:
            os.replace(work, version_dir)
    finally:
        if work.exists():
            shutil.rmtree(work)

    print(f"WEATHER_MONTH={month}")
    print(f"WEATHER_SHA256={digest}")
    print(f"WEATHER_BYTES={len(body)}")
    print(f"EXPECTED_HOURS={len(expected)}")
    print(f"RESPONSE_HOURS={len(times)}")
    print(f"UTC_RANGE={expected[0].isoformat()}..{expected[-1].isoformat()}")


if __name__ == "__main__":
    main(sys.argv[1])
