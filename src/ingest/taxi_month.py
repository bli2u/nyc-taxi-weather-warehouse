import hashlib
import json
import os
import shutil
import sys
import tempfile
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

import pyarrow.parquet as pq
import yaml


ROOT = Path("/lake/bronze/taxi/yellow")
CONFIG = Path("/opt/airflow/project-config/sources.yml")
REQUIRED = {
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "PULocationID",
    "DOLocationID",
    "trip_distance",
    "fare_amount",
    "total_amount",
}


def sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def main(month):
    sources = yaml.safe_load(CONFIG.read_text())["taxi"]
    if not (
        len(month) == 7
        and month[4] == "-"
        and sources["month_start"] <= month <= sources["month_end"]
    ):
        raise ValueError("Month must be YYYY-MM within configured range")

    url = sources["url_template"].format(month=month)
    month_dir = ROOT / f"month={month}"
    month_dir.mkdir(parents=True, exist_ok=True)
    work = Path(tempfile.mkdtemp(prefix="incoming-", dir=month_dir))

    work.chmod(0o755)
    try:
        destination = work / "trips.parquet"
        request = urllib.request.Request(
            url, headers={"User-Agent": "nyc-taxi-weather-warehouse/1.0"}
        )
        with urllib.request.urlopen(request, timeout=120) as response:
            with destination.open("wb") as output:
                shutil.copyfileobj(response, output, length=1024 * 1024)

        if destination.stat().st_size < 1024:
            raise ValueError("Parquet file is unexpectedly small")

        parquet = pq.ParquetFile(destination)
        schema = parquet.schema_arrow
        missing = REQUIRED - set(schema.names)
        if missing:
            raise ValueError(f"Missing required columns: {sorted(missing)}")
        if parquet.metadata.num_rows < 1:
            raise ValueError("Parquet has no rows")

        digest = sha256(destination)
        version_dir = month_dir / f"sha256={digest}"
        manifest = {
            "source": "NYC TLC Yellow Taxi",
            "source_month": month,
            "url": url,
            "downloaded_at_utc": datetime.now(timezone.utc).isoformat(),
            "sha256": digest,
            "bytes": destination.stat().st_size,
            "rows": parquet.metadata.num_rows,
            "row_groups": parquet.num_row_groups,
            "schema": str(schema),
            "schema_sha256": hashlib.sha256(str(schema).encode()).hexdigest(),
        }
        (work / "manifest.json").write_text(
            json.dumps(manifest, indent=2) + "\n"
        )

        if version_dir.exists():
            if sha256(version_dir / "trips.parquet") != digest:
                raise ValueError("Existing version failed checksum")
            shutil.rmtree(work)
        else:
            os.replace(work, version_dir)

        print(f"MONTH={month}")
        print(f"TRIP_SHA256={digest}")
        print(f"TRIP_BYTES={manifest['bytes']}")
        print(f"TRIP_ROWS={manifest['rows']}")
        print(f"ROW_GROUPS={manifest['row_groups']}")
    finally:
        if work.exists():
            shutil.rmtree(work)


if __name__ == "__main__":
    main(sys.argv[1])
