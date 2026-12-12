import json
import sys
from collections import Counter
from datetime import timedelta
from decimal import Decimal
from pathlib import Path

import pyarrow.compute as pc
import pyarrow.parquet as pq


def check(month):
    raw_files = list(
        (Path("/lake/bronze/taxi/yellow") / f"month={month}")
        .glob("sha256=*/trips.parquet")
    )
    if len(raw_files) != 1:
        raise ValueError("Expected one raw trip file")
    raw = pq.ParquetFile(raw_files[0])
    source_hash = raw_files[0].parent.name.removeprefix("sha256=")
    seen = [bytearray(raw.metadata.row_group(i).num_rows)
            for i in range(raw.num_row_groups)]

    trip_root = Path("/lake/silver/trips") / f"source_month={month}"
    pointer = json.loads((trip_root / "published.json").read_text())
    accepted_dir = Path(pointer["path"])
    rejected_dir = (
        Path("/lake/quarantine") / f"source_month={month}"
        / f"build={pointer['build_id']}"
    )
    manifest = json.loads(
        (accepted_dir / "_manifest.json").read_text()
    )
    counts = Counter()
    total = Decimal("0.00")

    for label, folder in (("accepted", accepted_dir),
                          ("quarantined", rejected_dir)):
        for file in folder.glob("*.parquet"):
            parquet = pq.ParquetFile(file)
            for batch in parquet.iter_batches(batch_size=65_536):
                names = batch.schema.names
                hashes = batch.column(names.index("source_hash")).to_pylist()
                groups = batch.column(names.index("row_group")).to_pylist()
                offsets = batch.column(names.index("row_in_group")).to_pylist()
                for source, group, offset in zip(hashes, groups, offsets):
                    if source != source_hash or not 0 <= group < len(seen):
                        raise ValueError("Invalid source identity")
                    if not 0 <= offset < len(seen[group]):
                        raise ValueError("Invalid row offset")
                    if seen[group][offset]:
                        raise ValueError("Duplicate source identity")
                    seen[group][offset] = 1
                counts[label] += batch.num_rows
                if label == "accepted":
                    amount = pc.sum(
                        batch.column(names.index("total_amount"))
                    ).as_py()
                    total += amount if amount is not None else Decimal("0")
                else:
                    counts.update(
                        batch.column(names.index("reject_reason")).to_pylist()
                    )

    raw_rows = raw.metadata.num_rows
    if any(0 in group for group in seen):
        raise ValueError("A source row is missing from both outputs")
    if counts["accepted"] + counts["quarantined"] != raw_rows:
        raise ValueError("Row counts do not reconcile")
    if counts["accepted"] != manifest["accepted_rows"]:
        raise ValueError("Accepted count differs from manifest")
    if counts["quarantined"] != manifest["quarantined_rows"]:
        raise ValueError("Quarantine count differs from manifest")
    if total != Decimal(manifest["signed_total_amount"]):
        raise ValueError("Signed total differs from manifest")
    for reason, expected in manifest["reasons"].items():
        if counts[reason] != expected:
            raise ValueError(f"Reason count differs: {reason}")

    weather_files = list(
        (Path("/lake/silver/weather") / f"source_month={month}")
        .glob("build=*/weather.parquet")
    )
    selected_hash = __import__("os").environ.get("WEATHER_SOURCE_SHA256")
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
    weather = pq.read_table(weather_files[0]).to_pylist()
    hours = [row["hour_start_utc"] for row in weather]
    from datetime import datetime, timezone
    from zoneinfo import ZoneInfo

    year, number = map(int, month.split("-"))
    next_year = year + (number == 12)
    next_number = number % 12 + 1
    ny = ZoneInfo("America/New_York")
    start = datetime(year, number, 1, tzinfo=ny).astimezone(timezone.utc)
    end = datetime(next_year, next_number, 1, tzinfo=ny).astimezone(
        timezone.utc
    )
    expected_hours = int((end - start).total_seconds() // 3600)
    if (
        len(hours) != expected_hours
        or len(set(hours)) != expected_hours
        or set(hours) != {
            start + timedelta(hours=index)
            for index in range(expected_hours)
        }
    ):
        raise ValueError(
            f"Expected {expected_hours} unique UTC weather hours for {month}"
        )
    if any(
        row["rain_observed_at_utc"] != row["hour_start_utc"] + timedelta(hours=1)
        or row["temperature_observed_at_utc"] != row["hour_start_utc"]
        for row in weather
    ):
        raise ValueError("Weather observations are assigned to wrong hours")

    print(f"RAW_ROWS={raw_rows}")
    print(f"ACCEPTED_ROWS={counts['accepted']}")
    print(f"QUARANTINED_ROWS={counts['quarantined']}")
    print(f"REASONS={manifest['reasons']}")
    print(f"SIGNED_TOTAL_AMOUNT={total}")
    print(f"WEATHER_HOURS={len(hours)}")
    print("SILVER_CHECK=PASS")


if __name__ == "__main__":
    check(sys.argv[1])
