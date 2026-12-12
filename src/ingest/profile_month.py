import json
import sys
from datetime import datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq


month = sys.argv[1]
root = Path("/lake/bronze/taxi/yellow") / f"month={month}"
versions = list(root.glob("sha256=*/trips.parquet"))
if len(versions) != 1:
    raise SystemExit(f"Expected one raw version for {month}, found {len(versions)}")

path = versions[0]
manifest = json.loads((path.parent / "manifest.json").read_text())
parquet = pq.ParquetFile(path)
year, number = map(int, month.split("-"))
next_year = year + (number == 12)
next_month = number % 12 + 1

rows = 0
missing_pickup = 0
outside = 0
missing_zone = 0
first = None
last = None

for batch in parquet.iter_batches(
    batch_size=100_000,
    columns=["tpep_pickup_datetime", "PULocationID"],
):
    pickup = batch.column(0)
    zone = batch.column(1)
    lower = pa.scalar(datetime(year, number, 1), type=pickup.type)
    upper = pa.scalar(datetime(next_year, next_month, 1), type=pickup.type)
    missing_pickup += pc.sum(pc.is_null(pickup)).as_py() or 0
    missing_zone += pc.sum(pc.is_null(zone)).as_py() or 0
    outside += pc.sum(
        pc.fill_null(
            pc.or_(pc.less(pickup, lower), pc.greater_equal(pickup, upper)),
            False,
        )
    ).as_py() or 0
    bounds = pc.min_max(pickup).as_py()
    if bounds["min"] is not None:
        first = min(first, bounds["min"]) if first else bounds["min"]
        last = max(last, bounds["max"]) if last else bounds["max"]
    rows += batch.num_rows

print(f"MONTH={month}")
print(f"ROWS_READ={rows}")
print(f"FOOTER_ROWS={manifest['rows']}")
print(f"ROW_GROUPS={parquet.num_row_groups}")
print(f"PICKUP_MIN={first}")
print(f"PICKUP_MAX={last}")
print(f"MISSING_PICKUP={missing_pickup}")
print(f"PICKUP_OUTSIDE_SOURCE_MONTH={outside}")
print(f"MISSING_PICKUP_ZONE={missing_zone}")
print("SCHEMA_FIELDS=" + ",".join(parquet.schema_arrow.names))
if rows != manifest["rows"]:
    raise ValueError("Scanned rows differ from Parquet footer")
