import json
import os
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq


def prepare(month):
    root = Path("/lake/bronze/taxi/yellow") / f"month={month}"
    files = list(root.glob("sha256=*/trips.parquet"))
    if len(files) != 1:
        raise ValueError(f"Expected one source version for {month}, found {len(files)}")

    source = files[0]
    manifest = json.loads((source.parent / "manifest.json").read_text())
    source_hash = manifest["sha256"]
    output_dir = (
        Path("/lake/work")
        / f"source_month={month}"
        / f"source_hash={source_hash}"
    )
    output_dir.mkdir(parents=True, exist_ok=True)
    output = output_dir / "annotated.parquet"

    if output.exists():
        if pq.ParquetFile(output).metadata.num_rows != manifest["rows"]:
            raise ValueError("Cached annotation has wrong row count")
        print(f"ANNOTATED_ROWS={manifest['rows']}")
        print(f"ANNOTATED_PATH={output}")
        return

    temporary = output_dir / "annotated.parquet.tmp"
    parquet = pq.ParquetFile(source)
    writer = None
    total = 0
    try:
        for group_index in range(parquet.num_row_groups):
            offset = 0
            for batch in parquet.iter_batches(
                row_groups=[group_index], batch_size=65_536
            ):
                count = batch.num_rows
                annotated = (
                    batch
                    .append_column("source_hash", pa.array([source_hash] * count))
                    .append_column(
                        "row_group",
                        pa.array([group_index] * count, type=pa.int32()),
                    )
                    .append_column(
                        "row_in_group",
                        pa.array(
                            range(offset, offset + count),
                            type=pa.int32(),
                        ),
                    )
                )
                if writer is None:
                    writer = pq.ParquetWriter(temporary, annotated.schema)
                writer.write_batch(annotated)
                offset += count
                total += count

        if writer is None or total != manifest["rows"]:
            raise ValueError("Annotated count differs from raw rows")
        writer.close()
        writer = None
        os.replace(temporary, output)
    finally:
        if writer is not None:
            writer.close()
        if temporary.exists():
            temporary.unlink()

    print(f"ANNOTATED_ROWS={total}")
    print(f"ANNOTATED_PATH={output}")
    print(f"ANNOTATED_BYTES={output.stat().st_size}")


if __name__ == "__main__":
    prepare(sys.argv[1])
