import csv
import hashlib
import json
import os
import shutil
import sys
import uuid
from pathlib import Path

os.environ["PYTHONPATH"] = "/opt/airflow:" + os.environ.get("PYTHONPATH", "")
sys.path.insert(0, "/opt/airflow")

from pyspark import StorageLevel
from pyspark.sql import SparkSession, functions as F, types as T
from src.transform.time_rules import local_to_utc


RULE_VERSION = "trips-silver-v1"
LAKE = Path("/lake")


def convert_month(month):
    year, number = map(int, month.split("-"))
    if len(month) != 7 or not 1 <= number <= 12:
        raise ValueError("Expected YYYY-MM")
    next_year, next_number = year + (number == 12), number % 12 + 1
    start_wall = f"{year:04d}-{number:02d}-01 00:00:00"
    end_wall = f"{next_year:04d}-{next_number:02d}-01 00:00:00"

    raw = list((LAKE / "bronze/taxi/yellow" / f"month={month}").glob(
        "sha256=*/trips.parquet"
    ))
    if len(raw) != 1:
        raise ValueError(f"Expected one raw trip version, found {len(raw)}")
    source_manifest = json.loads((raw[0].parent / "manifest.json").read_text())
    source_hash = source_manifest["sha256"]

    annotated = (
        LAKE / "work" / f"source_month={month}"
        / f"source_hash={source_hash}" / "annotated.parquet"
    )
    if not annotated.exists():
        raise ValueError("Run prepare_trips.py before Spark transformation")

    zone_pointer = json.loads(
        (LAKE / "bronze/zones/published.json").read_text()
    )
    zone_dir = Path(zone_pointer["path"])
    with (zone_dir / "lookup.csv").open(newline="", encoding="utf-8-sig") as f:
        zone_ids = [int(row["LocationID"]) for row in csv.DictReader(f)]

    build = hashlib.sha256(
        f"{source_hash}:{zone_pointer['version']}:{RULE_VERSION}".encode()
    ).hexdigest()[:16]
    trip_root = LAKE / "silver/trips" / f"source_month={month}"
    rejected_root = LAKE / "quarantine" / f"source_month={month}"
    trip_root.mkdir(parents=True, exist_ok=True)
    rejected_root.mkdir(parents=True, exist_ok=True)
    trip_target = trip_root / f"build={build}"
    rejected_target = rejected_root / f"build={build}"
    if trip_target.exists() or rejected_target.exists():
        if not (trip_target.exists() and rejected_target.exists()):
            raise ValueError("Partial build exists; inspect before retry")
        print(f"BUILD_ALREADY_EXISTS={build}")
        return

    spark = (
        SparkSession.builder.master("local[2]")
        .appName(f"taxi-silver-{month}")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.driver.memory", "2g")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    attempt_dir = LAKE / "work" / f"attempt={uuid.uuid4().hex}"
    attempt_dir.mkdir(parents=True)
    base = None
    try:
        source = spark.read.parquet(str(annotated))
        result_type = T.StructType([
            T.StructField("utc", T.TimestampType(), True),
            T.StructField("reason", T.StringType(), True),
        ])
        convert_time = F.udf(local_to_utc, result_type)
        base = (
            source
            .withColumn("pickup_result", convert_time(F.col("tpep_pickup_datetime")))
            .withColumn("dropoff_result", convert_time(F.col("tpep_dropoff_datetime")))
            .withColumn("pickup_utc", F.col("pickup_result.utc"))
            .withColumn("dropoff_utc", F.col("dropoff_result.utc"))
            .withColumn(
                "reject_reason",
                F.when(
                    F.col("tpep_pickup_datetime").isNull(), "pickup_missing_time"
                ).when(
                    (F.col("tpep_pickup_datetime") < F.lit(start_wall).cast("timestamp"))
                    | (F.col("tpep_pickup_datetime") >= F.lit(end_wall).cast("timestamp")),
                    "pickup_outside_source_month",
                ).when(
                    F.col("pickup_result.reason").isNotNull(),
                    F.concat(F.lit("pickup_"), F.col("pickup_result.reason")),
                ).when(
                    F.col("dropoff_result.reason").isNotNull(),
                    F.concat(F.lit("dropoff_"), F.col("dropoff_result.reason")),
                ).when(
                    F.col("dropoff_utc") < F.col("pickup_utc"),
                    "dropoff_before_pickup",
                ).when(
                    F.col("trip_distance") < 0,
                    "negative_distance",
                ),
            )
            .persist(StorageLevel.DISK_ONLY)
        )
        raw_rows = base.count()
        if raw_rows != source_manifest["rows"]:
            raise ValueError("Annotated rows differ from raw manifest")

        accepted = (
            base.filter(F.col("reject_reason").isNull())
            .select(
                "source_hash", "row_group", "row_in_group",
                F.lit(month).alias("source_month"),
                F.col("tpep_pickup_datetime").alias("pickup_local_wall"),
                F.col("tpep_dropoff_datetime").alias("dropoff_local_wall"),
                "pickup_utc", "dropoff_utc",
                F.date_trunc("hour", F.col("pickup_utc")).alias("hour_start_utc"),
                F.to_date("tpep_pickup_datetime").alias("pickup_local_date"),
                F.hour("tpep_pickup_datetime").alias("pickup_local_hour"),
                F.when(F.col("PULocationID").isin(zone_ids), F.col("PULocationID"))
                 .otherwise(F.lit(0)).alias("pickup_zone_key"),
                F.when(F.col("DOLocationID").isin(zone_ids), F.col("DOLocationID"))
                 .otherwise(F.lit(0)).alias("dropoff_zone_key"),
                F.col("PULocationID").alias("pickup_zone_code_raw"),
                F.col("DOLocationID").alias("dropoff_zone_code_raw"),
                F.col("payment_type").alias("payment_code_raw"),
                F.col("trip_distance").alias("distance_miles"),
                (F.unix_timestamp("dropoff_utc") - F.unix_timestamp("pickup_utc"))
                 .alias("duration_seconds"),
                F.col("fare_amount").cast("decimal(14,2)").alias("fare_amount"),
                F.col("total_amount").cast("decimal(14,2)").alias("total_amount"),
                (F.col("trip_distance") == 0).alias("zero_distance"),
                (F.col("dropoff_utc") == F.col("pickup_utc")).alias("zero_duration"),
                F.lit(build).alias("build_id"),
            )
        )
        quarantined = base.filter(F.col("reject_reason").isNotNull()).select(
            "source_hash", "row_group", "row_in_group", "reject_reason",
            "tpep_pickup_datetime", "tpep_dropoff_datetime",
            "PULocationID", "DOLocationID", "trip_distance",
            "fare_amount", "total_amount",
        )

        accepted.write.mode("error").parquet(str(attempt_dir / "accepted"))
        quarantined.write.mode("error").parquet(str(attempt_dir / "rejected"))
        accepted_count = spark.read.parquet(str(attempt_dir / "accepted")).count()
        rejected_data = spark.read.parquet(str(attempt_dir / "rejected"))
        rejected_count = rejected_data.count()
        if raw_rows != accepted_count + rejected_count:
            raise ValueError("raw != accepted + quarantined")

        reasons = {
            row["reject_reason"]: row["count"]
            for row in rejected_data.groupBy("reject_reason").count().collect()
        }
        totals = spark.read.parquet(str(attempt_dir / "accepted")).agg(
            F.sum("total_amount").alias("signed_total"),
            F.count("total_amount").alias("total_count"),
        ).first()
        manifest = {
            "month": month, "build_id": build,
            "source_hash": source_hash,
            "zone_version": zone_pointer["version"],
            "rules_version": RULE_VERSION,
            "raw_rows": raw_rows,
            "accepted_rows": accepted_count,
            "quarantined_rows": rejected_count,
            "reasons": reasons,
            "signed_total_amount": str(totals["signed_total"]),
            "non_null_total_count": totals["total_count"],
        }
        (attempt_dir / "accepted" / "_manifest.json").write_text(
            json.dumps(manifest, indent=2) + "\n"
        )
        os.replace(attempt_dir / "accepted", trip_target)
        os.replace(attempt_dir / "rejected", rejected_target)
        (trip_root / "published.json.tmp").write_text(
            json.dumps({"build_id": build, "path": str(trip_target)}) + "\n"
        )
        os.replace(trip_root / "published.json.tmp", trip_root / "published.json")
        print(f"RAW_ROWS={raw_rows}")
        print(f"ACCEPTED_ROWS={accepted_count}")
        print(f"QUARANTINED_ROWS={rejected_count}")
        print(f"REASONS={reasons}")
        print(f"SIGNED_TOTAL_AMOUNT={totals['signed_total']}")
        print(f"TRIP_BUILD={build}")
    finally:
        if base is not None:
            base.unpersist()
        spark.stop()
        if attempt_dir.exists():
            shutil.rmtree(attempt_dir)


if __name__ == "__main__":
    convert_month(sys.argv[1])
