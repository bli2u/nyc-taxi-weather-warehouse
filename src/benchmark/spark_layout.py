import json
import statistics
import time
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.master("local[2]")
    .appName("taxi-layout-benchmark")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
root = Path("/benchmark")
root.mkdir(parents=True, exist_ok=True)

try:
    inputs = []
    for month in ("2024-01", "2024-02", "2024-03"):
        pointer = json.loads(
            (Path("/lake/silver/trips") / f"source_month={month}" / "published.json").read_text()
        )
        frame = (
            spark.read.parquet(pointer["path"])
            .select("pickup_zone_key", "total_amount")
            .withColumn("source_month", F.lit(month))
        )
        inputs.append(frame)

    data = inputs[0].unionByName(inputs[1]).unionByName(inputs[2])
    print(f"SPARK_VERSION={spark.version}", flush=True)

    data.repartition(6).write.mode("overwrite").option(
        "compression", "snappy"
    ).parquet(str(root / "flat"))
    data.repartition(6, "source_month").write.mode("overwrite").option(
        "compression", "snappy"
    ).partitionBy("source_month").parquet(str(root / "partitioned"))

    queries = {}
    for layout in ("flat", "partitioned"):
        frame = spark.read.parquet(str(root / layout))
        queries[layout] = (
            frame.filter(
                (F.col("source_month") == "2024-01")
                & F.col("pickup_zone_key").isin(1, 132, 138)
            )
            .groupBy("pickup_zone_key")
            .agg(
                F.count("*").alias("trips"),
                F.sum("total_amount").alias("signed_total"),
            )
            .orderBy("pickup_zone_key")
        )
        print(f"PLAN={layout}", flush=True)
        queries[layout].explain("formatted")
        files = list((root / layout).rglob("*.parquet"))
        print(
            f"LAYOUT={layout} TOTAL_FILES={len(files)} "
            f"TOTAL_BYTES={sum(p.stat().st_size for p in files)}",
            flush=True,
        )

    timings = {"flat": [], "partitioned": []}
    reference = None
    for round_number in range(4):
        for layout in ("flat", "partitioned"):
            spark.catalog.clearCache()
            started = time.perf_counter()
            result = (
                spark.read.parquet(str(root / layout))
                .filter(
                    (F.col("source_month") == "2024-01")
                    & F.col("pickup_zone_key").isin(1, 132, 138)
                )
                .groupBy("pickup_zone_key")
                .agg(
                    F.count("*").alias("trips"),
                    F.sum("total_amount").alias("signed_total"),
                )
                .orderBy("pickup_zone_key")
                .collect()
            )
            elapsed = (time.perf_counter() - started) * 1000
            values = [tuple(row) for row in result]
            if reference is None:
                reference = values
            assert values == reference, (layout, values, reference)
            print(
                f"ROUND={round_number} LAYOUT={layout} "
                f"MS={elapsed:.3f} RESULT={values}",
                flush=True,
            )
            if round_number:
                timings[layout].append(elapsed)

    for layout, values in timings.items():
        print(
            f"MEDIAN_LAYOUT={layout} MS={statistics.median(values):.3f}",
            flush=True,
        )
    print("SPARK_BENCHMARK=PASS", flush=True)
finally:
    spark.stop()
