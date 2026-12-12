from airflow.sdk import dag, task


@dag(
    dag_id="infra_smoke",
    schedule=None,
    catchup=False,
    tags=["infrastructure"],
)
def infra_smoke():
    @task
    def check_spark_lake():
        from pyspark.sql import SparkSession

        spark = (
            SparkSession.builder
            .master("local[2]")
            .appName("airflow-lake-smoke")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.driver.memory", "1g")
            .getOrCreate()
        )
        try:
            path = "/lake/smoke/trips"
            fixture = spark.createDataFrame(
                [(1, "2024-01"), (2, "2024-01")],
                ["trip_id", "source_month"],
            )
            fixture.write.mode("overwrite").parquet(path)
            count = spark.read.parquet(path).count()
            if count != 2:
                raise ValueError(f"Expected 2 smoke rows, found {count}")
            print(f"AIRFLOW_SPARK_SMOKE_ROWS={count}")
        finally:
            spark.stop()

    check_spark_lake()


infra_smoke()
