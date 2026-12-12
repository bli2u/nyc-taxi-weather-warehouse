import os

from airflow.sdk import dag, task


@dag(
    dag_id="taxi_weather_monthly",
    schedule="0 6 15 * *" if os.environ.get("SCHEDULE_ENABLED") == "true" else None,
    catchup=False,
    max_active_runs=1,
    tags=["taxi", "weather", "warehouse"],
)
def taxi_weather_monthly():
    @task
    def resolve_month():
        from airflow.sdk import get_current_context

        context = get_current_context()
        month = (context["dag_run"].conf or {}).get("target_month")
        if month is None and context["dag_run"].run_type == "scheduled":
            boundary = context["data_interval_end"]
            index = boundary.year * 12 + boundary.month - 1 - 3
            year, month_index = divmod(index, 12)
            month = f"{year:04d}-{month_index + 1:02d}"
        if month not in {"2024-01", "2024-02", "2024-03"}:
            raise ValueError("Pass target_month as 2024-01, 2024-02, or 2024-03")
        print(f"TARGET_MONTH={month} RUN_ID={context['run_id']}")
        return month

    @task
    def fetch_weather(month):
        import re
        import subprocess
        import sys
        from pathlib import Path
        from airflow.sdk import get_current_context

        selected = (get_current_context()["dag_run"].conf or {}).get(
            "weather_sha256"
        )
        if selected is not None:
            if not isinstance(selected, str) or not re.fullmatch(
                r"[0-9a-f]{64}", selected
            ):
                raise ValueError("Invalid weather_sha256")
            source = (
                Path("/lake/bronze/weather/site=central_park")
                / f"month={month}" / f"sha256={selected}" / "response.json"
            )
            if not source.is_file():
                raise FileNotFoundError(f"Pinned weather source missing: {source}")
            print(f"PINNED_WEATHER_SHA256={selected}")
            return selected

        result = subprocess.run(
            [sys.executable, "/opt/airflow/src/ingest/weather_month.py", month],
            check=True, capture_output=True, text=True,
        )
        print(result.stdout, flush=True)
        match = re.search(r"^WEATHER_SHA256=([0-9a-f]{64})$", result.stdout, re.M)
        if not match:
            raise ValueError("Weather ingestion did not return a SHA-256")
        return match.group(1)

    @task
    def run_job(script, month, weather_hash=None):
        import os
        import subprocess
        import sys

        environment = os.environ.copy()
        if weather_hash is not None:
            environment["WEATHER_SOURCE_SHA256"] = weather_hash
        print(f"RUNNING={script} MONTH={month}", flush=True)
        subprocess.run(
            [sys.executable, f"/opt/airflow/src/{script}", month],
            check=True, env=environment,
        )
        print(f"FINISHED={script} MONTH={month}", flush=True)

    @task
    def verify_published(month, weather_hash):
        import os
        import psycopg2

        connection = psycopg2.connect(
            host="postgres", dbname="warehouse", user="warehouse_user",
            password=os.environ["WAREHOUSE_DB_PASSWORD"],
        )
        try:
            with connection.cursor() as cursor:
                cursor.execute(
                    "SELECT accepted_rows,weather_source_hash "
                    "FROM ops.published_month WHERE source_month=%s::date",
                    (f"{month}-01",),
                )
                published = cursor.fetchone()
                if published is None or published[1] != weather_hash:
                    raise ValueError(f"Published weather version differs for {month}")
                cursor.execute(
                    "SELECT count(*) FROM dwh.fact_trip "
                    "WHERE source_month=%s::date",
                    (f"{month}-01",),
                )
                actual = cursor.fetchone()[0]
                if actual != published[0]:
                    raise ValueError(
                        f"Published {published[0]} trips, found {actual}"
                    )
                print(
                    f"VERIFIED_MONTH={month} TRIPS={actual} "
                    f"WEATHER_SHA256={weather_hash}"
                )
        finally:
            connection.close()

    month = resolve_month()
    taxi = run_job.override(task_id="fetch_taxi")(
        "ingest/taxi_month.py", month
    )
    weather_hash = fetch_weather(month)
    prepared = run_job.override(task_id="prepare_trips")(
        "transform/prepare_trips.py", month
    )
    silver_trips = run_job.override(task_id="transform_trips", pool="spark_local")(
        "transform/trips.py", month
    )
    silver_weather = run_job.override(task_id="transform_weather")(
        "transform/weather.py", month, weather_hash
    )
    checked = run_job.override(task_id="check_silver")(
        "quality/check_silver.py", month, weather_hash
    )
    published = run_job.override(task_id="publish_warehouse")(
        "warehouse/load_month.py", month, weather_hash
    )
    verified = verify_published(month, weather_hash)

    taxi >> prepared >> silver_trips >> checked
    silver_weather >> checked
    checked >> published >> verified


taxi_weather_monthly()
