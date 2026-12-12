from airflow.sdk import dag, task


@dag(
    dag_id="taxi_weather_monthly",
    schedule=None,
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
        if month not in {"2024-01", "2024-02", "2024-03"}:
            raise ValueError(
                "Pass target_month as 2024-01, 2024-02, or 2024-03"
            )
        print(f"TARGET_MONTH={month}")
        print(f"RUN_ID={context['run_id']}")
        return month

    @task
    def run_job(script, month):
        import os
        import subprocess
        import sys
        from airflow.sdk import get_current_context

        selected_hash = (get_current_context()["dag_run"].conf or {}).get(
            "weather_sha256"
        )
        if not isinstance(selected_hash, str) or len(selected_hash) != 64:
            raise ValueError("Pass weather_sha256 as a 64-character hash")
        environment = os.environ.copy()
        environment["WEATHER_SOURCE_SHA256"] = selected_hash
        command = [sys.executable, f"/opt/airflow/src/{script}", month]
        print(f"RUNNING={script} MONTH={month}", flush=True)
        if script == "ingest/weather_month.py":
            from pathlib import Path

            pinned = (
                Path("/lake/bronze/weather/site=central_park")
                / f"month={month}"
                / f"sha256={selected_hash}"
                / "response.json"
            )
            if not pinned.is_file():
                raise FileNotFoundError(f"Pinned weather source missing: {pinned}")
            print(f"PINNED_WEATHER_SHA256={selected_hash}", flush=True)
        else:
            subprocess.run(command, check=True, env=environment)
        print(f"FINISHED={script} MONTH={month}", flush=True)

    @task
    def verify_published(month):
        import os
        import psycopg2

        connection = psycopg2.connect(
            host="postgres",
            dbname="warehouse",
            user="warehouse_user",
            password=os.environ["WAREHOUSE_DB_PASSWORD"],
        )
        try:
            with connection.cursor() as cursor:
                cursor.execute(
                    "SELECT accepted_rows FROM ops.published_month "
                    "WHERE source_month=%s::date",
                    (f"{month}-01",),
                )
                published = cursor.fetchone()
                if published is None:
                    raise ValueError(f"Month {month} was not published")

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
                print(f"VERIFIED_MONTH={month} TRIPS={actual}")
        finally:
            connection.close()

    month = resolve_month()

    taxi = run_job.override(task_id="fetch_taxi")(
        "ingest/taxi_month.py", month
    )
    weather = run_job.override(task_id="fetch_weather")(
        "ingest/weather_month.py", month
    )
    prepared = run_job.override(task_id="prepare_trips")(
        "transform/prepare_trips.py", month
    )
    silver_trips = run_job.override(task_id="transform_trips")(
        "transform/trips.py", month
    )
    silver_weather = run_job.override(task_id="transform_weather")(
        "transform/weather.py", month
    )
    checked = run_job.override(task_id="check_silver")(
        "quality/check_silver.py", month
    )
    published = run_job.override(task_id="publish_warehouse")(
        "warehouse/load_month.py", month
    )
    verified = verify_published(month)

    taxi >> prepared >> silver_trips >> checked
    weather >> silver_weather >> checked
    checked >> published >> verified


taxi_weather_monthly()
