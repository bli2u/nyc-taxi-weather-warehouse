import os

from airflow.sdk import dag, task


@dag(
    dag_id="taxi_warehouse_audit",
    schedule="0 8 * * *" if os.environ.get("SCHEDULE_ENABLED") == "true" else None,
    catchup=False,
    tags=["taxi", "audit"],
)
def taxi_warehouse_audit():
    @task
    def reconcile():
        import os
        from decimal import Decimal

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
                    "SELECT source_month, accepted_rows, signed_total_amount "
                    "FROM ops.published_month ORDER BY source_month"
                )
                published = cursor.fetchall()
                if not published:
                    raise ValueError("No published months to audit")

                for month, expected_rows, expected_amount in published:
                    cursor.execute(
                        "SELECT count(*), coalesce(sum(total_amount),0) "
                        "FROM dwh.fact_trip WHERE source_month=%s",
                        (month,),
                    )
                    rows, amount = cursor.fetchone()
                    cursor.execute(
                        "SELECT coalesce(sum(trip_count),0), "
                        "coalesce(sum(signed_total_amount),0) FROM ("
                        "SELECT trip_count,signed_total_amount "
                        "FROM mart.zone_hour_demand WHERE source_month=%s "
                        "UNION ALL "
                        "SELECT trip_count,signed_total_amount "
                        "FROM mart.unmapped_zone_hour WHERE source_month=%s"
                        ") AS combined",
                        (month, month),
                    )
                    mart_rows, mart_amount = cursor.fetchone()
                    cursor.execute(
                        "SELECT count(*), count(DISTINCT hour_start_utc) "
                        "FROM dwh.fact_weather_hour "
                        "WHERE source_month=%s AND site_key='central_park'",
                        (month,),
                    )
                    weather_rows, unique_hours = cursor.fetchone()

                    if (
                        rows != expected_rows
                        or amount != expected_amount
                        or mart_rows != rows
                        or mart_amount != amount
                        or weather_rows != unique_hours
                        or weather_rows == 0
                    ):
                        raise ValueError(
                            f"AUDIT_FAILED month={month} "
                            f"published={expected_rows}/{expected_amount} "
                            f"fact={rows}/{amount} "
                            f"mart={mart_rows}/{mart_amount} "
                            f"weather={weather_rows}/{unique_hours}"
                        )
                    print(
                        f"AUDIT_PASS month={month} trips={rows} "
                        f"amount={amount} weather_hours={weather_rows}"
                    )
        finally:
            connection.close()

    reconcile()


taxi_warehouse_audit()
