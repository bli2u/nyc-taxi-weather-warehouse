from airflow.models.dagbag import DagBag

bag = DagBag(dag_folder="/opt/airflow/dags", include_examples=False)

if bag.import_errors:
    raise AssertionError(bag.import_errors)

expected = {
    "infra_smoke",
    "taxi_zone_reference",
    "taxi_weather_monthly",
    "taxi_warehouse_audit",
}
missing = expected - set(bag.dags)
if missing:
    raise AssertionError(f"Missing DAGs: {missing}")

print(f"DAG_IMPORTS=PASS COUNT={len(bag.dags)}")
