import json
import runpy
import subprocess
import sys
from pathlib import Path

from airflow.sdk import dag, task


@dag(dag_id='warehouse_fixture_smoke', schedule=None, catchup=False)
def warehouse_fixture_smoke():
    @task
    def prepare_fixture():
        helpers = runpy.run_path('/opt/airflow/tests/recovery.py')
        helpers['fixture']('alpha', '10.00')
        print('LOCAL_FIXTURE=READY')

    @task
    def publish_fixture():
        subprocess.run(
            [sys.executable, '/opt/airflow/src/warehouse/load_month.py', '2024-01'],
            check=True,
        )

    @task
    def verify_fixture():
        helpers = runpy.run_path('/opt/airflow/tests/recovery.py')
        actual = helpers['state']()
        expected = json.loads(Path('/opt/airflow/tests/smoke_expected.json').read_text())
        assert actual is not None
        observed = {
            'build': actual[1], 'accepted_rows': actual[2],
            'signed_total': str(actual[3]), 'fact_rows': actual[4],
            'fact_total': str(actual[5]),
        }
        assert observed == expected, (observed, expected)
        with helpers['connection']() as db, db.cursor() as cursor:
            cursor.execute('SELECT count(*) FROM dwh.fact_weather_hour')
            assert cursor.fetchone()[0] == 744
            cursor.execute('SELECT sum(trip_count) FROM mart.zone_hour_demand')
            assert cursor.fetchone()[0] == 2
        print('EXPECTED_JSON=PASS')

    prepare_fixture() >> publish_fixture() >> verify_fixture()


smoke = warehouse_fixture_smoke()
if __name__ == '__main__':
    result = smoke.test()
    if str(result.state) != 'success':
        raise SystemExit(f'Smoke DAG failed: {result.state}')
    print('AIRFLOW_SMOKE=PASS')
