from airflow.sdk import dag, task


@dag(
    dag_id="taxi_zone_reference",
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["taxi", "reference", "maps"],
)
def taxi_zone_reference():
    @task
    def fetch_reference():
        import subprocess
        import sys

        subprocess.run(
            [sys.executable, "/opt/airflow/src/ingest/zones.py"],
            check=True,
        )

    @task
    def build_geojson():
        import subprocess
        import sys

        subprocess.run(
            [sys.executable, "/opt/airflow/src/ingest/zone_geojson.py"],
            check=True,
        )

    @task
    def verify_reference():
        import csv
        import json
        from pathlib import Path

        root = Path("/lake/bronze/zones")
        pointer = json.loads((root / "published.json").read_text())
        version_dir = Path(pointer["path"])
        with (version_dir / "lookup.csv").open(
            newline="", encoding="utf-8-sig"
        ) as stream:
            lookup_ids = {
                int(row["LocationID"]) for row in csv.DictReader(stream)
            }

        geojson = json.loads(Path("/maps/zones.geojson").read_text())
        map_ids = [
            int(feature["properties"]["LocationID"])
            for feature in geojson["features"]
        ]
        if len(lookup_ids) != 265:
            raise ValueError(f"Expected 265 lookup zones, found {len(lookup_ids)}")
        if len(map_ids) != 263 or len(map_ids) != len(set(map_ids)):
            raise ValueError("Expected 263 unique map features")
        if not set(map_ids).issubset(lookup_ids):
            raise ValueError("Map contains zones absent from lookup")
        if set(lookup_ids) - set(map_ids) != {264, 265}:
            raise ValueError("Unexpected unmappable zone IDs")
        print(
            f"REFERENCE_PASS version={pointer['version']} "
            f"lookup={len(lookup_ids)} map={len(map_ids)}"
        )

    fetched = fetch_reference()
    mapped = build_geojson()
    checked = verify_reference()
    fetched >> mapped >> checked


taxi_zone_reference()
