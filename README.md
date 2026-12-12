# NYC Taxi & Weather Warehouse

A reproducible data warehouse exploring NYC Yellow Taxi demand alongside hourly city weather. Built with Apache Airflow, Spark, PostgreSQL and Metabase using January–March 2024 data.

## Results

| Month | Accepted trips | Quarantined trips | Weather hours | Signed total amount (USD) |
|---|---:|---:|---:|---:|
| January | 2,964,550 | 74 | 744 | 79,454,065.50 |
| February | 3,007,504 | 22 | 696 | 80,073,049.72 |
| March | 3,582,485 | 143 | 743 | 97,158,083.37 |
| **Quarter** | **9,554,539** | **239** | **2,183** | **256,685,198.59** |

Source rows reconcile to accepted plus quarantined rows. Weather coverage follows New York calendar months, including leap-day February and the March daylight-saving transition. Signed totals retain negative values; eligible average fares exclude negative and missing fares.

## Architecture

```mermaid
flowchart TD
    TLC["TLC trips and zone reference"] --> Bronze["Versioned Bronze files"]
    Weather["Open-Meteo ERA5 weather"] --> Bronze
    Bronze --> Silver["Validated Silver Parquet"]
    Silver --> Warehouse["PostgreSQL dimensions and facts"]
    Warehouse --> Marts["Zone-hour analytical tables"]
    Marts --> Dashboard["Metabase dashboard"]
    Warehouse --> Audit["Reconciliation and run records"]
    Zones["TLC GeoJSON via Nginx"] --> Dashboard
    Airflow["Airflow orchestration"] -.-> Bronze
    Airflow -.-> Silver
    Airflow -.-> Warehouse
```

Bronze preserves source versions and SHA-256 checksums. Spark cleans trip data while keeping source-row identity. Invalid trips are quarantined with reasons. Python prepares hourly weather, and PostgreSQL publishes monthly facts, analytical tables and the publication record atomically.

## Data model

The warehouse uses a **galaxy schema**: trip and weather facts share the UTC-hour dimension. Trips reference pickup/dropoff zones and payment types; weather references its observation site. See the [ERD with actual foreign keys](docs/ERD.md).

- Trip grain: source month, source hash, row group and row position.
- Weather grain: site and UTC hour.
- Analytical grain: month, UTC hour and pickup zone, including zero-demand hours.
- Unmapped pickup zones are reported separately instead of disappearing from city totals.
- One Central Park weather estimate is used city-wide; this is not zone-specific weather.
- The wet/dry comparison matches local weekday and hour. It is descriptive and does not establish a causal effect of rain.

## Dashboard

![Dashboard overview](docs/evidence/dashboard-overview.webp)

The dashboard includes city totals, hourly demand, rainfall, a custom zone map, wet/dry comparisons, weighted average fare and duration, unmapped trips and publication quality.

Month filters all relevant cards. Zone and weather filters affect the map and selected analytical cards; city totals and city weather retain their city-wide scope. The hourly chart has separate trip and rainfall axes.

![JFK wet-weather example](docs/evidence/dashboard-jfk-wet.webp)

![JFK dry-weather example](docs/evidence/dashboard-jfk-dry.webp)

For January JFK pickups, the dashboard reconciles to 23,121 wet trips and 115,855 dry trips. Wet average eligible fare is $61.79 and average duration is 35.90 minutes; dry values are $62.51 and 36.99 minutes.

[Dashboard SQL](docs/dashboard/cards.sql) · [Rebuild guide](docs/dashboard/REBUILD.md) · [Independent fact validation](docs/evidence/dashboard-jfk-validation.txt)

The overview screenshot predates adding the rainfall series to the hourly chart; the SQL and rebuild guide describe the updated chart.

## Measured performance

| Comparison | Baseline median | Alternative median |
|---|---:|---:|
| PostgreSQL facts vs analytical table | 3,428.479 ms | 47.779 ms |
| Spark flat vs month-partitioned Parquet | 846.206 ms | 827.069 ms |

Measurements use January zones 1, 132 and 138, one warmup and three timed rounds. Outputs match across alternatives. PostgreSQL analytical queries were approximately 71.8 times faster in this experiment. Spark partitioning improved the median by only 2.3%, with variability and a larger total file footprint; this is not evidence of a consistent general speedup.

The quarter's zone-hour table occupies 83 MB including indexes. Rebuilding January's analytical data took 19.505 seconds in a transaction rolled back after measurement, excluding commit time. Host: two CPU cores, approximately 7.76 GiB RAM; PostgreSQL 16.16 and Spark 3.5.6.

[Methodology, plans, timings and limitations](docs/evidence/benchmark.md)

## Run in GitHub Codespaces

Docker and Docker Compose are required. The development image includes Airflow 3.1.5, Python 3.11, Spark 3.5.6, PyArrow 18.1.0 and Java 17.

```bash
bash scripts/bootstrap.sh
bash scripts/migrate.sh
```

Bootstrap generates local credentials when `.env` is absent. Forward ports 8080 (Airflow), 3000 (Metabase) and 8090 (map service). Configure the dashboard using the rebuild guide. Never commit `.env`.

Full-quarter ingestion is separate from the synthetic CI fixture. For a new month, fetch taxi and weather inputs, retain the chosen weather hash, prepare trips, transform both inputs, run Silver checks, then load the warehouse. The supported data period is January–March 2024. See the [master plan](docs/MASTER_PLAN.md) and source configuration in `config/sources.yml`.

After publication, the manual wrappers reuse the pinned weather hash:

```bash
bash scripts/run-zones.sh
bash scripts/run-month.sh 2024-01
bash scripts/run-audit.sh
```

A different build requires `EXPECTED_PUBLISHED_RUN_ID`; intentional rebuilding also uses `WAREHOUSE_FORCE_REBUILD=1`. Ordinary same-build retries return `ALREADY_PUBLISHED`.

Recurring schedules are disabled by default. A real scheduler-created audit run was validated using a temporary one-time schedule, then the original schedule was restored. The historical data range must be considered before enabling recurring monthly runs.

### Disk requirements

Quarter facts, indexes, Docker images and WAL require more space than the compressed source files. The loader checks free space before staging. This Codespaces setup mounts `/tmp/nyctaxi-stage` as a PostgreSQL temporary tablespace on a separate disk. Bootstrap restores the directory structure if ephemeral storage was cleared. Keep permanent PostgreSQL data on its named volume; do not use `docker compose down -v` on the development stack.

## Tests and CI

```bash
bash scripts/test.sh unit
bash scripts/bootstrap.sh --ci
bash scripts/smoke.sh
```

The smoke environment uses its own PostgreSQL volume and no published quarter data. A three-task Airflow DAG prepares synthetic Parquet, calls the actual monthly loader and verifies two trips, 744 weather hours and a $20.00 signed total against expected JSON. It does not test external downloads or the complete Spark transformation pipeline.

GitHub Actions builds the image, runs syntax and unit checks, imports production DAGs and runs the isolated smoke DAG. Clean-clone validation is recorded in [clean-smoke.txt](docs/evidence/clean-smoke.txt).

Recovery checks cover same-build retries, force rebuild, rollback after COPY and before commit, missing/duplicate weather hours, failure after commit, stale replacement and concurrent writers. A delayed-source check verifies waiting status and successful retry after arrival. See [recovery documentation](docs/RECOVERY.md) and [scheduled audit evidence](docs/evidence/scheduled-audit.txt).

## Sources and documentation

- [NYC TLC trip records and zone reference](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
- [Open-Meteo Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api)
- [Project plan](docs/MASTER_PLAN.md)
- [Progress and acceptance evidence](docs/PROGRESS.md)
- [KPI definitions](docs/dashboard/KPIS.md)
- [Schema migrations](sql/migrations)

Weather and taxi datasets are observational and may change upstream. Preserve hashes and versions when comparing refreshes. Third-party data remains subject to its source terms.
