# Progress

## CP-00 — ناجحة
تم إنشاء الريبو وحفظ الخطة في docs/MASTER_PLAN.md.

## CP-01 — ناجحة
PostgreSQL وAirflow 3.1.5 وSpark 3.5.6 وMetabase وخدمة الخرائط تعمل داخل Codespaces.
نجحت DAG الاختبار infra_smoke في كتابة Parquet وقراءته.

## CP-02 — ناجحة ليناير 2024
مرجع TLC: 265 منطقة، منها 263 لها حدود GeoJSON.
الرحلات الخام: 2,964,624 صفًا، 49,961,641 بايت، 3 row groups.
الطقس الخام يغطي 744 ساعة يناير المطلوبة.
بصمات المصادر طابقت manifests، واختبار Parquet المقطوع نجح.

## CP-03 — ناجحة ليناير 2024
هوية كل صف: source_hash وrow_group وrow_in_group قبل أي تنظيف.
اختبارات وقت نيويورك نجحت لساعات الشتاء وانتقال الربيع وتكرار الخريف.
Silver trips: 2,964,550 رحلة مقبولة.
Quarantine: 74 صفًا؛ 56 انتهاء قبل البداية و18 pickup خارج شهر الملف.
Silver weather: 744 ساعة؛ 138 ممطرة و573 جافة، والباقي other_precip.
مجموع total_amount الموقّع للرحلات المقبولة: 79,454,065.50 دولار.
فحص مستقل لكل هوية صف أثبت raw = accepted + quarantined بلا فقد أو تكرار.
النتيجة: SILVER_CHECK=PASS.

## الخطوة التالية
CP-08: استكمال اختبار المصدر المتأخر والعزل على PostgreSQL volume منفصل.

<!-- CP_STATUS_START -->
## Checkpoint status

| Checkpoint | Status | Evidence / next work |
|---|---|---|
| CP-00 | Complete | Repository and master plan |
| CP-01 | Complete | PostgreSQL, Airflow, Spark, Metabase, maps |
| CP-02 | Complete | Versioned January source files and checksums |
| CP-03 | Complete | Silver data, 74 quarantined trips, 744 weather hours |
| CP-04 | Complete | Warehouse published 2,964,550 trips and 744 hours |
| CP-05 | Complete | Zone-hour grid, weather comparison, production fixture |
| CP-06 | In progress | Three DAGs and CLI runs passed; scheduled run pending |
| CP-07 | Complete | Three months published and warehouse audit passed |
| CP-08 | Complete | Recovery, concurrent publication, independent volume and delayed source passed |
| CP-09 | Pending | Performance benchmarks |
| CP-10 | Pending | Metabase dashboard and map |
| CP-11 | Pending | Clean clone and CI |
| CP-12 | Pending | Final GitHub release |

**Progress: 8 of 13 complete; 5 remaining.**
<!-- CP_STATUS_END -->

## CP-05 acceptance
- January grid: 195,672 zone-hour rows; 119,466 have zero trips.
- Mapped trips: 2,952,580; unmapped trips: 11,970; total: 2,964,550.
- Eligible fare and duration measures match fact_trip for mapped zones.
- City rain: 117.90 mm across 744 weather hours.
- Isolated database test: PRODUCTION_MART_FIXTURE=PASS.
- KPI definitions: docs/dashboard/KPIS.md.

## CP-06 progress
- Zone reference DAG, monthly January DAG, and warehouse audit DAG succeeded.
- Terminal wrappers returned DAG_SUCCESS for all three.
- Missing weather source caused DAG_FAILED without changing published January.
- Spark pool has one slot; schedules are disabled until the supported period is extended.

## CP-07 acceptance
- Published months: January, February, March 2024.
- Accepted trips: 9,554,539; quarantined trips: 239.
- Weather hours: 2,183 (744 + 696 + 743).
- March: 3,582,485 accepted trips, 143 quarantined, 743 weather hours.
- March signed total amount: 97,158,083.37.
- Warehouse audit DAG: success across all published months.
- March staging used a separate temporary tablespace on /tmp.

## CP-08 progress
- A session lock now covers the published-version check and the load.
- Replacement requires the expected published run ID; ordinary same-build retries return early.
- The isolated recovery fixture exercises force rebuild, rollback after COPY and before commit,
  weather gaps and duplicates, post-commit retry, stale replacement, and two concurrent writers.
- Run `bash scripts/test.sh recovery` in Codespaces and record actual results before closing CP-08.
- Delayed-source waiting status and recovery with a separate PostgreSQL volume remain to be tested.

## CP-08 recovery results
- Isolated loader fixture: RECOVERY=PASS.
- Idempotent force rebuild, rollback, weather validation, post-commit retry, and concurrent writers: PASS.

## CP-08 independent volume
- Separate Docker project: nyctaxi-recovery.
- Separate PostgreSQL volume: nyctaxi-recovery_recovery_data.
- Idempotent force rebuild, rollback and weather validation: PASS.
- Post-commit retry, stale replacement and concurrent writers: PASS.
- Remaining: delayed-source waiting_source and successful retry after arrival.

## CP-08 acceptance
- Recovery fixture and independent PostgreSQL volume: PASS.
- Delayed source recorded as waiting_source; arrival, publication and retry: PASS.
