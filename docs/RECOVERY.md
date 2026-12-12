# Recovery fixture

Run `bash scripts/test.sh recovery` from Codespaces after bootstrap. The script creates
`warehouse_recovery` and a small lake at `/tmp/nyctaxi-recovery`. It refuses to
overwrite an existing database. It applies the production migrations and calls
the actual monthly loader with `WAREHOUSE_DB_NAME` and `WAREHOUSE_LAKE`.
The default values remain `warehouse` and `/lake`.

| Check | Expected result |
|---|---|
| Publish, retry, and force rebuild | Two trips and signed total 20.00 stay constant; the forced run has a new run ID. |
| Failure after COPY or before commit | Previous published run and facts remain intact. |
| Missing or duplicate weather hour | Reject input; previous published run remains intact. |
| Failure after commit | Command fails, but corrected month is fully published; retry returns `ALREADY_PUBLISHED`. |
| Old expected run ID | Replacement is rejected without changing published facts. |
| Two contenders | One replacement succeeds; the other rejects the changed run ID. |

The test deliberately injects failures only when the database name differs from
`warehouse`. Its dataset has 744 hourly weather records and two trip rows.
The database uses the existing PostgreSQL server, with a separate database and
fixture files on the separate `/tmp` disk. It does not exercise a separate
PostgreSQL volume or the delayed-source `waiting_source` path yet.

After collecting results, remove the fixture manually if no longer needed:

```bash
docker compose exec -T postgres dropdb -U postgres warehouse_recovery
rm -r /tmp/nyctaxi-recovery
```

Do not remove the production `warehouse` database or `/tmp/nyctaxi-stage`.
