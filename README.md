# NZ International Migration — Age & Net Flow Pipeline

Automated Python ETL and SQLite warehouse pipeline processing **Stats NZ** *International migration: September 2026 (estimated migration by age and sex)*.

## Architecture

```text
Stats NZ Migration CSV (55,043 rows, 2001–2026 YTD)
   └─► Python ETL (exclude uppercase TOTAL rollups across sex & age, load 34,649 leaf rows)
          └─► SQLite Warehouse (fact_migration + vw_migration_annual + vw_migration_by_age_latest)
                 └─► BI JSON Mart (nz_migration_mart.json)
```

## Run Locally

Python 3.10+ standard library only:

```bash
python etl.py
```

## Attribution

Data sourced from Stats NZ (`stats.govt.nz`), licensed under CC BY 4.0.
