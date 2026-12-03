# warehouse

dbt project and loaders for Mark's personal warehouse, BigQuery project `data-warehouse-475122` (location US). Remote: goatmark/warehouse.

## Layout

| Path | What |
|---|---|
| `models/*sources*.yml` | Raw sources (`data_life`, `data_finance_personal`, `data_finance_business`, `data_github`, `data_website`) with business-date freshness thresholds |
| `models/cln_*` | Cleaning views over raw tables |
| `models/fct_*` | Facts: infrastructure cost, LLM usage, hosting |
| `models/rpt_*`, `models/spend/` | Report models the website reads (markkhoury.me/admin) |
| `seeds/` | Resource and credential bindings for cost attribution |
| `tests/*.sql` | Singular dbt tests |
| `tests/test_*.py` | Unit tests for the loader scripts |
| `scripts/` | Loaders for infrastructure cost, hosting, operational usage and GitHub activity |

Schemas: models land in `dwh_reporting` unless `dbt_project.yml` pins them (`dwh_finance_personal`, `data_finance_business`). See `macros/generate_schema_name.sql`.

## Who loads what

| Raw dataset | Loader |
|---|---|
| `data_life`, `data_finance_personal` | goatmark/jarvis `personal-sync.mjs` (Personal BI Supabase to BigQuery, full reload) |
| `data_website` | goatmark/jarvis `website-sync.mjs` |
| `data_finance_business.mercury_transactions` | goatmark/jarvis Mercury to BigQuery |
| `data_finance_business.infra_*` | this repo, `scripts/*_sync.py` |
| `data_github` | this repo, `scripts/github_activity_sync.py` |

Schedules: `C:\Users\mmajd\Projects\JOBS.md`.

## Builds

`.github/workflows/dbt-build.yml` is the only dbt build against the warehouse (concurrency group `dbt-build`). It runs on its cron, after each infra loader, and on `workflow_dispatch`. It first runs `dbt source freshness`; the run fails only when a source with `meta.entry: loader` is past its error threshold. Manual logs (workouts, meals, shopping, weigh-ins) are reported through `dwh_reporting.rpt_source_freshness` instead.

`.github/workflows/python-tests.yml` runs `pytest tests` on every push touching `scripts/` or the tests.

## Freshness

Thresholds live only in the sources YAML, in days, on the business date (the day the workout, transaction or usage happened), never on `synced_at`. `rpt_source_freshness` is generated from those definitions: one row per monitored source with `latest_business_date`, `days_behind`, `warn_after_days`, `error_after_days`, `threshold_hours` and `status` (`ok`, `warn`, `error`, `empty`).

## Running locally

```
pip install dbt-bigquery
dbt parse --profiles-dir .
dbt source freshness --profiles-dir .
python -m pytest -q tests
```

`profiles.yml` reads the service account key from `H:/My Drive/Infra/gcp-dwh/`. Build through the workflow (`gh workflow run dbt-build.yml -R goatmark/warehouse`) so builds stay serialized.
