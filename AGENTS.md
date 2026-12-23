# Agent notes

`README.md` is the system description. Change this file only when a command or a contract below changes.

## Commands

Python 3.14, one repo-root `.venv`. No uv, Poetry, lock file, or `pip install .`. CI uses the runner Python and the same two installs.

```text
python -m pip install -r requirements.txt
python -m pip install --group dev
python -m ruff check
python -m ruff format --check
python -m pytest
```

From `transform/`:

```text
dbt deps --profiles-dir .
dbt parse --profiles-dir .
dbt build --profiles-dir .
dbt source freshness --profiles-dir .
```

`dbt parse` needs no warehouse. `dbt build` and `dbt source freshness` run against Snowflake. Keep `dbt-core` and `dbt-snowflake` on 1.12.x.

## Contracts

- Do not read `.env`. `.env.example` lists names only. `transform/profiles.yml` uses `env_var` only. dbt reads a gitignored `transform/.env` link to the root `.env`. Region is `AWS_DEFAULT_REGION` only.
- No `src/`, `lib/`, or `utils/`. Search `extract/`, `load/`, `dags/`, and `transform/` before adding a function. Leave `extract/__init__.py` empty.
- One grouped Massive request per market date. Extract and load drop no rows and rename no columns. Cleansing stays in SQL. Call `load_local_env()` once at the start of `main`, before any getter. `SNOWFLAKE_DATABASE` defaults to `MARKET` and is overridable for isolated CI clones. Schema, tables, stage, file format, and `bronze/daily_bars` stay hard-coded. The extract fails on removed or retyped standard vendor fields and only warns on new fields.
- Do not dedupe silver. `generate_schema_name` returns the custom schema as-is. Gold is `dim_date`, `dim_ticker`, and one fact `fact_daily_bar` with session measures on that fact. `dollar_volume` is `close * volume`.
- pytest must not open live S3, Massive, or Snowflake. Lock those contracts in tests rather than internal structure.
- Do not add the `massive` package, a second venv, or looser pins for Airflow.
- Alerts use the SMTP provider connection `smtp_default` and `ALERT_EMAIL_TO`. Do not use deprecated `email_on_failure`.
