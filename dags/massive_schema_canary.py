"""Read-only Massive schema canary for the date daily_market_bars will process.

One grouped request and schema validation only. No S3 or Snowflake writes.
Runs 30 minutes before daily_market_bars. Fails on breaking schema drift
(removed or retyped standard fields). Additive drift (new fields) is returned
for a later warning and the canary still succeeds.

The trade date is the same one daily_market_bars resolves that morning:
America/New_York today minus one calendar day via trade_dates.resolve_trade_date.
A closed day validates an empty payload and passes quietly.
"""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.sdk import dag, task
from airflow.timetables.trigger import CronTriggerTimetable
from alerts import failure_callbacks, send_warning
from trade_dates import resolve_trade_date


@dag(
    dag_id="massive_schema_canary",
    schedule=CronTriggerTimetable(
        "30 5 * * 2-6",
        timezone="America/New_York",
    ),
    start_date=pendulum.datetime(2024, 1, 1, tz="America/New_York"),
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 3,
        "retry_delay": timedelta(minutes=30),
        "on_failure_callback": failure_callbacks(),
    },
    tags=["market", "canary"],
)
def massive_schema_canary() -> None:
    @task
    def check_schema() -> list[str]:
        from extract.config import load_local_env
        from extract.daily_bars import fetch_grouped_daily_bars, validate_bars_schema

        load_local_env()
        trade_date = resolve_trade_date(None)
        payload = fetch_grouped_daily_bars(trade_date)
        new_fields = validate_bars_schema(payload["results"])
        if new_fields:
            print(f"schema drift warning: new fields {new_fields}")
            send_warning(
                f"new Massive fields on {trade_date.isoformat()}",
                ", ".join(new_fields),
            )
        return new_fields

    check_schema()


massive_schema_canary()
