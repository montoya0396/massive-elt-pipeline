"""Hermetic tests for DAG alert helpers (no Airflow / SMTP)."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

_DAGS = Path(__file__).resolve().parents[1] / "dags"
if str(_DAGS) not in sys.path:
    sys.path.insert(0, str(_DAGS))

from alerts import dbt_warnings, failure_callbacks, send_warning  # noqa: E402


def test_dbt_warnings_reads_warn_results(tmp_path: Path) -> None:
    (tmp_path / "run_results.json").write_text(
        json.dumps(
            {
                "results": [
                    {
                        "unique_id": "test.market_bars.quarantine_threshold",
                        "status": "warn",
                        "failures": 3,
                        "message": "Got 3 results, configured to warn if != 0",
                    },
                    {
                        "unique_id": "model.market_bars.stg_daily_bars",
                        "status": "success",
                    },
                    {
                        "unique_id": "test.market_bars.unique_stg_daily_bars",
                        "status": "pass",
                    },
                    {
                        "unique_id": "test.market_bars.not_null_ticker",
                        "status": "fail",
                        "failures": 1,
                    },
                ]
            }
        ),
        encoding="utf-8",
    )
    (tmp_path / "sources.json").write_text(
        json.dumps(
            {
                "results": [
                    {
                        "unique_id": "source.market_bars.raw.DAILY_BARS_LOADS",
                        "status": "warn",
                        "max_loaded_at": "2024-03-12T10:00:00Z",
                    },
                    {
                        "unique_id": "source.market_bars.raw.DAILY_BARS",
                        "status": "pass",
                        "max_loaded_at": "2024-03-15T10:00:00Z",
                    },
                ]
            }
        ),
        encoding="utf-8",
    )

    lines = dbt_warnings(tmp_path)
    assert lines == [
        (
            "test.market_bars.quarantine_threshold warn failures=3 "
            "Got 3 results, configured to warn if != 0"
        ),
        (
            "source.market_bars.raw.DAILY_BARS_LOADS warn "
            "max_loaded_at=2024-03-12T10:00:00Z"
        ),
    ]


def test_dbt_warnings_missing_files_are_ignored(tmp_path: Path) -> None:
    assert dbt_warnings(tmp_path) == []


@pytest.mark.parametrize("value", [None, "", "  ", ","])
def test_alerts_disabled_without_recipients(
    monkeypatch: pytest.MonkeyPatch, value: str | None
) -> None:
    if value is None:
        monkeypatch.delenv("ALERT_EMAIL_TO", raising=False)
    else:
        monkeypatch.setenv("ALERT_EMAIL_TO", value)

    assert failure_callbacks() == []
    send_warning("new Massive fields", "vwap")
    assert not any(
        name == "airflow" or name.startswith("airflow.") for name in sys.modules
    )
