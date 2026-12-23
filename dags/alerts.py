"""Email alerts for market-bars DAGs. Airflow imports stay inside functions."""

from __future__ import annotations

import html
import json
import logging
import os
from pathlib import Path

ALERT_EMAIL_TO_ENV = "ALERT_EMAIL_TO"
_SMTP_CONN_ID = "smtp_default"
_log = logging.getLogger(__name__)


def _recipients() -> list[str]:
    raw = os.environ.get(ALERT_EMAIL_TO_ENV, "")
    return [part.strip() for part in raw.split(",") if part.strip()]


def failure_callbacks() -> list:
    recipients = _recipients()
    if not recipients:
        return []
    from airflow.providers.smtp.notifications.smtp import SmtpNotifier

    return [
        SmtpNotifier(
            to=recipients,
            from_email=None,
            subject="[massive-etl] FAILED {{ dag.dag_id }}.{{ ti.task_id }}",
            html_content=(
                "dag_id={{ dag.dag_id }}<br>"
                "task_id={{ ti.task_id }}<br>"
                "run_id={{ run_id }}<br>"
                "try_number={{ ti.try_number }}<br>"
                "log={{ ti.log_url }}"
                "{% if exception %}<br>exception={{ exception }}{% endif %}"
            ),
            smtp_conn_id=_SMTP_CONN_ID,
        )
    ]


def send_warning(subject: str, body: str) -> None:
    recipients = _recipients()
    if not recipients:
        return
    from airflow.providers.smtp.hooks.smtp import SmtpHook

    try:
        with SmtpHook(smtp_conn_id=_SMTP_CONN_ID) as hook:
            hook.send_email_smtp(
                to=recipients,
                subject=f"[massive-etl] WARNING {subject}",
                html_content=html.escape(body).replace("\n", "<br>"),
            )
    except Exception:
        # A warning email must not fail an otherwise-successful pipeline task.
        _log.exception("warning email failed")


def _warn_line(result: dict) -> str:
    parts = [str(result.get("unique_id", "")), "warn"]
    if result.get("failures") is not None:
        parts.append(f"failures={result['failures']}")
    if result.get("message"):
        parts.append(str(result["message"]))
    if result.get("max_loaded_at"):
        parts.append(f"max_loaded_at={result['max_loaded_at']}")
    return " ".join(part for part in parts if part)


def dbt_warnings(target_dir: Path) -> list[str]:
    lines: list[str] = []
    for name in ("run_results.json", "sources.json"):
        path = target_dir / name
        if not path.is_file():
            continue
        payload = json.loads(path.read_text(encoding="utf-8"))
        for result in payload.get("results") or []:
            if result.get("status") == "warn":
                lines.append(_warn_line(result))
    return lines
