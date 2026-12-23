import json
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from unittest.mock import patch

import boto3
import pytest
from moto import mock_aws

import load.copy_daily_bars as load_mod
from extract.daily_bars import REQUEST_PARAMS
from load.copy_daily_bars import copy_daily_bars, main

FRIDAY = date(2024, 3, 15)
SATURDAY = date(2024, 3, 16)
BUCKET = "test-daily-bars-bucket"
PREFIX = f"bronze/daily_bars/trade_date={FRIDAY.isoformat()}"


@pytest.fixture(autouse=True)
def _env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("S3_BUCKET", BUCKET)
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("SNOWFLAKE_ACCOUNT", "test-account")
    monkeypatch.setenv("SNOWFLAKE_USER", "test-user")
    monkeypatch.setenv("SNOWFLAKE_PRIVATE_KEY_PATH", "rsa_key.p8")
    monkeypatch.setenv("SNOWFLAKE_WAREHOUSE", "test-wh")
    monkeypatch.setenv("SNOWFLAKE_ROLE", "LOADER")
    monkeypatch.delenv("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE", raising=False)
    monkeypatch.delenv("SNOWFLAKE_DATABASE", raising=False)


def _manifest(
    *,
    trade_date: date = FRIDAY,
    row_count: int = 1,
    request_params: dict | None = None,
    api_status: str = "OK",
    extracted_at: str = "2024-03-16T10:00:00+00:00",
    request_id: str | None = "req-1",
) -> dict:
    return {
        "trade_date": trade_date.isoformat(),
        "row_count": row_count,
        "extracted_at": extracted_at,
        "request_id": request_id,
        "api_status": api_status,
        "request_params": REQUEST_PARAMS if request_params is None else request_params,
    }


def _put_landing(
    *,
    trade_date: date = FRIDAY,
    row_count: int = 1,
    manifest: dict | None = None,
) -> None:
    s3 = boto3.client("s3", region_name="us-east-1")
    try:
        s3.create_bucket(Bucket=BUCKET)
    except s3.exceptions.BucketAlreadyOwnedByYou:
        pass
    prefix = f"bronze/daily_bars/trade_date={trade_date.isoformat()}"
    body = (
        manifest
        if manifest is not None
        else _manifest(trade_date=trade_date, row_count=row_count)
    )
    # Parquet first, then manifest, matching the extract commit order.
    s3.put_object(Bucket=BUCKET, Key=f"{prefix}/bars.parquet", Body=b"parquet")
    s3.put_object(
        Bucket=BUCKET,
        Key=f"{prefix}/manifest.json",
        Body=(json.dumps(body) + "\n").encode("utf-8"),
    )


class FakeCursor:
    def __init__(
        self,
        *,
        copy_rows: list[dict] | None = None,
        updated: int = 1,
        dated: int = 1,
        fail_on: str | None = None,
    ) -> None:
        self.calls: list[tuple[str, dict | None]] = []
        self.copy_rows = (
            copy_rows
            if copy_rows is not None
            else [{"status": "LOADED", "rows_loaded": 1}]
        )
        self.updated = updated
        self.dated = dated
        self.fail_on = fail_on
        self._last_kind: str | None = None

    def execute(self, sql: str, params: dict | None = None):
        text = " ".join(sql.split())
        self.calls.append((text, params))
        upper = text.upper()
        if upper.startswith("DELETE"):
            self._last_kind = "delete"
        elif upper.startswith("COPY"):
            self._last_kind = "copy"
        elif upper.startswith("UPDATE"):
            self._last_kind = "update"
        elif upper.startswith("SELECT"):
            self._last_kind = "count"
        elif upper.startswith("MERGE"):
            self._last_kind = "merge"
        else:
            self._last_kind = "other"
        if self.fail_on == self._last_kind:
            raise RuntimeError(f"{self._last_kind} failed")
        return self

    def fetchall(self):
        assert self._last_kind == "copy"
        return list(self.copy_rows)

    def fetchone(self):
        if self._last_kind == "update":
            return {"number of rows updated": self.updated}
        if self._last_kind == "count":
            return {"dated": self.dated}
        return None


class FakeConnection:
    def __init__(self, cursor: FakeCursor) -> None:
        self._cursor = cursor
        self.committed = False
        self.rolled_back = False
        self.closed = False

    def cursor(self, *args, **kwargs):
        return self._cursor

    def commit(self) -> None:
        self.committed = True

    def rollback(self) -> None:
        self.rolled_back = True

    def close(self) -> None:
        self.closed = True


def _kinds(cursor: FakeCursor) -> list[str]:
    kinds = []
    for sql, _ in cursor.calls:
        upper = sql.upper()
        if upper.startswith("DELETE"):
            kinds.append("delete")
        elif upper.startswith("COPY"):
            kinds.append("copy")
        elif upper.startswith("UPDATE"):
            kinds.append("update")
        elif upper.startswith("SELECT"):
            kinds.append("count")
        elif upper.startswith("MERGE"):
            kinds.append("merge")
        else:
            kinds.append("other")
    return kinds


@mock_aws
def test_good_load_runs_delete_copy_update_count_merge_and_commits() -> None:
    _put_landing(row_count=1)
    cursor = FakeCursor(updated=1, dated=1)
    connection = FakeConnection(cursor)
    connect_kwargs: dict = {}

    def fake_connect(**kwargs):
        connect_kwargs.update(kwargs)
        return connection

    with patch.object(
        load_mod.snowflake.connector, "connect", side_effect=fake_connect
    ):
        copy_daily_bars(FRIDAY)

    assert _kinds(cursor) == ["delete", "copy", "update", "count", "merge"]
    assert connection.committed is True
    assert connection.rolled_back is False
    assert connection.closed is True

    assert connect_kwargs["authenticator"] == "SNOWFLAKE_JWT"
    assert connect_kwargs["database"] == "MARKET"
    assert connect_kwargs["autocommit"] is False
    assert connect_kwargs["session_parameters"] == {
        "QUERY_TAG": "daily_bars_load",
        "STATEMENT_TIMEOUT_IN_SECONDS": "600",
        "QUOTED_IDENTIFIERS_IGNORE_CASE": "FALSE",
    }
    assert "private_key_file_pwd" not in connect_kwargs

    copy_sql = cursor.calls[1][0]
    assert "MATCH_BY_COLUMN_NAME = CASE_SENSITIVE" in copy_sql
    assert "INCLUDE_METADATA = (extracted_at = METADATA$FILE_LAST_MODIFIED)" in copy_sql
    assert "FORCE = TRUE" in copy_sql
    assert f"FILES = ('trade_date={FRIDAY.isoformat()}/bars.parquet')" in copy_sql
    assert "PURGE" not in copy_sql.upper()

    update_sql, update_params = cursor.calls[2]
    assert "WHERE trade_date IS NULL" in update_sql
    assert (
        "TO_DATE(CONVERT_TIMEZONE('UTC', 'America/New_York', "
        'TO_TIMESTAMP_NTZ("t", 3))) = %(trade_date)s'
    ) in update_sql
    assert update_params == {"trade_date": FRIDAY}

    merge_params = cursor.calls[4][1]
    assert merge_params is not None
    assert merge_params["row_count"] == 1
    assert merge_params["api_status"] == "OK"
    assert merge_params["request_id"] == "req-1"
    assert merge_params["extracted_at"] == datetime(2024, 3, 16, 10, 0, 0)


@mock_aws
def test_zero_row_load_commits_and_merges_audit_row() -> None:
    _put_landing(trade_date=SATURDAY, row_count=0)
    cursor = FakeCursor(
        copy_rows=[{"status": "LOADED", "rows_loaded": 0}],
        updated=0,
        dated=0,
    )
    connection = FakeConnection(cursor)

    with patch.object(
        load_mod.snowflake.connector,
        "connect",
        return_value=connection,
    ):
        copy_daily_bars(SATURDAY)

    assert connection.committed is True
    assert connection.rolled_back is False
    assert _kinds(cursor) == ["delete", "copy", "update", "count", "merge"]
    assert cursor.calls[4][1] is not None
    assert cursor.calls[4][1]["row_count"] == 0


@mock_aws
@pytest.mark.parametrize(
    "setup",
    [
        "missing_manifest",
        "missing_parquet",
        "wrong_date",
        "adjusted_true",
        "bad_row_count",
        "blank_api_status",
        "parquet_newer",
    ],
)
def test_manifest_failures_issue_no_sql(setup: str) -> None:
    s3 = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket=BUCKET)

    if setup == "missing_manifest":
        s3.put_object(Bucket=BUCKET, Key=f"{PREFIX}/bars.parquet", Body=b"parquet")
    elif setup == "missing_parquet":
        s3.put_object(
            Bucket=BUCKET,
            Key=f"{PREFIX}/manifest.json",
            Body=(json.dumps(_manifest()) + "\n").encode("utf-8"),
        )
    elif setup == "wrong_date":
        _put_landing(manifest=_manifest(trade_date=SATURDAY, row_count=1))
    elif setup == "adjusted_true":
        _put_landing(
            manifest=_manifest(
                request_params={"adjusted": "true", "include_otc": "false"}
            )
        )
    elif setup == "bad_row_count":
        _put_landing(manifest=_manifest(row_count=-1))
    elif setup == "blank_api_status":
        body = _manifest()
        body["api_status"] = "  "
        _put_landing(manifest=body)
    elif setup == "parquet_newer":
        _put_landing(row_count=1)
        # moto can keep the same LastModified on a quick overwrite, so skew
        # the timestamps on the client the loader builds.
        earlier = datetime(2024, 3, 16, 10, 0, 0, tzinfo=UTC)
        later = earlier + timedelta(seconds=5)
        real_client = boto3.client("s3", region_name="us-east-1")
        real_get = real_client.get_object
        real_head = real_client.head_object

        def skewed_client(*args, **kwargs):
            def get_object(**kw):
                response = real_get(**kw)
                response["LastModified"] = earlier
                return response

            def head_object(**kw):
                response = real_head(**kw)
                response["LastModified"] = later
                return response

            real_client.get_object = get_object  # type: ignore[method-assign]
            real_client.head_object = head_object  # type: ignore[method-assign]
            return real_client

        with (
            patch.object(load_mod.boto3, "client", side_effect=skewed_client),
            patch.object(load_mod.snowflake.connector, "connect") as mocked_connect,
        ):
            with pytest.raises(RuntimeError, match="manifest mismatch"):
                copy_daily_bars(FRIDAY)
            mocked_connect.assert_not_called()
        return
    else:
        raise AssertionError(setup)

    with patch.object(load_mod.snowflake.connector, "connect") as mocked_connect:
        with pytest.raises(RuntimeError, match="manifest mismatch|missing landing"):
            copy_daily_bars(FRIDAY)
        mocked_connect.assert_not_called()


@mock_aws
@pytest.mark.parametrize(
    ("cursor_kwargs", "match"),
    [
        ({"fail_on": "copy"}, "copy failed|snowflake load failed"),
        (
            {
                "copy_rows": [
                    {
                        "status": "LOAD_SKIPPED",
                        "rows_loaded": 0,
                        "first_error": "already loaded",
                    }
                ]
            },
            r"copy status 'LOAD_SKIPPED'.*first_error='already loaded'",
        ),
        (
            {
                "copy_rows": [{"status": "LOADED", "rows_loaded": 2}],
                "updated": 1,
                "dated": 1,
            },
            "row count mismatch",
        ),
        (
            {
                "copy_rows": [{"status": "LOADED", "rows_loaded": 1}],
                "updated": 0,
                "dated": 1,
            },
            "row count mismatch",
        ),
        (
            {
                "copy_rows": [{"status": "LOADED", "rows_loaded": 1}],
                "updated": 1,
                "dated": 0,
            },
            "trade_date check failed",
        ),
    ],
)
def test_snowflake_failures_roll_back_without_commit(
    cursor_kwargs: dict, match: str
) -> None:
    _put_landing(row_count=1)
    cursor = FakeCursor(**cursor_kwargs)
    connection = FakeConnection(cursor)

    with patch.object(
        load_mod.snowflake.connector,
        "connect",
        return_value=connection,
    ):
        with pytest.raises(RuntimeError, match=match):
            copy_daily_bars(FRIDAY)

    assert connection.committed is False
    assert connection.rolled_back is True
    assert connection.closed is True
    assert "merge" not in _kinds(cursor)


@mock_aws
@pytest.mark.parametrize(
    ("copy_rows", "match"),
    [
        ([], r"copy status returned 0 rows"),
        (
            [{"status": "LOAD_FAILED", "rows_loaded": 0, "first_error": "bad parquet"}],
            r"copy status 'LOAD_FAILED'.*first_error='bad parquet'",
        ),
        (
            [{"status": "LOADED", "rows_loaded": 1}],
            "row count mismatch",
        ),
    ],
)
def test_zero_row_copy_failures_roll_back_without_merge(
    copy_rows: list[dict], match: str
) -> None:
    _put_landing(trade_date=SATURDAY, row_count=0)
    cursor = FakeCursor(copy_rows=copy_rows, updated=0, dated=0)
    connection = FakeConnection(cursor)

    with patch.object(
        load_mod.snowflake.connector,
        "connect",
        return_value=connection,
    ):
        with pytest.raises(RuntimeError, match=match):
            copy_daily_bars(SATURDAY)

    assert connection.committed is False
    assert connection.rolled_back is True
    assert connection.closed is True
    assert "merge" not in _kinds(cursor)


@mock_aws
def test_non_loaded_copy_includes_missing_first_error() -> None:
    _put_landing(row_count=1)
    cursor = FakeCursor(
        copy_rows=[{"status": "PARTIALLY_LOADED", "rows_loaded": 0}],
        updated=1,
        dated=1,
    )
    connection = FakeConnection(cursor)

    with patch.object(
        load_mod.snowflake.connector,
        "connect",
        return_value=connection,
    ):
        with pytest.raises(
            RuntimeError,
            match=r"copy status 'PARTIALLY_LOADED'.*first_error=None",
        ):
            copy_daily_bars(FRIDAY)

    assert connection.committed is False
    assert connection.rolled_back is True
    assert "merge" not in _kinds(cursor)


@mock_aws
def test_snowflake_database_override_targets_clone(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("SNOWFLAKE_DATABASE", "MARKET_CI_42")
    _put_landing(row_count=1)
    cursor = FakeCursor(updated=1, dated=1)
    connection = FakeConnection(cursor)
    connect_kwargs: dict = {}

    def fake_connect(**kwargs):
        connect_kwargs.update(kwargs)
        return connection

    with patch.object(
        load_mod.snowflake.connector, "connect", side_effect=fake_connect
    ):
        copy_daily_bars(FRIDAY)

    assert connect_kwargs["database"] == "MARKET_CI_42"
    assert _kinds(cursor) == ["delete", "copy", "update", "count", "merge"]
    for sql, _ in cursor.calls:
        assert "MARKET_CI_42.RAW." in sql
        assert "MARKET.RAW." not in sql
    copy_sql = cursor.calls[1][0]
    assert "@MARKET_CI_42.RAW.BRONZE_DAILY_BARS" in copy_sql
    assert "MARKET_CI_42.RAW.DAILY_BARS_PARQUET" in copy_sql


@mock_aws
@pytest.mark.parametrize(
    "database",
    [
        "MARKET; DROP DATABASE MARKET",
        "MARKET.RAW",
        "123BAD",
        "MARKET CI",
    ],
)
def test_invalid_snowflake_database_raises_before_connect(
    monkeypatch: pytest.MonkeyPatch, database: str
) -> None:
    monkeypatch.setenv("SNOWFLAKE_DATABASE", database)
    _put_landing(row_count=1)
    with patch.object(load_mod.snowflake.connector, "connect") as connect:
        with pytest.raises(RuntimeError, match="SNOWFLAKE_DATABASE"):
            copy_daily_bars(FRIDAY)
        connect.assert_not_called()


def test_missing_snowflake_setting_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("SNOWFLAKE_ACCOUNT", raising=False)
    with mock_aws():
        _put_landing(row_count=1)
        with patch.object(load_mod.snowflake.connector, "connect") as connect:
            with pytest.raises(RuntimeError, match="SNOWFLAKE_ACCOUNT is not set"):
                copy_daily_bars(FRIDAY)
            connect.assert_not_called()


def test_missing_bucket_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("S3_BUCKET", raising=False)
    with patch.object(load_mod.snowflake.connector, "connect") as connect:
        with pytest.raises(RuntimeError, match="S3_BUCKET is not set"):
            copy_daily_bars(FRIDAY)
        connect.assert_not_called()


@mock_aws
def test_main_accepts_iso_date() -> None:
    _put_landing(row_count=1)
    cursor = FakeCursor(updated=1, dated=1)
    connection = FakeConnection(cursor)

    with (
        patch.object(load_mod, "load_local_env"),
        patch.object(
            load_mod.snowflake.connector,
            "connect",
            return_value=connection,
        ),
    ):
        main([FRIDAY.isoformat()])

    assert connection.committed is True
    assert connection.closed is True


@mock_aws
def test_passphrase_passed_when_set(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE", "secret")
    _put_landing(row_count=1)
    cursor = FakeCursor(updated=1, dated=1)
    connection = FakeConnection(cursor)
    connect_kwargs: dict = {}

    def fake_connect(**kwargs):
        connect_kwargs.update(kwargs)
        return connection

    with patch.object(
        load_mod.snowflake.connector, "connect", side_effect=fake_connect
    ):
        copy_daily_bars(FRIDAY)

    assert connect_kwargs["private_key_file_pwd"] == "secret"


def test_bootstrap_sets_quoted_identifiers_before_daily_bars_table() -> None:
    text = Path("snowflake/bootstrap.sql").read_text(encoding="utf-8")
    alter = text.index("ALTER SESSION SET QUOTED_IDENTIFIERS_IGNORE_CASE = FALSE")
    create = text.index("CREATE TABLE IF NOT EXISTS MARKET.RAW.DAILY_BARS")
    assert alter < create


def test_bootstrap_locks_loader_names() -> None:
    text = Path("snowflake/bootstrap.sql").read_text(encoding="utf-8")
    assert "CREATE WAREHOUSE IF NOT EXISTS LOAD_WH" in text
    assert "CREATE USER IF NOT EXISTS LOADER_USER" in text
    assert "GRANT ROLE LOADER TO USER LOADER_USER" in text
    assert "<warehouse>" not in text
    assert "<loader-user>" not in text


def test_ci_role_quota_covers_integration_runs() -> None:
    text = Path("snowflake/ci_role.sql").read_text(encoding="utf-8")
    assert text.count("CREDIT_QUOTA = 5") == 2
    assert "CREDIT_QUOTA = 2" not in text


def test_ci_role_grants_clone_and_stage_usage() -> None:
    text = Path("snowflake/ci_role.sql").read_text(encoding="utf-8")
    assert "GRANT CREATE DATABASE ON ACCOUNT TO ROLE CI_READER;" not in text
    assert "GRANT ROLE SYSADMIN TO USER CI_USER;" in text
    assert "GRANT USAGE ON INTEGRATION MARKET_LAKE TO ROLE CI_READER;" in text
    assert (
        "GRANT USAGE ON STAGE MARKET.RAW.BRONZE_DAILY_BARS TO ROLE CI_READER;" in text
    )
    assert (
        "GRANT USAGE ON FILE FORMAT MARKET.RAW.DAILY_BARS_PARQUET TO ROLE CI_READER;"
        in text
    )


def test_ci_workflow_runs_snowflake_integration_on_clone() -> None:
    text = Path(".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert "snowflake-integration:" in text
    assert "CLONE_DB" in text
    assert "CLONE MARKET" in text
    assert "dbt build" in text
    assert "dbt source freshness" in text
    assert "DROP DATABASE IF EXISTS" in text
    assert "if: always()" in text
    assert "SNOWFLAKE_ROLE: SYSADMIN" in text
    assert "RAW.DAILY_BARS TO ROLE CI_READER" in text
    assert "INFORMATION_SCHEMA.TABLES" in text
    assert '"massive_schema_canary"' in text


def test_canary_dag_validates_without_writes() -> None:
    text = Path("dags/massive_schema_canary.py").read_text(encoding="utf-8")
    assert 'dag_id="massive_schema_canary"' in text
    assert '"30 5 * * 2-6"' in text
    assert "fetch_grouped_daily_bars" in text
    assert "validate_bars_schema" in text
    assert "load_local_env()" in text
    assert "import boto3" not in text
    assert "snowflake.connector" not in text
    assert "upload_partition" not in text
    assert "subprocess" not in text
    assert "copy_daily_bars" not in text


def test_dbt_data_quality_and_freshness_wiring() -> None:
    sources = Path("transform/models/sources.yml").read_text(encoding="utf-8")
    assert (
        """          - name: trade_date
            description: Loaded market date (informational primary key).
            tests:
              - unique
              - not_null"""
        in sources
    )
    assert (
        """          - name: row_count
            description: Rows copied for that date; 0 on a closed day.
            tests:
              - not_null"""
        in sources
    )
    assert (
        """          - name: extracted_at
            description: Manifest clock, UTC.
            tests:
              - not_null"""
        in sources
    )
    assert (
        """          - name: api_status
            description: API status from the manifest.
            tests:
              - not_null"""
        in sources
    )

    reconciliation = Path("transform/tests/raw_daily_bars_loads_reconciliation.sql")
    completeness = Path("transform/tests/staging_quarantine_completeness.sql")
    threshold = Path("transform/tests/quarantine_threshold.sql")
    assert reconciliation.is_file()
    assert completeness.is_file()
    assert threshold.is_file()

    reconciliation_sql = reconciliation.read_text(encoding="utf-8")
    completeness_sql = completeness.read_text(encoding="utf-8")
    threshold_sql = threshold.read_text(encoding="utf-8")
    assert "severity = 'warn'" not in reconciliation_sql
    assert "severity = 'warn'" not in completeness_sql
    assert "severity = 'warn'" in threshold_sql
    assert "MARKET." not in reconciliation_sql
    assert "MARKET." not in completeness_sql
    assert "MARKET." not in threshold_sql

    daily = Path("dags/daily_market_bars.py").read_text(encoding="utf-8")
    backfill = Path("dags/backfill_market_bars.py").read_text(encoding="utf-8")
    assert '"source", "freshness"' in daily
    assert '"source", "freshness"' in backfill


def test_dag_alerts_use_smtp_callbacks_not_deprecated_email() -> None:
    for name in (
        "daily_market_bars.py",
        "backfill_market_bars.py",
        "massive_schema_canary.py",
    ):
        text = Path("dags", name).read_text(encoding="utf-8")
        assert '"on_failure_callback": failure_callbacks()' in text
        assert "email_on_failure" not in text
    env_example = Path(".env.example").read_text(encoding="utf-8")
    assert "ALERT_EMAIL_TO=" in env_example
    assert "AIRFLOW_CONN_SMTP_DEFAULT=" in env_example
