#!/usr/bin/env python
from __future__ import annotations

import logging
import uuid
from unittest import mock

from snowflake.connector.connection import SnowflakeConnection
from snowflake.connector.cursor import SnowflakeCursor
from snowflake.connector.logging_utils.filters import DISABLE_LOG_SECRET_MASKING_ENV

_AWS_KEY_ID = "AKIAIOSFODNN7EXAMPLE"
_AWS_SECRET_KEY = "wJalrXUtnFEMIabcdefghij1234567890ABCDEFGH"
_COPY_WITH_CREDENTIALS = (
    "COPY INTO t FROM 's3://b/p' CREDENTIALS=("
    f"AWS_KEY_ID='{_AWS_KEY_ID}' "
    f"AWS_SECRET_KEY='{_AWS_SECRET_KEY}')"
)


def _format(query: str, max_len: int = 10240) -> str:
    """Call _format_query_for_log on a bare connection shell (no network).

    _format_query_for_log only depends on log_max_query_length.
    """
    conn = SnowflakeConnection.__new__(SnowflakeConnection)
    conn._log_max_query_length = max_len
    return conn._format_query_for_log(query)


def test_format_query_for_log_masks_password():
    # SNOW-3675590: SQL text reaching the logs must be masked at the source.
    out = _format("SELECT 'password=SuperSecret123' AS demo")
    assert "SuperSecret123" not in out
    assert "password=****" in out


def test_format_query_for_log_masks_aws_credentials():
    sql = (
        "COPY INTO t FROM 's3://b/p' CREDENTIALS=("
        "AWS_KEY_ID='AKIAIOSFODNN7EXAMPLE' "
        "AWS_SECRET_KEY='wJalrXUtnFEMIabcdefghij1234567890ABCDEFGH')"
    )
    out = _format(sql)
    assert "AKIAIOSFODNN7EXAMPLE" not in out
    assert "wJalrXUtnFEMIabcdefghij1234567890ABCDEFGH" not in out
    assert "AWS_KEY_ID='****'" in out
    assert "AWS_SECRET_KEY='****'" in out


def test_format_query_for_log_masks_sas_signature():
    out = _format("CREATE STAGE s URL='azure://x?sv=2021&sig=abcdef0123456789abcdef'")
    assert "abcdef0123456789abcdef" not in out
    assert "sig=****" in out


def test_format_query_for_log_leaves_innocuous_sql_untouched():
    out = _format("SELECT 1")
    assert out == "SELECT 1"


def test_format_query_for_log_still_truncates():
    out = _format("SELECT " + "a" * 50, max_len=20)
    assert out.endswith("...")
    assert len(out) == 23  # 20 chars + "..."


class _FakeConnection(SnowflakeConnection):
    """Connection shell with a mocked REST client (no network)."""

    def __init__(self):
        self._log_max_query_length = 10240
        self._reuse_results = None
        self._rest = mock.MagicMock()


def _assert_no_credentials(text: str) -> None:
    assert _AWS_KEY_ID not in text
    assert _AWS_SECRET_KEY not in text


def test_cancel_query_log_masks_credentials(caplog, monkeypatch):
    # SNOW-3675590: _cancel_query logged the raw SQL text. Opt out of the
    # logger-level masking filter so only the call-site masking is exercised.
    monkeypatch.setenv(DISABLE_LOG_SECRET_MASKING_ENV, "true")
    conn = _FakeConnection()
    request_id = uuid.uuid4()
    with caplog.at_level(logging.DEBUG, logger="snowflake.connector.connection"):
        conn._cancel_query(_COPY_WITH_CREDENTIALS, request_id)

    assert "_cancel_query sql=[" in caplog.text
    _assert_no_credentials(caplog.text)
    assert "AWS_KEY_ID='****'" in caplog.text
    # the abort request itself still carries the exact SQL text
    sent = conn._rest.request.call_args[0][1]
    assert sent["sqlText"] == _COPY_WITH_CREDENTIALS
    assert sent["requestId"] == str(request_id)


def test_cursor_cancel_query_log_masks_credentials(caplog, monkeypatch):
    # SNOW-3675590: SnowflakeCursor.__cancel_query logged the raw SQL text.
    monkeypatch.setenv(DISABLE_LOG_SECRET_MASKING_ENV, "true")
    conn = _FakeConnection()
    cursor = SnowflakeCursor(conn)
    cursor._sequence_counter = 1
    cursor._request_id = uuid.uuid4()
    with caplog.at_level(logging.DEBUG, logger="snowflake.connector"):
        cursor._SnowflakeCursor__cancel_query(_COPY_WITH_CREDENTIALS)

    assert "canceled. " in caplog.text
    _assert_no_credentials(caplog.text)
    assert conn._rest.request.called
