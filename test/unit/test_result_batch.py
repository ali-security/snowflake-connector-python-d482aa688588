#!/usr/bin/env python
#
# Copyright (c) 2012-2023 Snowflake Computing Inc. All rights reserved.
#

from __future__ import annotations

import logging
from collections import namedtuple
from http import HTTPStatus
from test.helpers import create_mock_response
from unittest import mock

import pytest

from snowflake.connector import DatabaseError, InterfaceError
from snowflake.connector.compat import (
    BAD_GATEWAY,
    BAD_REQUEST,
    FORBIDDEN,
    GATEWAY_TIMEOUT,
    INTERNAL_SERVER_ERROR,
    METHOD_NOT_ALLOWED,
    OK,
    REQUEST_TIMEOUT,
    SERVICE_UNAVAILABLE,
    UNAUTHORIZED,
)
from snowflake.connector.errorcode import (
    ER_FAILED_TO_CONNECT_TO_DB,
    ER_FAILED_TO_REQUEST,
)
from snowflake.connector.errors import (
    BadGatewayError,
    BadRequest,
    ForbiddenError,
    GatewayTimeoutError,
    InternalServerError,
    MethodNotAllowed,
    OtherHTTPRetryableError,
    ServiceUnavailableError,
)

try:
    from snowflake.connector.compat import TOO_MANY_REQUESTS
    from snowflake.connector.errors import TooManyRequests
    from snowflake.connector.result_batch import MAX_DOWNLOAD_RETRY, JSONResultBatch
    from snowflake.connector.vendored import requests  # NOQA

    REQUEST_MODULE_PATH = "snowflake.connector.vendored.requests"
except ImportError:
    MAX_DOWNLOAD_RETRY = None
    JSONResultBatch = None
    REQUEST_MODULE_PATH = "requests"
    TooManyRequests = None
    TOO_MANY_REQUESTS = None
from snowflake.connector.sqlstate import (
    SQLSTATE_CONNECTION_REJECTED,
    SQLSTATE_CONNECTION_WAS_NOT_ESTABLISHED,
)

MockRemoteChunkInfo = namedtuple("MockRemoteChunkInfo", "url")
chunk_info = MockRemoteChunkInfo("http://www.chunk-url.com")
result_batch = (
    JSONResultBatch(100, None, chunk_info, [], [], True) if JSONResultBatch else None
)


@mock.patch(REQUEST_MODULE_PATH + ".get")
def test_ok_response_download(mock_get):
    mock_get.return_value = create_mock_response(200)

    response = result_batch._download()

    # successful on first try
    assert mock_get.call_count == 1
    assert response.status_code == 200


@pytest.mark.skipolddriver
@pytest.mark.parametrize(
    "errcode,error_class",
    [
        (BAD_REQUEST, BadRequest),  # 400
        (FORBIDDEN, ForbiddenError),  # 403
        (METHOD_NOT_ALLOWED, MethodNotAllowed),  # 405
        (REQUEST_TIMEOUT, OtherHTTPRetryableError),  # 408
        (TOO_MANY_REQUESTS, TooManyRequests),  # 429
        (INTERNAL_SERVER_ERROR, InternalServerError),  # 500
        (BAD_GATEWAY, BadGatewayError),  # 502
        (SERVICE_UNAVAILABLE, ServiceUnavailableError),  # 503
        (GATEWAY_TIMEOUT, GatewayTimeoutError),  # 504
        (555, OtherHTTPRetryableError),  # random 5xx error
    ],
)
def test_retryable_response_download(errcode, error_class):
    """This test checks that responses which are deemed 'retryable' are handled correctly."""
    # retryable exceptions
    with mock.patch(REQUEST_MODULE_PATH + ".get") as mock_get:
        mock_get.return_value = create_mock_response(errcode)

        with mock.patch("time.sleep", return_value=None):
            with pytest.raises(error_class) as ex:
                _ = result_batch._download()
            err_msg = ex.value.msg
            if isinstance(errcode, HTTPStatus):
                assert str(errcode.value) in err_msg
            else:
                assert str(errcode) in err_msg
        assert mock_get.call_count == MAX_DOWNLOAD_RETRY


def test_unauthorized_response_download():
    """This tests that the Unauthorized response (401 status code) is handled correctly."""
    with mock.patch(REQUEST_MODULE_PATH + ".get") as mock_get:
        mock_get.return_value = create_mock_response(UNAUTHORIZED)

        with mock.patch("time.sleep", return_value=None):
            with pytest.raises(DatabaseError) as ex:
                _ = result_batch._download()
            error = ex.value
            assert error.errno == ER_FAILED_TO_CONNECT_TO_DB
            assert error.sqlstate == SQLSTATE_CONNECTION_REJECTED
            assert "401" in error.msg
        assert mock_get.call_count == MAX_DOWNLOAD_RETRY


@pytest.mark.parametrize("status_code", [201, 302])
def test_non_200_response_download(status_code):
    """This test checks that "success" codes which are not 200 still retry."""
    with mock.patch(REQUEST_MODULE_PATH + ".get") as mock_get:
        mock_get.return_value = create_mock_response(status_code)

        with mock.patch("time.sleep", return_value=None):
            with pytest.raises(InterfaceError) as ex:
                _ = result_batch._download()
            error = ex.value
            assert error.errno == ER_FAILED_TO_REQUEST
            assert error.sqlstate == SQLSTATE_CONNECTION_WAS_NOT_ESTABLISHED
        assert mock_get.call_count == MAX_DOWNLOAD_RETRY


def test_retries_until_success():
    with mock.patch(REQUEST_MODULE_PATH + ".get") as mock_get:
        error_codes = [BAD_REQUEST, UNAUTHORIZED, 201]
        # There is an OK added to the list of responses so that there is a success
        # and the retry loop ends.
        mock_responses = [create_mock_response(code) for code in error_codes + [OK]]
        mock_get.side_effect = mock_responses

        with mock.patch("time.sleep", return_value=None):
            res = result_batch._download()
            assert res.raw == "success"
        # call `get` once for each error and one last time when it succeeds
        assert mock_get.call_count == len(error_codes) + 1


@pytest.mark.skipolddriver
def test_create_batches_does_not_log_chunk_header_values(caplog):
    """SNOW-3675590: chunk header *values* can be secrets (e.g. the SSE-C
    customer key), so create_batches_from_response must log only header names.

    The previous guard ``if "encryption" not in header_key`` was a fragile
    case-sensitive substring check: it suppressed names containing the lowercase
    substring "encryption" but logged the value of every other header, including
    ones whose name merely differed in case (e.g. "Accept-Encoding").
    """
    from snowflake.connector.result_batch import create_batches_from_response

    secret_value = "U1NFLUMtY3VzdG9tZXIta2V5LXNlY3JldA=="
    data = {
        "rowtype": [],
        "total": 1,
        "rowset": [],
        "chunks": [
            {
                "url": "https://example.invalid/chunk0",
                "rowCount": 1,
                "uncompressedSize": 10,
                "compressedSize": 5,
            }
        ],
        "chunkHeaders": {
            # header name that does not contain "encryption"
            "Accept-Encoding": "gzip",
            # the real SSE-C key
            "x-amz-server-side-encryption-customer-key": secret_value,
        },
    }

    cursor = mock.MagicMock()
    with caplog.at_level(logging.DEBUG, logger="snowflake.connector.result_batch"):
        create_batches_from_response(cursor, "json", data, schema=[])

    logged = "\n".join(record.getMessage() for record in caplog.records)
    # header NAMES are safe to log, plus non-sensitive value metadata (type/len)
    assert "added chunk header: key=Accept-Encoding" in logged
    assert "value=str len=4" in logged  # metadata for "gzip" (len 4), not the value
    # but no header VALUE is ever logged (neither the benign one nor the secret)
    assert "gzip" not in logged
    assert secret_value not in logged


@pytest.mark.skipolddriver
def test_create_batches_does_not_log_mixed_case_sse_c_key(caplog):
    """SNOW-3675590: a capitalised SSE-C header name slipped past the old
    case-sensitive ``"encryption" not in header_key`` guard and its value (the
    result-encryption key) was logged."""
    from snowflake.connector.result_batch import create_batches_from_response

    secret_value = "U1NFLUMtY3VzdG9tZXIta2V5LXNlY3JldA=="
    data = {
        "rowtype": [],
        "total": 1,
        "rowset": [],
        "chunks": [
            {
                "url": "https://example.invalid/chunk0",
                "rowCount": 1,
                "uncompressedSize": 10,
                "compressedSize": 5,
            }
        ],
        "chunkHeaders": {
            "X-Amz-Server-Side-Encryption-Customer-Key": secret_value,
        },
    }

    cursor = mock.MagicMock()
    with caplog.at_level(logging.DEBUG, logger="snowflake.connector.result_batch"):
        batches = create_batches_from_response(cursor, "json", data, schema=[])

    # the key is still handed to the chunk downloader...
    assert (
        batches[1]._chunk_headers["X-Amz-Server-Side-Encryption-Customer-Key"]
        == secret_value
    )
    # ...but never written to the log
    logged = "\n".join(record.getMessage() for record in caplog.records)
    assert "key=X-Amz-Server-Side-Encryption-Customer-Key" in logged
    assert secret_value not in logged


def test_describe_value_hides_secrets_in_response_dict():
    """SNOW-3675590: describe_value on a response dict must expose keys/types/sizes
    only, never the values (which can include secrets like qrmk or presigned URLs)."""
    from snowflake.connector.secret_detector import SecretDetector

    secret = "U0VDUkVULXFybWstdmFsdWU="
    result = SecretDetector.describe_value(
        {
            "rowtype": [],
            "total": 5,
            "qrmk": secret,
            "chunkHeaders": {"x-amz-...": "secret-header-value"},
            "chunks": [{"url": "https://x.invalid?X-Amz-Signature=sig"}],
        }
    )
    assert "qrmk: str len=24" in result
    assert "chunks: list len=1" in result
    assert "chunkHeaders: dict{x-amz-...: str len=19}" in result
    assert "total: int" in result
    # no value (secret or otherwise) leaks into the summary
    assert secret not in result
    assert "secret-header-value" not in result
    assert "X-Amz-Signature" not in result


@pytest.mark.skipolddriver
def test_create_batches_error_logs_shape_not_raw_response(caplog):
    """SNOW-3675590: the malformed-response ERROR must log the structural shape
    rather than the response object — and it fires at ERROR level regardless of
    DEBUG."""
    from snowflake.connector.result_batch import create_batches_from_response

    secret_qrmk = "U0VDUkVULXFybWstdmFsdWU="
    secret_url = "https://x.invalid/c?X-Amz-Signature=DEADBEEFsignature"
    # arrow format with neither rowsetBase64 nor chunks -> malformed -> else branch
    data = {"rowtype": [], "total": 0, "qrmk": secret_qrmk, "extra": secret_url}

    cursor = mock.MagicMock()
    cursor._connection._session_parameters = {}
    with caplog.at_level(logging.ERROR, logger="snowflake.connector.result_batch"):
        try:
            create_batches_from_response(cursor, "arrow", data, schema=[])
        except Exception:
            # the empty-arrow fallback may raise under a mock cursor; the ERROR
            # line is emitted before it, which is what we are asserting on.
            pass

    logged = "\n".join(record.getMessage() for record in caplog.records)
    assert "Don't know how to construct ResultBatches" in logged
    assert "format='arrow'" in logged and "shape=" in logged
    assert secret_qrmk not in logged
    assert secret_url not in logged


@pytest.mark.skipolddriver
def test_create_batches_does_not_log_qrmk_value(caplog):
    """SNOW-3675590: the bare-qrmk (no chunkHeaders) path must not log the key.

    Drives the real create_batches_from_response into the `elif qrmk` branch and
    asserts it ran (SSE-C key plumbed into chunk headers) while the key is not
    logged.
    """
    from snowflake.connector.result_batch import (
        SSE_C_ALGORITHM,
        SSE_C_KEY,
        create_batches_from_response,
    )

    secret_qrmk = "U1NFLUMtYWVzMjU2LXFybWstc2VjcmV0LWtleQ=="
    data = {
        "rowtype": [],
        "total": 1,
        "rowset": [],
        "qrmk": secret_qrmk,
        # no chunkHeaders -> the elif qrmk branch is taken
        "chunks": [
            {
                "url": "https://example.invalid/chunk0",
                "rowCount": 1,
                "uncompressedSize": 10,
                "compressedSize": 5,
            }
        ],
    }

    cursor = mock.MagicMock()
    with caplog.at_level(logging.DEBUG, logger="snowflake.connector.result_batch"):
        batches = create_batches_from_response(cursor, "json", data, schema=[])

    # Prove the elif-qrmk branch actually ran: the SSE-C key is plumbed from
    # qrmk into the remote chunk's headers (so this is really testing that path).
    remote_batch = batches[1]
    assert remote_batch._chunk_headers[SSE_C_ALGORITHM] == "AES256"
    assert remote_batch._chunk_headers[SSE_C_KEY] == secret_qrmk

    # ...but the key is never written to the log.
    logged = "\n".join(record.getMessage() for record in caplog.records)
    assert "qrmk is present" in logged
    assert secret_qrmk not in logged
    assert "MaskedMessageData" not in logged
