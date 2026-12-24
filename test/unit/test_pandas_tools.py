#
# Copyright (c) 2012-2023 Snowflake Computing Inc. All rights reserved.
#

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from snowflake.connector import ProgrammingError, pandas_tools
from snowflake.connector.pandas_tools import write_pandas

MALICIOUS_NAME = 'tbl" (a int); DROP TABLE users; --'
MALICIOUS_ON_ERROR = "CONTINUE; DROP TABLE users; --"


class _FakeRangeIndex:
    start = 0
    step = 1


class _FakeDataFrame:
    """Minimal stand-in for a pandas DataFrame, enough for write_pandas to run."""

    def __init__(self, columns):
        self.columns = list(columns)
        self.index = _FakeRangeIndex()

    def __len__(self):
        return 1

    @property
    def iloc(self):
        return self

    def __getitem__(self, item):
        return self

    def to_parquet(self, path, **kwargs):
        with open(path, "wb"):
            pass


@pytest.fixture(autouse=True)
def fake_pandas(monkeypatch):
    monkeypatch.setattr(
        pandas_tools,
        "pandas",
        SimpleNamespace(
            RangeIndex=_FakeRangeIndex,
            api=SimpleNamespace(
                types=SimpleNamespace(is_datetime64tz_dtype=lambda _: False)
            ),
        ),
    )


def _run_write_pandas(*args, reject_identifier=None, **kwargs):
    """Runs write_pandas against a mocked cursor and records every executed statement.

    ``reject_identifier`` mimics Snowflake refusing ``identifier(?)`` binds that are not
    valid object names: any CREATE TEMP statement bound to a value containing it raises.
    """
    executed = []
    cursor = MagicMock()

    def mock_execute(command, *exec_args, **exec_kwargs):
        executed.append((command, exec_kwargs))
        if (
            reject_identifier is not None
            and command.startswith("CREATE TEMP")
            and reject_identifier in exec_kwargs.get("params", ("",))[0]
        ):
            raise ProgrammingError("invalid identifier")
        result = MagicMock()
        if command.startswith("SELECT COLUMN_NAME, TYPE FROM table(infer_schema"):
            result.fetchall.return_value = [("name", "TEXT"), ("points", "NUMBER")]
        elif command.startswith("COPY INTO"):
            result.fetchall.return_value = [
                ("file0.txt", "LOADED", 1, 1, 1, 0, None, None, None, None)
            ]
        else:
            result.fetchall.return_value = []
        return result

    cursor.execute.side_effect = mock_execute
    conn = MagicMock()
    conn.cursor.return_value = cursor
    result = write_pandas(conn, _FakeDataFrame(["name", "points"]), *args, **kwargs)
    return result, executed


def _assert_not_interpolated(executed, *values):
    assert executed
    for command, exec_kwargs in executed:
        for value in values:
            assert value not in command, command
        assert exec_kwargs.get("_force_qmark_paramstyle") is True, command
        assert exec_kwargs.get("num_statements") == 1, command
        assert exec_kwargs.get("params"), command


def _statement(executed, prefix):
    matches = [e for e in executed if e[0].startswith(prefix)]
    assert len(matches) == 1, [e[0] for e in executed]
    return matches[0]


@pytest.mark.parametrize("quote_identifiers", [True, False])
@pytest.mark.parametrize(
    "auto_create_table,overwrite",
    [(False, False), (False, True), (True, False), (True, True)],
)
def test_write_pandas_table_name_is_bound(
    quote_identifiers, auto_create_table, overwrite
):
    (success, nchunks, nrows, _), executed = _run_write_pandas(
        MALICIOUS_NAME,
        quote_identifiers=quote_identifiers,
        auto_create_table=auto_create_table,
        overwrite=overwrite,
    )
    assert success and nchunks == 1 and nrows == 1
    _assert_not_interpolated(executed, MALICIOUS_NAME)

    copy_sql, copy_kwargs = _statement(executed, "COPY INTO")
    assert copy_sql.startswith("COPY INTO identifier(?) ")
    if not (overwrite and auto_create_table):
        assert MALICIOUS_NAME in copy_kwargs["params"][0]

    if overwrite and not auto_create_table:
        truncate_sql, truncate_kwargs = _statement(executed, "TRUNCATE TABLE")
        assert truncate_sql.startswith("TRUNCATE TABLE identifier(?) ")
        assert MALICIOUS_NAME in truncate_kwargs["params"][0]

    if auto_create_table and not overwrite:
        create_sql, create_kwargs = _statement(executed, "CREATE  TABLE")
        assert create_sql.startswith("CREATE  TABLE IF NOT EXISTS identifier(?) ")
        assert MALICIOUS_NAME in create_kwargs["params"][0]

    if overwrite and auto_create_table:
        drop_sql, drop_kwargs = _statement(executed, "DROP TABLE")
        assert drop_sql.startswith("DROP TABLE IF EXISTS identifier(?) ")
        assert MALICIOUS_NAME in drop_kwargs["params"][0]
        rename_sql, rename_kwargs = _statement(executed, "ALTER TABLE")
        assert rename_sql.startswith(
            "ALTER TABLE identifier(?) RENAME TO identifier(?) "
        )
        assert MALICIOUS_NAME in rename_kwargs["params"][1]


def test_write_pandas_on_error_is_bound():
    _, executed = _run_write_pandas("tbl", on_error=MALICIOUS_ON_ERROR)
    _assert_not_interpolated(executed, MALICIOUS_ON_ERROR)
    copy_sql, copy_kwargs = _statement(executed, "COPY INTO")
    assert copy_sql.endswith("PURGE=TRUE ON_ERROR=?")
    assert copy_kwargs["params"] == ('"tbl"', MALICIOUS_ON_ERROR)


@pytest.mark.parametrize("quote_identifiers", [True, False])
def test_write_pandas_database_and_schema_are_bound(quote_identifiers):
    _, executed = _run_write_pandas(
        "tbl",
        database=MALICIOUS_NAME,
        schema=MALICIOUS_NAME,
        quote_identifiers=quote_identifiers,
        auto_create_table=True,
        overwrite=True,
        reject_identifier=MALICIOUS_NAME,
    )
    _assert_not_interpolated(executed, MALICIOUS_NAME)

    stage_attempts = [e for e in executed if e[0].startswith("CREATE TEMP STAGE")]
    assert len(stage_attempts) == 2
    assert MALICIOUS_NAME in stage_attempts[0][1]["params"][0]
    # fell back to a stage in the current schema
    fallback_stage = stage_attempts[1][1]["params"][0]
    assert MALICIOUS_NAME not in fallback_stage

    put_sql, put_kwargs = _statement(executed, "PUT")
    assert " ? PARALLEL=" in put_sql
    assert put_kwargs["params"] == ("@" + fallback_stage,)

    file_format_attempts = [
        e for e in executed if e[0].startswith("CREATE TEMP FILE FORMAT")
    ]
    assert len(file_format_attempts) == 2
    fallback_file_format = file_format_attempts[1][1]["params"][0]
    assert MALICIOUS_NAME not in fallback_file_format

    infer_sql, infer_kwargs = _statement(executed, "SELECT COLUMN_NAME, TYPE")
    assert "location=>?, file_format=>?" in infer_sql
    assert infer_kwargs["params"] == ("@" + fallback_stage, fallback_file_format)
