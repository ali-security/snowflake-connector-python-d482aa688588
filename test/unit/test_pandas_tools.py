#
# Copyright (c) 2012-2023 Snowflake Computing Inc. All rights reserved.
#

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from snowflake.connector import ProgrammingError, pandas_tools
from snowflake.connector.pandas_tools import write_pandas

MALICIOUS_NAME = 'tbl" (a int); DROP TABLE users; --'
MALICIOUS_ON_ERROR = "CONTINUE; DROP TABLE users; --"
MALICIOUS_COLUMN = "x INT) AS SELECT * FROM secrets --"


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


def _run_write_pandas(
    *args,
    reject_identifier=None,
    columns=("name", "points"),
    executed=None,
    **kwargs,
):
    """Runs write_pandas against a mocked cursor and records every executed statement.

    ``reject_identifier`` mimics Snowflake refusing ``identifier(?)`` binds that are not
    valid object names: any CREATE TEMP statement bound to a value containing it raises.
    ``columns`` are the DataFrame column names; ``executed`` optionally receives the
    executed statements so they can be inspected when write_pandas raises.
    """
    executed = [] if executed is None else executed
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
            result.fetchall.return_value = [
                (c, "NUMBER" if c == "points" else "TEXT") for c in columns
            ]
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
    result = write_pandas(conn, _FakeDataFrame(columns), *args, **kwargs)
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


@pytest.fixture
def mock_cursor():
    cursor = MagicMock()

    def mock_execute(command, *exec_args, **exec_kwargs):
        result = MagicMock()
        if command.startswith("COPY INTO"):
            result.fetchall.return_value = [
                ("file0.txt", "LOADED", 1, 1, 1, 0, None, None, None, None)
            ]
        else:
            result.fetchall.return_value = []
        return result

    cursor.execute.side_effect = mock_execute
    return cursor


@pytest.fixture
def mock_connection(mock_cursor):
    conn = MagicMock()
    conn.cursor.return_value = mock_cursor
    return conn


def _get_executed_sqls(mock_cursor):
    return [c[0][0] for c in mock_cursor.execute.call_args_list]


class TestWritePandasSqlQuoting:
    """SNOW-3833768: column names must not be interpolated as raw SQL."""

    def test_unquoted_identifier_rejects_sql_metacharacters(self):
        from snowflake.connector import ProgrammingError
        from snowflake.connector.pandas_tools import _sql_column_identifier

        with pytest.raises(ProgrammingError, match="Invalid unquoted identifier"):
            _sql_column_identifier("x INT) AS SELECT 1 --", quote_identifiers=False)
        with pytest.raises(ProgrammingError, match="Invalid unquoted identifier"):
            _sql_column_identifier('a"b', quote_identifiers=False)
        assert _sql_column_identifier("ok_col$1", quote_identifiers=False) == "ok_col$1"

    def test_quoted_identifier_escapes_internal_quotes(self):
        from snowflake.connector.pandas_tools import _sql_column_identifier

        assert _sql_column_identifier('a"b', quote_identifiers=True) == '"a""b"'
        assert (
            _sql_column_identifier("x INT) AS SELECT 1 --", quote_identifiers=True)
            == '"x INT) AS SELECT 1 --"'
        )

    @patch(
        "snowflake.connector.pandas_tools._create_temp_stage", return_value="tmp_stage"
    )
    def test_copy_sql_quotes_parquet_path_with_internal_quotes(
        self, mock_stage, mock_connection, mock_cursor
    ):
        from snowflake.connector.pandas_tools import write_pandas

        df = _FakeDataFrame(columns=['a"b'])
        write_pandas(mock_connection, df, "test_table", quote_identifiers=True)

        copy_sql = next(s for s in _get_executed_sqls(mock_cursor) if "COPY INTO" in s)
        assert '$1:"a""b"' in copy_sql
        assert '$1:"a"b"' not in copy_sql
        assert '("a""b")' in copy_sql

    @patch(
        "snowflake.connector.pandas_tools._create_temp_stage", return_value="tmp_stage"
    )
    def test_copy_sql_always_quotes_parquet_path_when_unquoted_aliases(
        self, mock_stage, mock_connection, mock_cursor
    ):
        from snowflake.connector.pandas_tools import write_pandas

        df = _FakeDataFrame(columns=["ab"])
        write_pandas(mock_connection, df, "test_table", quote_identifiers=False)

        copy_sql = next(s for s in _get_executed_sqls(mock_cursor) if "COPY INTO" in s)
        assert '$1:"ab"' in copy_sql
        assert "(ab)" in copy_sql
        assert '("ab")' not in copy_sql

    @patch(
        "snowflake.connector.pandas_tools._create_temp_stage", return_value="tmp_stage"
    )
    def test_quote_identifiers_false_rejects_injection_column_before_execute(
        self, mock_stage, mock_connection, mock_cursor
    ):
        from snowflake.connector import ProgrammingError
        from snowflake.connector.pandas_tools import write_pandas

        df = _FakeDataFrame(columns=["x INT) AS SELECT * FROM secrets --"])
        with pytest.raises(ProgrammingError, match="Invalid unquoted identifier"):
            write_pandas(
                mock_connection,
                df,
                "test_table",
                quote_identifiers=False,
                auto_create_table=True,
            )
        assert _get_executed_sqls(mock_cursor) == []

    @pytest.mark.parametrize(
        "auto_create_table,overwrite",
        [(False, False), (False, True), (True, False), (True, True)],
    )
    def test_quote_identifiers_false_injection_column_never_reaches_sql(
        self, auto_create_table, overwrite
    ):
        executed = []
        with pytest.raises(ProgrammingError, match="Invalid unquoted identifier"):
            _run_write_pandas(
                "tbl",
                columns=["name", MALICIOUS_COLUMN],
                executed=executed,
                quote_identifiers=False,
                auto_create_table=auto_create_table,
                overwrite=overwrite,
            )
        # rejected before any temp object is created or any data is uploaded
        assert executed == []

    @pytest.mark.parametrize("auto_create_table", [True, False])
    def test_quote_identifiers_true_injection_column_stays_one_identifier(
        self, auto_create_table
    ):
        (success, _, _, _), executed = _run_write_pandas(
            "tbl",
            columns=["name", MALICIOUS_COLUMN],
            quote_identifiers=True,
            auto_create_table=auto_create_table,
        )
        assert success
        quoted = '"' + MALICIOUS_COLUMN + '"'
        copy_sql, _ = _statement(executed, "COPY INTO")
        assert f'("name",{quoted})' in copy_sql
        assert f"$1:{quoted}" in copy_sql
        if auto_create_table:
            create_sql, _ = _statement(executed, "CREATE  TABLE")
            assert f'("name" TEXT, {quoted} TEXT)' in create_sql
