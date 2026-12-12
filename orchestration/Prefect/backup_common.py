"""
Tests for the BigQuery backup and restore logic.

Everything external (Postgres, BigQuery) is replaced by a small in-memory fake,
so these exercise only the rules: naming, completeness, verification, the
shrink guard, pruning and restore safety. They do NOT prove that a real
BigQuery load or a real Postgres restore works - the backup workflow's first
run and the backup-restore-test workflow are the real checks for that.
"""

import sys
import uuid
from datetime import date, datetime, timezone
from pathlib import Path

import pandas as pd
import pytest

# The modules under test live in the Prefect/ directory, one level up.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import backup_to_bigquery as bk
import restore_from_bigquery as rs
from backup_common import (
    BACKUP_NAMES,
    SOURCES,
    backup_table_name,
    bq_type_for_pg,
    complete_backup_ids,
    decode_columns,
    encode_columns,
    expected_pg_type,
    new_backup_id,
    parse_backup_table,
    short_error,
    tables_to_prune,
)

PROJECT = "proj"
DATASET = "pipeline_backups"
DATASET_ID = f"{PROJECT}.{DATASET}"


# --- in-memory stand-ins for the BigQuery client ----------------------------

class FakeTable:
    def __init__(self, table_id, num_rows=0):
        self.table_id = table_id
        self.num_rows = num_rows


class FakeJob:
    def __init__(self, output_rows):
        self.output_rows = output_rows

    def result(self):
        return self


class FakeClient:
    def __init__(self, fail_on=None, report_rows_as=None):
        self.tables = {}  # full table id -> row count
        self.loaded_columns = {}  # full table id -> column names the load received
        self.job_configs = {}  # full table id -> the LoadJobConfig the load received
        self.deleted = []
        self.fail_on = fail_on  # substring of a table id whose load should raise
        self.report_rows_as = report_rows_as  # makes the load job report a wrong count

    def seed(self, backup_id, rows_by_name):
        for name, rows in rows_by_name.items():
            self.tables[f"{DATASET_ID}.{backup_table_name(name, backup_id)}"] = rows

    def list_tables(self, dataset_id):
        return [FakeTable(tid.split(".")[-1]) for tid in self.tables if tid.startswith(dataset_id + ".")]

    def get_table(self, table_id):
        return FakeTable(table_id.split(".")[-1], self.tables[table_id])

    def load_table_from_dataframe(self, df, table_id, job_config=None):
        if self.fail_on and self.fail_on in table_id:
            raise RuntimeError("simulated load failure")
        self.loaded_columns[table_id] = list(df.columns)
        self.job_configs[table_id] = job_config
        self.tables[table_id] = len(df)
        return FakeJob(self.report_rows_as if self.report_rows_as is not None else len(df))

    def delete_table(self, table_id, not_found_ok=False):
        self.deleted.append(table_id)
        self.tables.pop(table_id, None)


def frames(orders=3, totalamount=3, runs=2):
    return {
        "snapshots_orders": pd.DataFrame({"OrderID": range(orders)}),
        "snapshots_totalamount": pd.DataFrame({"OrderID": range(totalamount)}),
        "pipeline_runs": pd.DataFrame({"run_id": [str(uuid.uuid4()) for _ in range(runs)]}),
    }


def default_types(data):
    """Postgres types for the test frames: integer columns -> bigint, everything else -> text."""
    return {
        name: {col: ("bigint" if str(df[col].dtype).lower().startswith("int") else "text") for col in df.columns}
        for name, df in data.items()
    }


def run(client, data, **kwargs):
    kwargs.setdefault("keep", 30)
    kwargs.setdefault("allow_shrink", False)
    types = kwargs.pop("types", None) or default_types(data)
    return bk.run_backup(data, client, PROJECT, DATASET, types, **kwargs)


def at(day, hour=3):
    return datetime(2026, 12, day, hour, 17, 0, tzinfo=timezone.utc)


# --- naming and completeness ------------------------------------------------

def test_sources_use_the_exact_postgres_table_names():
    # "TotalAmount" is mixed-case in Postgres; lowercase would be a different, missing table.
    assert [(s, t) for s, t, _ in SOURCES] == [
        ("snapshots", "orders"),
        ("snapshots", "TotalAmount"),
        ("public", "pipeline_runs"),
    ]


def test_backup_id_is_a_utc_timestamp():
    assert new_backup_id(datetime(2026, 12, 11, 3, 17, 0, tzinfo=timezone.utc)) == "20261211_031700"


def test_parse_backup_table_only_accepts_our_tables():
    assert parse_backup_table("snapshots_orders_20261211_031700") == ("snapshots_orders", "20261211_031700")
    assert parse_backup_table("pipeline_runs_20261211_031700") == ("pipeline_runs", "20261211_031700")
    assert parse_backup_table("cleaned_data_from_spark") is None
    assert parse_backup_table("something_else_20261211_031700") is None
    assert parse_backup_table("orders_20261211_031700") is None


def test_incomplete_backup_is_not_listed_as_complete():
    tables = [backup_table_name(n, "20261211_031700") for n in BACKUP_NAMES]
    tables += [backup_table_name("snapshots_orders", "20261212_031700")]  # the other two are missing
    assert complete_backup_ids(tables) == ["20261211_031700"]


# --- backup -----------------------------------------------------------------

def test_backup_writes_all_three_tables_and_verifies_counts():
    client = FakeClient()
    result = run(client, frames(orders=3, totalamount=4, runs=2), now=at(11))

    assert result["backup_id"] == "20261211_031700"
    assert result["rows"] == {"snapshots_orders": 3, "snapshots_totalamount": 4, "pipeline_runs": 2}
    assert client.tables == {
        f"{DATASET_ID}.snapshots_orders_20261211_031700": 3,
        f"{DATASET_ID}.snapshots_totalamount_20261211_031700": 4,
        f"{DATASET_ID}.pipeline_runs_20261211_031700": 2,
    }
    assert client.deleted == []


def test_failed_load_removes_the_partial_copy_and_keeps_earlier_backups():
    client = FakeClient()
    run(client, frames(), now=at(10))
    before = dict(client.tables)

    client.fail_on = "pipeline_runs_20261211"
    with pytest.raises(RuntimeError, match="simulated load failure"):
        run(client, frames(), now=at(11))

    assert client.tables == before  # nothing from the failed run is left, nothing old was touched


def test_row_count_mismatch_fails_and_cleans_up():
    client = FakeClient(report_rows_as=999)
    with pytest.raises(bk.BackupError, match="load job reports 999"):
        run(client, frames(), now=at(11))
    assert client.tables == {}


def test_empty_source_table_is_refused_without_writing_anything():
    client = FakeClient()
    with pytest.raises(bk.BackupError, match="empty table"):
        run(client, frames(runs=0), now=at(11))
    assert client.tables == {}


# --- BigQuery's case-insensitive column names --------------------------------

def test_columns_that_differ_only_by_case_are_made_unique_and_restored_exactly():
    original = ["OrderID", "OrderDate", "orderdate", "ORDERDATE", "Status"]

    encoded = encode_columns(original)

    assert encoded == ["OrderID", "OrderDate", "orderdate__dup1", "ORDERDATE__dup2", "Status"]
    assert len({c.lower() for c in encoded}) == len(encoded)  # what BigQuery requires
    assert decode_columns(encoded) == original


def test_columns_without_case_clashes_are_left_alone():
    columns = ["OrderID", "Status", "dbt_valid_from"]
    assert encode_columns(columns) == columns
    assert decode_columns(columns) == columns


def test_backup_sends_unique_column_names_to_bigquery_without_changing_the_source_frame():
    data = frames()
    data["snapshots_orders"]["OrderDate"] = "2026-01-01"
    data["snapshots_orders"]["orderdate"] = "2026-01-01"
    client = FakeClient()

    run(client, data, now=at(11))

    sent = client.loaded_columns[f"{DATASET_ID}.snapshots_orders_20261211_031700"]
    assert sent == ["OrderID", "OrderDate", "orderdate__dup1"]
    assert list(data["snapshots_orders"].columns) == ["OrderID", "OrderDate", "orderdate"]


class FakeField:
    def __init__(self, name, field_type):
        self.name = name
        self.field_type = field_type


class FakeRow:
    def __init__(self, values):
        self._values = values

    def values(self):
        return tuple(self._values)


class FakeRows:
    """Only what the restore may use: .schema and iteration. Deliberately no to_dataframe()."""

    def __init__(self, schema, rows):
        self.schema = schema
        self._rows = [FakeRow(r) for r in rows]

    def __iter__(self):
        return iter(self._rows)


class FakeReadClient:
    def __init__(self, schema, rows):
        self._schema, self._rows = schema, rows

    def list_rows(self, table_id):
        return FakeRows(self._schema, self._rows)


def test_reading_a_backup_restores_the_original_column_names():
    schema = [FakeField("OrderID", "INTEGER"), FakeField("OrderDate", "STRING"), FakeField("orderdate__dup1", "STRING")]
    client = FakeReadClient(schema, [(1, "a", "a")])

    frames_read, types_read = rs._read_backup(client, DATASET_ID, "20261211_031700")

    assert list(frames_read["snapshots_orders"].columns) == ["OrderID", "OrderDate", "orderdate"]
    assert types_read["snapshots_orders"] == {"OrderID": "INTEGER", "OrderDate": "STRING", "orderdate": "STRING"}


def test_restore_keeps_dates_as_dates_integers_as_exact_integers_and_timestamps_with_timezone():
    big = 2 ** 60 + 1  # would be corrupted by a round-trip through float
    day = date(2026, 12, 11)
    stamp = datetime(2026, 12, 11, 3, 17, tzinfo=timezone.utc)
    schema = [FakeField("n", "INTEGER"), FakeField("d", "DATE"), FakeField("t", "TIMESTAMP"),
              FakeField("x", "FLOAT"), FakeField("s", "STRING")]
    rows = FakeRows(schema, [(big, day, stamp, 1.5, "a"), (None, None, None, None, None)])

    df = rs._rows_to_frame(rows)

    assert str(df["n"].dtype) == "Int64"
    assert df["n"].iloc[0] == big and df["n"].isna().tolist() == [False, True]
    assert df["d"].iloc[0] == day and type(df["d"].iloc[0]) is date
    assert df["t"].iloc[0] == stamp and str(df["t"].dt.tz) == "UTC"
    assert df["x"].iloc[0] == 1.5
    assert list(df.columns) == ["n", "d", "t", "x", "s"]


def test_restore_handles_a_table_with_no_rows():
    df = rs._rows_to_frame(FakeRows([FakeField("n", "INT64"), FakeField("s", "STRING")], []))
    assert list(df.columns) == ["n", "s"] and len(df) == 0


# --- column types are never guessed ------------------------------------------

@pytest.mark.parametrize("pg_type, bq_type", [
    ("bigint", "INTEGER"), ("integer", "INTEGER"), ("smallint", "INTEGER"),
    ("double precision", "FLOAT"), ("real", "FLOAT"), ("numeric", "FLOAT"),
    ("boolean", "BOOLEAN"), ("date", "DATE"),
    ("timestamp without time zone", "DATETIME"), ("timestamp with time zone", "TIMESTAMP"),
    ("text", "STRING"), ("character varying", "STRING"), ("uuid", "STRING"),
])
def test_postgres_types_map_to_the_right_bigquery_types(pg_type, bq_type):
    assert bq_type_for_pg(pg_type) == bq_type


def test_a_postgres_type_the_tool_does_not_know_is_rejected_not_guessed():
    with pytest.raises(ValueError, match="jsonb"):
        bq_type_for_pg("jsonb")
    with pytest.raises(ValueError, match="GEOGRAPHY"):
        expected_pg_type("GEOGRAPHY")


@pytest.mark.parametrize("bq_type, pg_type", [
    ("INTEGER", "bigint"), ("INT64", "bigint"), ("FLOAT", "double precision"), ("BOOLEAN", "boolean"),
    ("DATE", "date"), ("DATETIME", "timestamp without time zone"),
    ("TIMESTAMP", "timestamp with time zone"), ("STRING", "text"),
])
def test_bigquery_types_map_to_the_postgres_types_the_restore_creates(bq_type, pg_type):
    assert expected_pg_type(bq_type) == pg_type


def snapshot_frame_with_an_all_null_column():
    # dbt_valid_to is NULL in every row until a status has changed once.
    return pd.DataFrame({
        "OrderID": pd.array([1, 2], dtype="Int64"),
        "OrderDate": ["2026-01-01", "2026-01-02"],
        "orderdate": ["2026-01-01", "2026-01-02"],
        "dbt_valid_from": pd.to_datetime(["2026-01-01", "2026-01-02"]),
        "dbt_valid_to": [None, None],
    })


SNAPSHOT_PG_TYPES = {
    "OrderID": "bigint", "OrderDate": "text", "orderdate": "date",
    "dbt_valid_from": "timestamp without time zone", "dbt_valid_to": "timestamp without time zone",
}


def test_backup_sends_bigquery_an_explicit_schema_including_all_null_and_renamed_columns():
    data = frames()
    data["snapshots_orders"] = snapshot_frame_with_an_all_null_column()
    types = default_types(data)
    types["snapshots_orders"] = SNAPSHOT_PG_TYPES
    client = FakeClient()

    run(client, data, types=types, now=at(11))

    schema = client.job_configs[f"{DATASET_ID}.snapshots_orders_20261211_031700"].schema
    assert [(f.name, f.field_type) for f in schema] == [
        ("OrderID", "INTEGER"),
        ("OrderDate", "STRING"),
        ("orderdate__dup1", "DATE"),     # renamed for BigQuery, typed from the Postgres column
        ("dbt_valid_from", "DATETIME"),
        ("dbt_valid_to", "DATETIME"),    # all NULL, so BigQuery could never have inferred this
    ]


def test_backup_fails_and_cleans_up_when_a_column_type_is_unsupported():
    data = frames()
    types = default_types(data)
    types["snapshots_totalamount"]["OrderID"] = "jsonb"
    client = FakeClient()

    with pytest.raises(bk.BackupError, match="snapshots_totalamount.OrderID.*jsonb"):
        run(client, data, types=types, now=at(11))

    assert client.tables == {}


def test_backup_fails_when_a_column_has_no_type_information():
    data = frames()
    types = default_types(data)
    del types["pipeline_runs"]["run_id"]
    with pytest.raises(bk.BackupError, match="run_id.*no Postgres type"):
        run(FakeClient(), data, types=types, now=at(11))


# --- the restore creates and then checks column types --------------------------

class FakeResult:
    def __init__(self, rows=None, scalar=None):
        self._rows, self._scalar = rows or [], scalar

    def scalar(self):
        return self._scalar

    def __iter__(self):
        return iter(self._rows)


class FakeConn:
    """Answers the restore's COUNT and information_schema queries; records everything else."""

    def __init__(self, frames_by_table, actual_types):
        self.frames_by_table = frames_by_table
        self.actual_types = actual_types
        self.last_table = None
        self.sql = []

    def execute(self, statement, params=None):
        sql = str(statement)
        self.sql.append(sql)
        if "information_schema.columns" in sql:
            return FakeResult(rows=list(self.actual_types[params["t"]].items()))
        if "COUNT(*)" in sql:
            return FakeResult(scalar=len(self.frames_by_table[self.last_table]))
        return FakeResult()


RESTORE_TABLES = {"snapshots_orders": "orders", "snapshots_totalamount": "TotalAmount", "pipeline_runs": "pipeline_runs"}


def restore_inputs():
    snapshot = pd.DataFrame({"OrderID": pd.array([1, 2], dtype="Int64"), "dbt_valid_to": [None, None]})
    data = {
        "snapshots_orders": snapshot,
        "snapshots_totalamount": snapshot.copy(),
        "pipeline_runs": pd.DataFrame({"run_id": ["a", "b"], "quality_score": [1.5, None]}),
    }
    bq_types = {
        "snapshots_orders": {"OrderID": "INTEGER", "dbt_valid_to": "DATETIME"},
        "snapshots_totalamount": {"OrderID": "INTEGER", "dbt_valid_to": "DATETIME"},
        "pipeline_runs": {"run_id": "STRING", "quality_score": "FLOAT"},
    }
    actual = {
        "orders": {"OrderID": "bigint", "dbt_valid_to": "timestamp without time zone"},
        "TotalAmount": {"OrderID": "bigint", "dbt_valid_to": "timestamp without time zone"},
        "pipeline_runs": {"run_id": "text", "quality_score": "double precision"},
    }
    return data, bq_types, actual


@pytest.fixture
def captured_to_sql(monkeypatch):
    calls = {}

    def fake_to_sql(self, name, con, schema=None, if_exists="fail", index=True, method=None, chunksize=None, dtype=None):
        con.last_table = name
        calls[name] = {"schema": schema, "if_exists": if_exists, "dtype": dtype}

    monkeypatch.setattr(pd.DataFrame, "to_sql", fake_to_sql)
    return calls


def test_restore_creates_columns_with_explicit_types_so_an_all_null_column_is_not_made_text(captured_to_sql):
    data, bq_types, actual = restore_inputs()
    conn = FakeConn({RESTORE_TABLES[n]: df for n, df in data.items()}, actual)

    counts = rs._restore_into(conn, data, "restore_x", bq_types)

    dtype = captured_to_sql["orders"]["dtype"]
    assert type(dtype["dbt_valid_to"]).__name__ == "DateTime" and dtype["dbt_valid_to"].timezone is False
    assert type(dtype["OrderID"]).__name__ == "BigInteger"
    assert type(captured_to_sql["pipeline_runs"]["dtype"]["quality_score"]).__name__ == "Float"
    assert all(call["if_exists"] == "fail" and call["schema"] == "restore_x" for call in captured_to_sql.values())
    assert counts == {"snapshots_orders": 2, "snapshots_totalamount": 2, "pipeline_runs": 2}
    assert any("ADD PRIMARY KEY (run_id)" in sql for sql in conn.sql)


def test_restore_fails_if_a_column_comes_back_with_the_wrong_type(captured_to_sql):
    data, bq_types, actual = restore_inputs()
    actual["orders"]["dbt_valid_to"] = "text"  # what pandas would have made of an all-NULL column
    conn = FakeConn({RESTORE_TABLES[n]: df for n, df in data.items()}, actual)

    with pytest.raises(RuntimeError, match=r"dbt_valid_to: text \(expected timestamp without time zone\)"):
        rs._restore_into(conn, data, "restore_x", bq_types)


# --- logs must not leak row values -------------------------------------------

def test_short_error_keeps_the_first_line_only():
    error = RuntimeError('duplicate key value violates unique constraint "pk"\nDETAIL:  Key (run_id)=(abc) already exists.')
    shown = short_error(error)
    assert shown == 'RuntimeError: duplicate key value violates unique constraint "pk"'
    assert "abc" not in shown


def test_short_error_handles_an_empty_message():
    assert short_error(ValueError()) == "ValueError: "


# --- the shrink guard -------------------------------------------------------

def test_shrinking_table_fails_removes_the_new_copy_and_keeps_the_good_one():
    client = FakeClient()
    client.seed("20261210_031700", {"snapshots_orders": 10, "snapshots_totalamount": 10, "pipeline_runs": 5})
    good = dict(client.tables)

    with pytest.raises(bk.BackupError, match="Row counts dropped"):
        run(client, frames(orders=4, totalamount=10, runs=5), now=at(11))

    assert client.tables == good


def test_shrink_is_allowed_when_explicitly_overridden():
    client = FakeClient()
    client.seed("20261210_031700", {"snapshots_orders": 10, "snapshots_totalamount": 10, "pipeline_runs": 5})

    result = run(client, frames(orders=4, totalamount=10, runs=5), now=at(11), allow_shrink=True)

    assert result["backup_id"] == "20261211_031700"
    assert f"{DATASET_ID}.snapshots_orders_20261211_031700" in client.tables


def test_growing_tables_pass_the_guard():
    client = FakeClient()
    client.seed("20261210_031700", {"snapshots_orders": 2, "snapshots_totalamount": 2, "pipeline_runs": 1})
    result = run(client, frames(orders=3, totalamount=3, runs=2), now=at(11))
    assert result["rows"]["snapshots_orders"] == 3


# --- pruning ----------------------------------------------------------------

def test_pruning_keeps_only_the_newest_backups_and_never_touches_foreign_tables():
    client = FakeClient()
    for day in (1, 2, 3):
        client.seed(f"202612{day:02d}_031700", {n: 5 for n in BACKUP_NAMES})
    client.tables[f"{DATASET_ID}.cleaned_data_from_spark"] = 123
    client.tables[f"{DATASET_ID}.unrelated_20261201_031700"] = 7

    result = run(client, frames(orders=5, totalamount=5, runs=5), now=at(4), keep=2)

    ids_left = complete_backup_ids([t.table_id for t in client.list_tables(DATASET_ID)])
    assert ids_left == ["20261204_031700", "20261203_031700"]
    assert len(result["pruned"]) == 6  # two old backups x three tables
    assert f"{DATASET_ID}.cleaned_data_from_spark" in client.tables
    assert f"{DATASET_ID}.unrelated_20261201_031700" in client.tables


def test_prune_leaves_an_incomplete_newer_backup_alone_but_removes_old_leftovers():
    tables = []
    tables += [backup_table_name(n, "20261203_031700") for n in BACKUP_NAMES]  # newest complete
    tables += [backup_table_name(n, "20261202_031700") for n in BACKUP_NAMES]  # older complete
    tables += [backup_table_name("snapshots_orders", "20261201_031700")]       # old leftover
    tables += [backup_table_name("snapshots_orders", "20261204_031700")]       # newer, maybe in flight

    doomed = tables_to_prune(tables, keep=1)

    assert backup_table_name("snapshots_orders", "20261204_031700") not in doomed
    assert backup_table_name("snapshots_orders", "20261201_031700") in doomed
    assert all("20261202" in t or "20261201" in t for t in doomed)
    assert len(doomed) == 4


def test_prune_always_keeps_at_least_the_newest_backup_even_if_keep_is_zero():
    tables = [backup_table_name(n, "20261203_031700") for n in BACKUP_NAMES]
    tables += [backup_table_name(n, "20261202_031700") for n in BACKUP_NAMES]

    doomed = tables_to_prune(tables, keep=0)

    assert all("20261202" in t for t in doomed)
    assert len(doomed) == 3


def test_prune_never_returns_anything_when_there_is_no_complete_backup():
    assert tables_to_prune([backup_table_name("snapshots_orders", "20261201_031700")], keep=5) == []


# --- keeping column types faithful ------------------------------------------

def test_prepare_frame_restores_integer_columns_and_converts_uuids():
    run_id = uuid.uuid4()
    df = pd.DataFrame({"invalid_rows": [1.0, float("nan")], "run_id": [run_id, run_id], "score": [1.5, 2.5]})

    out = bk._prepare_frame(df, ["invalid_rows"])

    assert str(out["invalid_rows"].dtype) == "Int64"
    assert out["invalid_rows"].isna().tolist() == [False, True]
    assert out["run_id"].tolist() == [str(run_id), str(run_id)]
    assert out["score"].dtype == "float64"  # real floats are not turned into integers


# --- restore safety ---------------------------------------------------------

@pytest.mark.parametrize("schema", ["public", "snapshots", "restore", "Restore_x", "restore_x; DROP SCHEMA public", 'restore_"x"', ""])
def test_restore_refuses_anything_that_is_not_a_restore_schema(schema):
    with pytest.raises(ValueError):
        rs.validate_target_schema(schema)


@pytest.mark.parametrize("schema", ["restore_20261211_031700", "restore_test", "restore_ci_test"])
def test_restore_accepts_restore_schemas(schema):
    assert rs.validate_target_schema(schema) == schema


def test_pick_backup_defaults_to_newest_complete_and_rejects_unknown_ids():
    ids = ["20261212_031700", "20261211_031700"]
    assert rs.pick_backup(ids) == "20261212_031700"
    assert rs.pick_backup(ids, "20261211_031700") == "20261211_031700"
    with pytest.raises(ValueError, match="not a complete backup"):
        rs.pick_backup(ids, "20261201_000000")
    with pytest.raises(ValueError, match="No complete backup"):
        rs.pick_backup([])