"""
Restores a backup made by backup_to_bigquery.py.

A restore NEVER writes into a live schema. It creates a brand-new schema,
restore_<backup_id> by default, and loads the three tables into it
(orders, "TotalAmount", pipeline_runs). Moving them into place is a separate,
deliberate step with the SQL in Docs/RECOVERY.md. The whole restore runs in
one transaction: if anything fails, nothing is left behind.

Column types are never guessed from the data. Each column is created with the
type implied by the backup's BigQuery schema, and after loading, every column's
type is checked against what was expected. What is NOT restored: NOT NULL rules,
defaults and indexes (the primary key on pipeline_runs.run_id is the one
exception), and integers come back as bigint and decimals as double precision.

Usage, from orchestration/Prefect (needs BigQuery credentials, and DB_* of the
database you are restoring INTO):

    python restore_from_bigquery.py --list
    python restore_from_bigquery.py                          # newest complete backup
    python restore_from_bigquery.py --backup-id 20261211_031700
    python restore_from_bigquery.py --into-schema restore_test --verify-only

--verify-only does the full restore inside the transaction, checks row counts,
columns and types, then rolls back, so nothing is left in the database. The
backup-restore-test workflow uses it.

Output contains table and column names, types and row counts, and only the
first line of any error, never row contents.
"""

import argparse
import logging
import re
import sys
from typing import Dict, List, Optional, Tuple

import pandas as pd
from google.cloud import bigquery
from sqlalchemy import create_engine, text

import config
from backup_common import SOURCES, backup_table_name, complete_backup_ids, decode_columns, expected_pg_type, short_error
from backup_to_bigquery import BACKUP_DATASET

logger = logging.getLogger("restore")

_SCHEMA_RE = re.compile(r"restore_[a-z0-9_]{1,40}")

# backup name -> {original column name -> BigQuery type}
BackupTypes = Dict[str, Dict[str, str]]


def validate_target_schema(schema: str) -> str:
    """Only restore_* schemas are allowed; this also keeps the name safe to put in SQL."""
    if not _SCHEMA_RE.fullmatch(schema):
        raise ValueError(
            f"--into-schema must look like restore_<something> (lowercase letters, digits, "
            f"underscores), got {schema!r}. Restores never write into live schemas such as "
            "public or snapshots."
        )
    return schema


def pick_backup(available_ids: List[str], requested: Optional[str] = None) -> str:
    """Newest complete backup unless a specific, complete one was asked for."""
    if not available_ids:
        raise ValueError("No complete backup found in the backup dataset.")
    if requested is None:
        return available_ids[0]
    if requested not in available_ids:
        raise ValueError(
            f"{requested!r} is not a complete backup. Newest complete backups: "
            f"{', '.join(available_ids[:10])}"
        )
    return requested


def sqlalchemy_type_for(bq_type: str):
    """The SQLAlchemy column type that produces expected_pg_type(bq_type) in Postgres."""
    from sqlalchemy import types as t

    pg_type = expected_pg_type(bq_type)
    return {
        "bigint": t.BigInteger(),
        "double precision": t.Float(53),
        "boolean": t.Boolean(),
        "date": t.Date(),
        "timestamp without time zone": t.DateTime(timezone=False),
        "timestamp with time zone": t.DateTime(timezone=True),
        "text": t.Text(),
    }[pg_type]


_INTEGER_TYPES = {"INTEGER", "INT64"}


def _rows_to_frame(rows) -> pd.DataFrame:
    """
    Builds the DataFrame from the rows' own Python values instead of calling the
    BigQuery library's to_dataframe(), whose date and integer handling differs
    between library versions. Resulting values:
      - DATE stays datetime.date
      - INTEGER stays an exact nullable integer, even with NULLs (no float round-trip)
      - TIMESTAMP/DATETIME/FLOAT/STRING/BOOL use the values as returned
    Column TYPES are not left to pandas: restore() passes explicit types to to_sql.
    """
    schema = list(rows.schema)
    records = [list(row.values()) for row in rows]
    columns = list(zip(*records)) if records else [() for _ in schema]
    data = {}
    for field, values in zip(schema, columns):
        if field.field_type in _INTEGER_TYPES:
            data[field.name] = pd.array(list(values), dtype="Int64")
        else:
            data[field.name] = list(values)
    return pd.DataFrame(data, columns=[field.name for field in schema])


def _read_backup(client, dataset_id: str, backup_id: str) -> Tuple[Dict[str, pd.DataFrame], BackupTypes]:
    frames: Dict[str, pd.DataFrame] = {}
    types: BackupTypes = {}
    for _, _, name in SOURCES:
        table_id = f"{dataset_id}.{backup_table_name(name, backup_id)}"
        rows = client.list_rows(table_id)
        df = _rows_to_frame(rows)
        bq_names = list(df.columns)
        decoded = decode_columns(bq_names)  # undo the __dupN suffixes added for BigQuery
        df.columns = decoded
        frames[name] = df
        types[name] = {col: field.field_type for col, field in zip(decoded, rows.schema)}
        logger.info(f"[READ] {name}: {len(df):,} rows from BigQuery")
    return frames, types


def _restore_into(conn, frames: Dict[str, pd.DataFrame], schema: str, types: BackupTypes) -> Dict[str, int]:
    # No IF NOT EXISTS: restoring into a schema that already exists is an error.
    conn.execute(text(f'CREATE SCHEMA "{schema}"'))
    counts: Dict[str, int] = {}
    for _src_schema, table, name in SOURCES:
        df = frames[name]
        dtype = {col: sqlalchemy_type_for(bq_type) for col, bq_type in types[name].items()}
        df.to_sql(table, conn, schema=schema, if_exists="fail", index=False,
                  method="multi", chunksize=1000, dtype=dtype)
        found = conn.execute(text(f'SELECT COUNT(*) FROM "{schema}"."{table}"')).scalar()
        if found != len(df):
            raise RuntimeError(f"{name}: restored {found:,} rows but the backup has {len(df):,}.")
        actual = {
            row[0]: row[1]
            for row in conn.execute(
                text("SELECT column_name, data_type FROM information_schema.columns "
                     "WHERE table_schema = :s AND table_name = :t"),
                {"s": schema, "t": table},
            )
        }
        if set(actual) != set(df.columns):
            raise RuntimeError(f"{name}: restored columns differ from the backup's columns.")
        wrong = [
            f"{col}: {actual[col]} (expected {expected_pg_type(bq_type)})"
            for col, bq_type in types[name].items()
            if actual[col] != expected_pg_type(bq_type)
        ]
        if wrong:
            raise RuntimeError(f"{name}: column types differ from the backup: " + "; ".join(wrong))
        counts[name] = found
        logger.info(f"[OK] {schema}.{table}: {found:,} rows, columns and types match")

    # run_id was stored as text in BigQuery. Put the type and key back, because
    # tracking.py inserts with ON CONFLICT (run_id), which needs the primary key.
    conn.execute(text(f'ALTER TABLE "{schema}"."pipeline_runs" ALTER COLUMN run_id TYPE uuid USING run_id::uuid'))
    conn.execute(text(f'ALTER TABLE "{schema}"."pipeline_runs" ADD PRIMARY KEY (run_id)'))
    return counts


def restore(engine, frames: Dict[str, pd.DataFrame], schema: str, types: BackupTypes, commit: bool) -> Dict[str, int]:
    """One transaction: commit on success if `commit`, otherwise always roll back."""
    validate_target_schema(schema)
    conn = engine.connect()
    try:
        trans = conn.begin()
        try:
            counts = _restore_into(conn, frames, schema, types)
        except Exception:
            trans.rollback()
            raise
        if commit:
            trans.commit()
        else:
            trans.rollback()
        return counts
    finally:
        conn.close()


def _parse_args(argv=None):
    parser = argparse.ArgumentParser(description="Restore a BigQuery backup into a NEW restore_* schema.")
    parser.add_argument("--list", action="store_true", help="list complete backups and exit")
    parser.add_argument("--backup-id", help="backup to restore (default: newest complete)")
    parser.add_argument("--into-schema", help="target schema, must start with restore_ (default: restore_<backup_id>)")
    parser.add_argument("--verify-only", action="store_true",
                        help="restore, verify, then roll back so nothing is left behind")
    return parser.parse_args(argv)


def main(argv=None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
    args = _parse_args(argv)
    try:
        project = config.BQ_PROJECT_ID
        dataset_id = f"{project}.{BACKUP_DATASET}"
        client = bigquery.Client(project=project)
        ids = complete_backup_ids([t.table_id for t in client.list_tables(dataset_id)])

        if args.list:
            for backup_id in ids:
                rows = {name: client.get_table(f"{dataset_id}.{backup_table_name(name, backup_id)}").num_rows
                        for _, _, name in SOURCES}
                print(backup_id, "  ", ", ".join(f"{n}={c:,}" for n, c in rows.items()))
            if not ids:
                print("No complete backups found.")
            return 0

        backup_id = pick_backup(ids, args.backup_id)
        schema = validate_target_schema(args.into_schema or f"restore_{backup_id}")
        config.validate_env()
        engine = create_engine(
            config.get_postgres_url().replace("postgresql://", "postgresql+psycopg2://", 1),
            hide_parameters=True,
        )
        frames, types = _read_backup(client, dataset_id, backup_id)
        restore(engine, frames, schema, types, commit=not args.verify_only)
    except Exception as e:
        logger.error(f"[RESTORE FAILED] {short_error(e)}")
        return 1

    if args.verify_only:
        print(f"Backup {backup_id} restored and verified in schema {schema}, then rolled back. Nothing was left in the database.")
    else:
        print(f"Backup {backup_id} restored into schema {schema}. Nothing live was changed. "
              "See Docs/RECOVERY.md for the SQL that moves the tables into place.")
    return 0


if __name__ == "__main__":
    sys.exit(main())