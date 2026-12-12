"""
Backs up the data this pipeline cannot recreate by running itself again.

What is backed up (see SOURCES in backup_common.py):
  - snapshots.orders and snapshots."TotalAmount": the dbt snapshot tables. They
    hold status-change history that only exists because dbt captured it at the
    time; rebuilding a snapshot from the source table starts the history over.
  - public.pipeline_runs: the record of runs that have already happened.
Everything else (loaded tables, dbt models) is recreated by running the pipeline.

How: one full copy per run in the BigQuery dataset `pipeline_backups`, one
table per source, named <source>_<YYYYMMDD_HHMMSS> (UTC). Only load jobs and
table deletes are used, never DML, so it works on the BigQuery sandbox (ADR 0003).

Safety rules:
  - The three tables are read inside ONE repeatable-read transaction, so the
    three copies describe the same moment.
  - Every table is verified after loading: the load job's row count and the
    stored table's row count must both equal the rows read from Postgres.
    Any failure deletes the partial copy and fails the run.
  - If any table has FEWER rows than the previous backup, the new copy is
    deleted, nothing is pruned and the run fails. Snapshots and run history
    only ever grow, so shrinking means something was lost, and a backup of the
    damage must never push the good copies out. Set BACKUP_ALLOW_SHRINK=true
    to override after deleting data on purpose.
  - Only the newest BACKUP_KEEP (default 30) complete backups are kept.

Run from orchestration/Prefect:   python backup_to_bigquery.py

Logs and the step summary contain table names and row counts only, never row
contents, because the repository and its workflow logs are public.
"""

import logging
import os
import sys
import uuid
from datetime import datetime
from typing import Dict, Iterable, List, Optional

import pandas as pd
from google.cloud import bigquery
from sqlalchemy import create_engine, text

import config
from backup_common import (
    SOURCES,
    backup_table_name,
    complete_backup_ids,
    encode_columns,
    new_backup_id,
    short_error,
    tables_to_prune,
)

logger = logging.getLogger("backup")

BACKUP_DATASET = os.getenv("BQ_BACKUP_DATASET", "pipeline_backups")
KEEP_BACKUPS = int(os.getenv("BACKUP_KEEP", "30"))
ALLOW_SHRINK = os.getenv("BACKUP_ALLOW_SHRINK", "").strip().lower() in ("1", "true", "yes")


class BackupError(RuntimeError):
    """A backup that must not be trusted or kept."""


# --- Reading from Postgres -------------------------------------------------

def _get_engine():
    url = config.get_postgres_url().replace("postgresql://", "postgresql+psycopg2://", 1)
    return create_engine(url, hide_parameters=True)


def _prepare_frame(df: pd.DataFrame, integer_columns: Iterable[str]) -> pd.DataFrame:
    """
    Keeps column types faithful through BigQuery:
      - integer columns that contain NULLs arrive from pandas as floats, which
        would be stored as FLOAT; cast them back to nullable integers
      - UUID objects (pipeline_runs.run_id) are not loadable as-is; use text
    """
    for col in integer_columns:
        if col in df.columns:
            df[col] = df[col].astype("Int64")
    for col in df.columns:
        if df[col].dtype == object and df[col].map(lambda v: isinstance(v, uuid.UUID)).any():
            df[col] = df[col].map(lambda v: str(v) if isinstance(v, uuid.UUID) else v)
    return df


def _integer_columns(conn, schema: str, table: str) -> List[str]:
    rows = conn.execute(
        text(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema = :schema AND table_name = :table "
            "AND data_type IN ('smallint', 'integer', 'bigint')"
        ),
        {"schema": schema, "table": table},
    )
    return [row[0] for row in rows]


def _read_table(conn, schema: str, table: str) -> pd.DataFrame:
    df = pd.read_sql(text(f'SELECT * FROM "{schema}"."{table}"'), conn)
    return _prepare_frame(df, _integer_columns(conn, schema, table))


def read_sources(engine) -> Dict[str, pd.DataFrame]:
    """Reads every source table inside one repeatable-read transaction."""
    frames: Dict[str, pd.DataFrame] = {}
    with engine.connect().execution_options(isolation_level="REPEATABLE READ") as conn:
        for schema, table, name in SOURCES:
            frames[name] = _read_table(conn, schema, table)
            logger.info(f"[READ] {schema}.{table}: {len(frames[name]):,} rows")
    return frames


# --- Writing to BigQuery ---------------------------------------------------

def _load(client, df: pd.DataFrame, table_id: str) -> int:
    job_config = bigquery.LoadJobConfig(
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
    )
    job = client.load_table_from_dataframe(df, table_id, job_config=job_config)
    job.result()  # blocks until the load finishes, raises on failure
    return job.output_rows


def _previous_row_counts(client, dataset_id: str, table_ids: List[str]) -> Dict[str, int]:
    ids = complete_backup_ids(table_ids)
    if not ids:
        return {}
    previous = ids[0]
    return {
        name: client.get_table(f"{dataset_id}.{backup_table_name(name, previous)}").num_rows
        for _, _, name in SOURCES
    }


def run_backup(
    frames: Dict[str, pd.DataFrame],
    client,
    project: str,
    dataset: str,
    keep: Optional[int] = None,
    allow_shrink: Optional[bool] = None,
    now: Optional[datetime] = None,
) -> dict:
    """
    Writes one verified copy of every frame, then prunes old copies.
    Returns {"backup_id", "rows", "pruned"}. Raises BackupError or the
    underlying error after removing whatever this run had written.
    """
    keep = KEEP_BACKUPS if keep is None else keep
    allow_shrink = ALLOW_SHRINK if allow_shrink is None else allow_shrink
    dataset_id = f"{project}.{dataset}"

    empty = sorted(name for name, df in frames.items() if df.empty)
    if empty:
        raise BackupError(
            f"Refusing to back up empty table(s): {', '.join(empty)}. These tables "
            "only grow; an empty one means data was lost, and a backup of nothing "
            "must not replace good copies."
        )

    existing = [t.table_id for t in client.list_tables(dataset_id)]
    previous = _previous_row_counts(client, dataset_id, existing)
    backup_id = new_backup_id(now)
    rows: Dict[str, int] = {}
    created: List[str] = []

    try:
        for name, df in frames.items():
            table_id = f"{dataset_id}.{backup_table_name(name, backup_id)}"
            created.append(table_id)  # registered first so a half-written table is cleaned up too
            bq_df = df.set_axis(encode_columns(list(df.columns)), axis=1)  # new frame; df is untouched
            loaded = _load(client, bq_df, table_id)
            stored = client.get_table(table_id).num_rows
            if loaded != len(df) or stored != len(df):
                raise BackupError(
                    f"{name}: read {len(df):,} rows from Postgres but the load job reports "
                    f"{loaded:,} and the stored table has {stored:,}."
                )
            rows[name] = len(df)
            logger.info(f"[OK] {name}: {len(df):,} rows verified in BigQuery")

        shrunk = {n: (previous[n], rows[n]) for n in previous if rows[n] < previous[n]}
        if shrunk and not allow_shrink:
            detail = ", ".join(f"{n}: {old:,} -> {new:,}" for n, (old, new) in sorted(shrunk.items()))
            raise BackupError(
                f"Row counts dropped since the previous backup ({detail}). This copy was "
                "removed and the earlier backups were kept. If the data was deleted on "
                "purpose, re-run with BACKUP_ALLOW_SHRINK=true."
            )
    except Exception:
        for table_id in created:
            client.delete_table(table_id, not_found_ok=True)
        raise

    pruned: List[str] = []
    after = [t.table_id for t in client.list_tables(dataset_id)]
    for table_id in tables_to_prune(after, keep):
        client.delete_table(f"{dataset_id}.{table_id}", not_found_ok=True)
        pruned.append(table_id)
    if pruned:
        logger.info(f"[PRUNE] Removed {len(pruned)} table(s) from backups older than the newest {keep}")

    return {"backup_id": backup_id, "rows": rows, "pruned": pruned}


def _write_summary(result: dict) -> None:
    path = os.getenv("GITHUB_STEP_SUMMARY")
    if not path:
        return
    lines = [f"### Backup `{result['backup_id']}` verified", "", "| Table | Rows |", "|---|---|"]
    lines += [f"| {name} | {count:,} |" for name, count in result["rows"].items()]
    lines += ["", f"Old tables removed: {len(result['pruned'])}"]
    with open(path, "a", encoding="utf-8") as handle:
        handle.write("\n".join(lines) + "\n")


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
    try:
        config.validate_env()
        engine = _get_engine()
        client = bigquery.Client(project=config.BQ_PROJECT_ID)
        frames = read_sources(engine)
        result = run_backup(frames, client, config.BQ_PROJECT_ID, BACKUP_DATASET)
    except Exception as e:
        logger.error(f"[BACKUP FAILED] {short_error(e)}")
        return 1
    _write_summary(result)
    logger.info(f"[DONE] Backup {result['backup_id']} complete")
    return 0


if __name__ == "__main__":
    sys.exit(main())