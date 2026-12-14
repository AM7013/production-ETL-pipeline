"""
Shared definitions for the BigQuery backup and restore scripts.

Deliberately free of config, database and BigQuery imports, so the naming and
"which backups are complete" rules can be unit-tested on their own.
"""

import re
from datetime import datetime, timezone
from typing import Iterable, List, Optional, Tuple

# (postgres schema, postgres table, name used inside BigQuery)
#
# These are the things the pipeline cannot recreate by running itself again:
#  - the two dbt snapshot tables hold status-change history that only exists
#    because dbt captured it at the time; rebuilding a snapshot from the source
#    table starts the history over (see ADR 0002)
#  - pipeline_runs is the record of runs that have already happened
SOURCES = [
    ("snapshots", "orders", "snapshots_orders"),
    ("snapshots", "TotalAmount", "snapshots_totalamount"),  # mixed-case in Postgres: always quote it
    ("public", "pipeline_runs", "pipeline_runs"),
]

BACKUP_NAMES = [name for _, _, name in SOURCES]

_BACKUP_ID_FORMAT = "%Y%m%d_%H%M%S"
_TABLE_RE = re.compile(r"^(?P<name>.+)_(?P<backup_id>\d{8}_\d{6})$")


_DUP_SUFFIX = "__dup"
_DUP_RE = re.compile(r"^(?P<base>.+)__dup\d+$")


def encode_columns(columns: Iterable[str]) -> List[str]:
    """
    BigQuery column names are case-insensitive; Postgres's are not, so a table
    can legitimately hold both "OrderDate" and orderdate (the snapshot queries
    do: SELECT *, CAST("OrderDate" ...) AS OrderDate). BigQuery would reject
    that as a duplicate. Later case-insensitive duplicates get a __dupN suffix
    on the way in; decode_columns removes it on the way out.
    """
    seen: dict = {}
    encoded = []
    for column in columns:
        key = column.lower()
        if key in seen:
            seen[key] += 1
            encoded.append(f"{column}{_DUP_SUFFIX}{seen[key]}")
        else:
            seen[key] = 0
            encoded.append(column)
    return encoded


def decode_columns(columns: Iterable[str]) -> List[str]:
    decoded = []
    for column in columns:
        match = _DUP_RE.match(column)
        decoded.append(match.group("base") if match else column)
    return decoded


# --- Column types -----------------------------------------------------------
# Neither BigQuery nor pandas can work out a column's type from its data when
# every value is NULL (e.g. dbt_valid_to before any status has ever changed):
# BigQuery has nothing to infer from, and pandas writes such a column as TEXT.
# So types are never guessed. The backup sends BigQuery an explicit schema built
# from the Postgres column types, and the restore creates columns with explicit
# types and then checks them. A type outside these tables fails loudly instead.

INTEGER_PG_TYPES = {"smallint", "integer", "bigint"}

_PG_TO_BQ = {
    "smallint": "INTEGER",
    "integer": "INTEGER",
    "bigint": "INTEGER",
    "real": "FLOAT",
    "double precision": "FLOAT",
    "numeric": "FLOAT",  # read as float64 by pandas, so stored as FLOAT (exact decimals are not kept)
    "boolean": "BOOLEAN",
    "date": "DATE",
    "timestamp without time zone": "DATETIME",
    "timestamp with time zone": "TIMESTAMP",
    "text": "STRING",
    "character varying": "STRING",
    "character": "STRING",
    "uuid": "STRING",
}

# BigQuery type -> the Postgres data_type the restore creates (and then verifies)
_BQ_TO_PG = {
    "INTEGER": "bigint",
    "INT64": "bigint",
    "FLOAT": "double precision",
    "FLOAT64": "double precision",
    "BOOLEAN": "boolean",
    "BOOL": "boolean",
    "DATE": "date",
    "DATETIME": "timestamp without time zone",
    "TIMESTAMP": "timestamp with time zone",
    "STRING": "text",
}


def bq_type_for_pg(pg_type: str) -> str:
    try:
        return _PG_TO_BQ[pg_type]
    except KeyError:
        raise ValueError(f"unsupported Postgres column type {pg_type!r}") from None


def expected_pg_type(bq_type: str) -> str:
    try:
        return _BQ_TO_PG[bq_type]
    except KeyError:
        raise ValueError(f"unsupported BigQuery column type {bq_type!r}") from None


def short_error(error: BaseException) -> str:
    """
    Class name plus the FIRST line of the message only. Database errors usually put
    row values on later DETAIL lines, and this repository's workflow logs are public.
    A first line can still occasionally quote a short value (e.g. a failed uuid cast),
    so this lowers the chance of a leak rather than removing it.
    """
    lines = str(error).strip().splitlines()
    return f"{type(error).__name__}: {lines[0][:300] if lines else ''}"


def new_backup_id(now: Optional[datetime] = None) -> str:
    """UTC timestamp used as the backup's id, e.g. '20261211_031700'."""
    now = now or datetime.now(timezone.utc)
    return now.astimezone(timezone.utc).strftime(_BACKUP_ID_FORMAT)


def backup_table_name(name: str, backup_id: str) -> str:
    return f"{name}_{backup_id}"


def parse_backup_table(table_id: str) -> Optional[Tuple[str, str]]:
    """
    'snapshots_orders_20261211_031700' -> ('snapshots_orders', '20261211_031700').
    Returns None for any table that is not one of ours, so a stray table in the
    backup dataset is never listed as a backup and never pruned.
    """
    match = _TABLE_RE.match(table_id)
    if not match or match.group("name") not in BACKUP_NAMES:
        return None
    return match.group("name"), match.group("backup_id")


def _group_backups(table_ids: Iterable[str]) -> dict:
    groups: dict = {}
    for table_id in table_ids:
        parsed = parse_backup_table(table_id)
        if parsed:
            name, backup_id = parsed
            groups.setdefault(backup_id, set()).add(name)
    return groups


def complete_backup_ids(table_ids: Iterable[str]) -> List[str]:
    """Ids of backups that have every table, newest first."""
    needed = set(BACKUP_NAMES)
    groups = _group_backups(table_ids)
    return sorted((bid for bid, names in groups.items() if names >= needed), reverse=True)


def tables_to_prune(table_ids: Iterable[str], keep: int) -> List[str]:
    """
    Table ids to delete so only the newest `keep` complete backups remain.

    Removes older complete backups and older incomplete leftovers. An
    incomplete backup NEWER than the newest kept one is left alone, because it
    may still be being written. Tables that are not ours are never returned.
    """
    ids = list(table_ids)
    keep_ids = complete_backup_ids(ids)[: max(1, keep)]
    if not keep_ids:
        return []
    newest = keep_ids[0]
    doomed = []
    for table_id in ids:
        parsed = parse_backup_table(table_id)
        if parsed and parsed[1] not in keep_ids and parsed[1] < newest:
            doomed.append(table_id)
    return sorted(doomed)
    