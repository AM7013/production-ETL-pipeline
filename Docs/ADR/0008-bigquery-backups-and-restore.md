# 0008: Backups and restore — daily full copies in BigQuery

## Status
Accepted

## Context
Some data in the production Postgres (Neon) database cannot be recreated by
running the pipeline again: the two dbt snapshot tables (`snapshots.orders`,
`snapshots."TotalAmount"`) hold status-change history that exists only because
dbt captured it at the time (ADR 0002), and `pipeline_runs` is the record of
runs that already happened. The loaded tables and dbt models, by contrast, are
rebuilt by re-running.

Neon's built-in restore covers only a 6-hour history window on the current
plan, with no scheduled snapshots, so damage noticed the next day is already
out of reach. The BigQuery project is on the sandbox tier: no DML (ADR 0003)
and tables expire 60 days after creation.

## Decision
A scheduled GitHub Actions workflow takes one full copy per day of the three
tables into the BigQuery dataset `pipeline_backups`: one table per source per
backup, named `<source>_<YYYYMMDD_HHMMSS>`. BigQuery was chosen over a second
Postgres or files in the repository because it is a separate system from the
one being protected, is already authenticated from the pipeline, and keeps
data out of a public repository.

- Load jobs and table deletes only, no DML, as in ADR 0003.
- The three tables are read in one repeatable-read transaction so the copies
  describe the same moment.
- Each table is verified after loading; any failure deletes the partial copy.
- If any table has fewer rows than the previous backup, the new copy is deleted,
  pruning is skipped and the run fails. These tables only grow, so a drop means
  damage, and a backup of the damage must never replace good copies. An
  explicit override exists for deliberate deletions.
- The newest 30 complete backups are kept.
- A restore never writes into a live schema. It creates `restore_<backup_id>`
  in one transaction, verifies it, and moving tables into place is a separate
  manual step documented in `Docs/RECOVERY.md`.
- A manual workflow restores the newest backup into staging inside a transaction
  that is rolled back, to prove restores work without leaving data behind.

## Consequences
- Worst-case data loss is about 24 hours. Recovery is manual, by design.
- Sandbox expiry means protection lasts only while the daily job keeps running;
  every backup is gone 60 days after the last successful run. GitHub also pauses
  scheduled workflows on a public repository after 60 days without repository
  activity. Both are called out in `Docs/RECOVERY.md`. Enabling billing on the
  BigQuery project removes the expiry limit.
- Backups contain real production data, so the dataset stays private, and the
  scripts and workflow logs print table names and row counts only (the repository
  is public, ADR 0007).
- The restore test passes a copy of production data through the staging
  database in a transaction that is never committed. ADR 0006 describes staging
  as holding no production data; this is a deliberate, transient exception, and
  nothing persists in staging.
- Not covered: the `.env` file, the Google service-account key and the Prefect
  Cloud configuration. They are not in the repository and need their own copies.