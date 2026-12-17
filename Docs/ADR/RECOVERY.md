# Recovery runbook

What to do when data in the production Postgres (Neon) database is lost or
damaged. Design and reasoning: [ADR 0008](ADR/0008-bigquery-backups-and-restore.md).

## What is backed up, and what is not

Backed up daily to BigQuery (dataset `pipeline_backups`), because the pipeline
cannot recreate them by running again:

| Postgres table | Why it cannot be rebuilt |
|---|---|
| `snapshots.orders` | dbt snapshot: status-change history exists only because dbt captured it at the time |
| `snapshots."TotalAmount"` | same (mixed-case name, so it must be quoted in SQL) |
| `public.pipeline_runs` | the record of runs that already happened |

Not backed up, because re-running the pipeline recreates them: the loaded
`orders` table and the dbt models. Also not covered: your `.env` file and the
Google service-account key (keep copies in a password manager) and your
Prefect Cloud configuration.

## One-time setup

Create the BigQuery dataset `pipeline_backups` by hand, in the same location as
`my_etl_data`; nothing in the code creates it. Only the **backup workflow on
GitHub** should write to it. If you run the backup script on a laptop, first
set `BQ_BACKUP_DATASET` to a different dataset (for example
`pipeline_backups_local`). Otherwise your local database's backups mix with
production's, and the row-count guard fails the next real backup.

## Step 1: is it recent? Try Neon first

Neon's *Restore from history* (Backup & Restore page, production branch) can
rewind the branch to a point in time, but on the current plan the window is
**6 hours**. It rewinds the whole branch, including data that was fine, so
check what it will change before confirming. Past 6 hours, or if you only need
the three tables above, use the BigQuery backups.

## Step 2: restore from BigQuery into a new schema

Run from `orchestration/Prefect`. You need Google credentials
(`GOOGLE_APPLICATION_CREDENTIALS`) and `DB_*` set for the database you are
restoring **into** (a role that can create schemas, not a read-only one).

```bash
python restore_from_bigquery.py --list                      # complete backups, newest first, with row counts
python restore_from_bigquery.py                             # restores the newest into schema restore_<backup_id>
python restore_from_bigquery.py --backup-id 20261211_031700 # or a specific one
```

The restore never touches `public` or `snapshots`. It creates a new
`restore_<backup_id>` schema holding `orders`, `"TotalAmount"` and `pipeline_runs`,
checks row counts and columns against the backup, and either commits or leaves
nothing behind. Pick the newest backup from **before** the damage happened.

## Step 3: move the tables into place

Check the restored data first (`SELECT COUNT(*)`, look at a few rows), then run
this in the Neon SQL editor, replacing the schema name. Keep the damaged copy
under a new name instead of dropping it, until you are sure.

```sql
BEGIN;

-- Only for tables that still exist but are wrong. Skip a line if its table is gone.
ALTER TABLE snapshots.orders        RENAME TO orders_damaged;
ALTER TABLE snapshots."TotalAmount" RENAME TO totalamount_damaged;
ALTER TABLE public.pipeline_runs    RENAME TO pipeline_runs_damaged;
-- Renaming a table does not rename its primary key, and the restored table brings
-- its own "pipeline_runs_pkey". Free the name first (skip if pipeline_runs is gone).
ALTER TABLE public.pipeline_runs_damaged RENAME CONSTRAINT pipeline_runs_pkey TO pipeline_runs_damaged_pkey;

CREATE SCHEMA IF NOT EXISTS snapshots;
ALTER TABLE restore_20261211_031700.orders         SET SCHEMA snapshots;
ALTER TABLE restore_20261211_031700."TotalAmount"  SET SCHEMA snapshots;
ALTER TABLE restore_20261211_031700.pipeline_runs  SET SCHEMA public;

COMMIT;
```

If a move fails with `relation ... already exists`, the transaction rolls back
and nothing changes: rename the index or constraint it names, then run it again.

Afterwards:

1. Run the pipeline once (or `dbt snapshot`) and confirm it completes. The
   restored tables are rebuilt from the backed-up data with explicit column
   types, not from the original DDL, and the restore checks every column's type.
   But integers come back as `bigint` and decimals (such as `quality_score`) as
   `double precision`, and NOT NULL rules, defaults and indexes are not restored
   (the one exception is the primary key on `pipeline_runs.run_id`). dbt only
   needs the columns, but this run is what confirms it.
2. Check `public.pipeline_runs` has its primary key (`\d public.pipeline_runs`).
   The restore adds it back, because the tracking insert depends on it.
3. Drop the leftovers once you are satisfied: the `*_damaged` tables and the
   now-empty `restore_...` schema.

## Limits to remember

- **Sandbox expiry:** BigQuery sandbox deletes tables 60 days after creation.
  Each daily backup is a full copy, so recent ones always exist **as long as
  the backup job keeps running**. If it stops for 60 days, every backup is gone.
- **Scheduled workflows pause:** on a public repository, GitHub disables
  scheduled workflows after 60 days with no repository activity. Check the
  Actions tab after any long absence and re-enable it if needed.
- **A failed backup is the alert:** a failing run (including the guard that
  fires when row counts drop) appears as a failed workflow run and emails
  whoever last edited the workflow's cron line. Do not ignore it.
- **Retention:** the newest 30 complete backups are kept (`BACKUP_KEEP`).
- **One source per dataset:** the shrink guard compares each backup with the
  newest one in `pipeline_backups`, whichever database it came from. Backups of
  a different database in that dataset make a healthy production backup look
  like data loss (this happened once, with a local database of 1,000,000 rows).

## Proving it still works

Run the **Backup restore test** workflow (Actions tab, manual) after the first
backup and after changing any backup script. It restores the newest backup into
a throwaway schema in staging, verifies it, and rolls back. A backup that has
never been restored is unproven.

**Full drill.** On 2026-12-16 the whole procedure was run on a throwaway Neon
branch cut from production: two tables were deliberately damaged, restored from
the newest backup, moved into place with the SQL above, and compared with
production. Row counts and content checksums matched. Repeat it after changing
the restore script or the table layout. The comparison, run on both branches:

```sql
SELECT COUNT(*), md5(string_agg(t::text, '|' ORDER BY t::text))
FROM snapshots."TotalAmount" t;
```

The same count and checksum on both sides means identical content. If only the
checksum differs, compare the column types before assuming data loss.