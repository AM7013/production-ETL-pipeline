# Production-Grade ETL Pipeline

<p align="center">
  <img src="https://img.shields.io/badge/Status-Production%20Ready-brightgreen" />
  <img src="https://img.shields.io/badge/Version-1.0.0-blue" />
  <img src="https://img.shields.io/badge/Records-500K%2B-blue" />
  <img src="https://github.com/AM7013/production-ETL-pipeline/actions/workflows/prefect-ci.yml/badge.svg" />
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Python-3776AB?logo=python&logoColor=white" />
  <img src="https://img.shields.io/badge/SQL-ffA500?logo=sql&logoColor=white" />
  <img src="https://img.shields.io/badge/PySpark-E25A1C?logo=apachespark&logoColor=white" />
  <img src="https://img.shields.io/badge/dbt-FF694B?logo=dbt&logoColor=white" />
  <img src="https://img.shields.io/badge/Prefect-2C3E50?logo=prefect&logoColor=white" />
  <img src="https://img.shields.io/badge/Docker-2496ED?logo=docker&logoColor=white" />
  <img src="https://img.shields.io/badge/BigQuery-4285F4?logo=googlecloud&logoColor=white" />
  <img src="https://img.shields.io/badge/GitHub_Actions-2088FF?logo=github-actions&logoColor=white" />
</p>


<p align="center">
  <strong> "Making Data Trustworthy at Scale" </strong>
</p>


<br>


A modern, scalable batch ETL pipeline that processes 500K+ orders with 97.5% data quality, automated quarantine logic, dbt transformations, and dual cloud warehousing.

Built with best practices: observability, CI/CD with manual approval, Docker, and production-ready deployment.


## Architecture

```mermaid
flowchart LR
    subgraph SOURCE["📥 Data Source"]
        A[CSV Files\n500K+ Records]
    end

    subgraph PROCESS["⚙️ Processing Layer"]
        B[PySpark ETL]
        C[Data Quality Engine\n97.5% Score]
        D{Quarantine\nDecision}
    end

    subgraph STORAGE["💾 Storage Layer"]
        E[PostgreSQL\nStaging]
        F[Quarantine Zone]
        G[BigQuery\nAnalytics]
    end

    subgraph TRANSFORM["🔄 Transformation Layer"]
        H[dbt Models & Tests]
        I[SCD Type 2 Snapshots]
    end

    subgraph ORCH["🎛️ Orchestration"]
        K[Prefect Cloud]
        L[GitHub Actions\nCI/CD]
    end

    A --> B
    B --> C
    C --> D
    D -->|Score ≥ 80%| E
    D -->|Score < 80%| F
    E --> G
    E --> H
    H --> I
    K --> B
    K --> H
    L --> K
```

## Pipeline In Action

### Data Quality Engine
![Data Quality Report](https://github.com/user-attachments/assets/4cf42804-bd06-46c4-9bb9-2159e55ced48)

### BigQuery Load Success
![BigQuery Load](https://github.com/user-attachments/assets/c249d01d-5ae7-43b7-a408-be56d64f09c6)

### Pipeline Execution Logs
![Pipeline Logs](https://github.com/user-attachments/assets/ec26c181-8091-459c-9e4b-c9123bfde370)


## Why This Pipeline?

Most data pipelines:
- ❌ Break silently in production
- ❌ Load garbage data
- ❌ Have no observability
- ❌ Bad Security and quality checks
- ❌ Not enough tests 

**This pipeline fixes all of that.**



## Pipeline Architecture & System Overview

```text
[ Raw Data CSV ]
       │
       ▼
┌────────────────────────────────────────────────────────┐
│ 1. INGESTION ENGINE (ingestion.py)                     │
│    • PySpark Session (500K+ rows)                      │
│    • Schema Inference & Deduplication (OrderID)        │
└────────────────────────┬───────────────────────────────┘
                         │ (Pandas DataFrame)
                         ▼
┌────────────────────────────────────────────────────────┐
│ 2. SCHEMA GATE (schema_validation.py)                  │
│    • Required Column Checks & Coercion Safeguards     │
└────────────────────────┬───────────────────────────────┘
                         │
                         ▼
┌────────────────────────────────────────────────────────┐
│ 3. QUALITY AUDITOR & QUARANTINE (quality.py)           │
│    • Row-level Rule Checks (Email, Ranges, Statuses)   │
│    • Quality Score < Threshold?                        │
└───────────────┬────────────────────────┬───────────────┘
                │                        │
   [ Score >= Threshold ]        [ Score < Threshold ]
                │                        │
                ▼                        ▼
┌────────────────────────┐      ┌────────────────────────┐
│ 4. STORAGE ADAPTERS    │      │ QUARANTINE ZONE        │
│    (storage.py)        │      │ (quarantine_zone.csv)  │
│                        │      │ • Bad records tagged   │
│  a) PostgreSQL Staging │      │   with reason          │
│     • COPY FROM STDIN  │      │ • Pipeline Halted      │
│     • Temp Table Dedupe│      └────────────────────────┘
│                        │
│  b) BigQuery Warehouse │
│     • Partition & Cluster│
└───────────┬────────────┘
            │
            ▼
┌────────────────────────────────────────────────────────┐
│ 5. ANALYTICS TRANSFORMATION (dbt)                      │
│    • Staging & Mart Models                             │
│    • Data Tests & Documentation                        │
└────────────────────────┬───────────────────────────────┘
                         │
                         ▼
┌────────────────────────────────────────────────────────┐
│ 6. OBSERVABILITY & RUN AUDIT (tracking.py)             │
│    • Threaded run_id (UUID) & loaded_at Timestamps     │
│    • Persisted to `pipeline_runs` in Postgres          │
└────────────────────────────────────────────────────────┘
```

---
## Key Features

- High-Performance Processing using PySpark that efficiently handles 500K+ rows with duplicate removal and schema inference
- Advanced Data Quality Engine with automated scoring across 11 columns and intelligent quarantine system
- Modern Transformations using dbt with incremental models, SCD Type 2 snapshots, custom macros, and tests
- Dual Warehousing setup with PostgreSQL for staging and BigQuery for analytics (with proper partitioning and clustering)
- Full Containerization using Docker with multi-stage builds
- Production-grade CI/CD using GitHub Actions with security scanning, manual approval gates, and deployment tagging
- Robust Orchestration using Prefect Cloud (migrated from Airflow for better developer experience)

## Data Quality Highlights

- Average Quality Score: 97.5%
- Total Rows Processed: 500,000+
- Quarantine Logic: invalid rows are always written to `quarantine_zone.csv` with the reason; if the overall score falls below the 80% threshold, the run halts before any load
- Invalid Data Detected: ~2.5% of records (auto-quarantined)
- Columns Validated: 11 critical columns
- Daily run time at 6 AM

## Tech Stack

- Processing: PySpark
- Orchestration: Prefect Cloud
- Transformations: dbt (models, snapshots, macros, tests)
- Warehousing: BigQuery + PostgreSQL
- Containerization: Docker + Docker Compose
- CI/CD: GitHub Actions
- Data Quality: Custom scoring engine + quarantine logic
- Monitoring: Logging + Prefect Cloud


## CI/CD Pipeline

Two GitHub Actions workflows gate every change:

**CI** (`prefect-ci.yml`) — runs on every push/PR to `master`:
- Verifies the Prefect flow imports cleanly
- Dry-run parameter validation
- Unit tests with coverage (pytest): quality engine, schema validation, 
  storage, tracking and flow branching, including deliberately invalid rows 
  to confirm quarantine logic actually fires
- Docker image build
- Security: CodeQL static analysis, Trivy container scan, TruffleHog 
  secrets scan, pip-audit dependency scan

**CD** (`prefect-cd.yml`) — triggers automatically once CI succeeds:
- Manual approval gate before deployment
- Runs the full pipeline (Spark → quality gate → Postgres → BigQuery → 
  dbt run/test) against sample data
- Tags the deployment with a version + date on success

No secrets or real credentials are ever committed — all connection 
details are injected via GitHub Actions secrets at runtime.


## Sample Data

This repository does **not** include full production datasets.

| File | Purpose | Location |
|------|---------|----------|
| `cleaned_data_test.csv` | Small sample used by CI/CD smoke tests | `samples/` (or generated in Actions) |
| `cleaned_data_v1.csv` | Full local/production-scale dataset (~500K rows) | Local / private only (gitignored) |

**Why?**
- Keeps the public repo lightweight
- Avoids publishing large or sensitive raw data
- Still allows full pipeline validation in CI/CD with a small test file

To run locally with full data:
1. Place `cleaned_data_v1.csv` in the expected data path
2. Set `CSV_FILENAME=cleaned_data_v1.csv` in `.env`
3. Run the pipeline

CI/CD always uses the test sample via:
```bash
CSV_FILENAME=cleaned_data_test.csv
```
---
## Documentation

- [ETL-Pipeline](etl-pipeline/etl_pipeline.py)
- [Production Orchestration Flow](https://github.com/AM7013/production-ETL-pipeline/blob/master/orchestration/Prefect/etl_flow.py) — the Prefect flow actually run by CI/CD
- [Modular Pipeline Components](https://github.com/AM7013/production-ETL-pipeline/blob/master/orchestration/Prefect/tasks) — reusable, independently-tested task modules (extraction, quality scoring, storage, tracking)
- [dbt Project](https://github.com/AM7013/production-ETL-pipeline/blob/master/dbt) — models, snapshots, macros, and tests
- [CI/CD Workflows](https://github.com/AM7013/production-ETL-pipeline/blob/master/.github/workflows)
- [Sample Data](https://github.com/AM7013/production-ETL-pipeline/blob/master/samples)


## Backup and Recovery

The pipeline can rebuild most of its data by re-running, but three tables only exist in Postgres and cannot be recreated:

- `snapshots.orders`
- `snapshots."TotalAmount"`
- `public.pipeline_runs` (the run audit trail)

These are backed up every day to BigQuery, and the restore path has been tested end to end.

**Backup** (`backup_to_bigquery.py`, run by the `Backup to BigQuery` workflow):
- Runs on a daily schedule (03:17 UTC, GitHub may start it a few hours late) and can also be started manually
- Reads all three tables in one transaction, so the copies match each other
- Loads them to BigQuery with explicit column types, then checks the row counts against what was read
- Keeps the newest 30 backups and prunes older ones
- Shrink guard: if the new row counts are lower than the previous backup, the new copy is deleted and the run fails, so a damaged database cannot silently replace a good backup. Deleting data on purpose needs the `allow_shrink` checkbox when starting the run manually
- A failed run is the alert: GitHub sends a failure email

**Restore** (`restore_from_bigquery.py`):
- Never writes into the live tables. It loads a backup into a separate `restore_<backup_id>` schema, checks row counts, column names and data types, and only then are the tables moved into place by hand with the SQL in the runbook
- `--list` shows the available backups with their row counts
- `--verify-only` does the whole restore and rolls it back, which is what the `Backup restore test` workflow runs against staging

**What was proven:**
- The scheduled backup runs on its own and passes its checks
- A full restore drill on a temporary Neon branch: damaged tables were restored from a backup, then row counts and checksums matched production

**Limits:**
- BigQuery sandbox tables expire after 60 days, so the daily job has to keep running
- GitHub pauses scheduled workflows on a public repo after 60 days without repository activity
- The `.env` file and the Google service-account key are not backed up by the pipeline, keep copies in a password manager

Full steps for a real emergency are in [Docs/ADR/RECOVERY.md](Docs/ADR/RECOVERY.md), the reasoning is in [ADR 0008](Docs/ADR/0008-bigquery-backups-and-restore.md).

---
## Troubleshooting

| Issue | Solution |
|-------|----------|
| `docker build` fails | Run it from the repo root (the folder that contains `requirements.txt`) and make sure Docker Desktop is running |
| `Connection refused` to Postgres inside the container | `localhost` is the container itself; set `DB_HOST=host.docker.internal` for a local Postgres, or use your hosted database's host |
| `Timed out while attempting to connect to ephemeral Prefect API server` or Prefect 401/404 | Pass `PREFECT_API_URL` (format `https://api.prefect.cloud/api/accounts/<account_id>/workspaces/<workspace_id>`) and `PREFECT_API_KEY` with `-e` |
| BigQuery authentication error | Mount your service-account key into the container and set `GOOGLE_APPLICATION_CREDENTIALS` to its path inside the container |
| dbt model failures | Run `dbt debug` and check connection to BigQuery/PostgreSQL |
| Prefect flow not visible | Check you're logged in with `prefect cloud login` |
| High memory usage | Increase Docker resource limits or reduce Spark partitions |

---

## Roadmap
- [x] Built scalable PySpark ETL pipeline handling 500K+ records
- [x] Implemented advanced Data Quality Engine with 97.5% score + quarantine logic
- [x] Integrated dbt for transformations (incremental models, SCD Type 2, tests)
- [x] Set up dual warehousing (PostgreSQL staging + BigQuery analytics)
- [x] Containerized with Docker + multi-stage builds
- [x] Implemented CI/CD with GitHub Actions (manual approval + security scanning)
- [x] Migrated orchestration from Airflow to Prefect Cloud
- [x] Added comprehensive logging and monitoring
- [x] Cost monitoring & optimization alerts
- [x] Multi-environment support (dev/prod/staging)
- [x] Improve Quality Checks in etl_flow.py
- [x] Fix hardcoded values
- [x] Fix Monolithic script
- [x] Reconcile duplicate quality/extraction logic between `tasks/` and `orchestration/Prefect/etl_flow.py`
- [x] Full `dbt build` audit pass across all models/snapshots
- [x] Expand test coverage
- [x] Add CI/CD for DBT
- [x] Fixed Quality issues on Quarantine
- [ ] Add Better CLI
- [ ] Add a second dbt profile for BigQuery
- [ ] Add Terraform

## Quick Start
``` bash
git clone https://github.com/AM7013/production-ETL-pipeline.git

cd production-ETL-pipeline

cp .env.example .env

docker build -f orchestration/Docker/Dockerfile -t prefect-etl .
```

Run the pipeline in the container (the image reads secrets at run time, nothing is baked in):
``` bash
docker run --rm \
  --env-file .env \
  -e PREFECT_API_URL=<your Prefect Cloud API URL> \
  -e PREFECT_API_KEY=<your Prefect API key> \
  -v "/path/to/your-gcp-key.json:/app/gcp-key.json" \
  -e GOOGLE_APPLICATION_CREDENTIALS=/app/gcp-key.json \
  prefect-etl python etl_flow.py
```
Notes:
- `PREFECT_API_URL` must be the API address, `https://api.prefect.cloud/api/accounts/<account_id>/workspaces/<workspace_id>`, not the `app.prefect.cloud` page address.
- Inside the container `localhost` is the container itself. For a Postgres running on your machine set `DB_HOST=host.docker.internal`; a hosted database (Neon, etc.) works with its normal host.
- Keep your Google service-account key out of the repo and out of the image; mount it as shown.
- On Windows PowerShell replace the `\` line endings with a backtick.

To run the unit tests (the same ones CI runs, in [orchestration/Prefect/tests](orchestration/Prefect/tests/)):
``` bash
cd orchestration/Prefect
python -m pytest tests -v
```

## Structure
``` text
production-ETL-pipeline/
├── .github/
│   └── workflows/
│       ├── prefect-ci.yml
│       └── prefect-cd.yml
├── Docs/
│   └── ADR/                     # Architecture decision records
├── Screenshot/                  # Screenshots for README
├── dbt/                         # dbt project
│   ├── macros/
│   ├── models/
│   ├── snapshots/
│   ├── tests/
│   └── ... (other dbt folders)
├── etl-pipeline/                # Earlier ETL modules and Docker Compose setup; Sandbox/ holds side experiments
├── orchestration/
│   ├── Docker/
│   │   └── Dockerfile           # Image built and scanned in CI
│   └── Prefect/
│       ├── etl_flow.py          # The flow run by CI/CD
│       ├── prefect.yaml         # Deployment + daily 6 AM UTC schedule
│       ├── tasks/               # Ingestion, quality, storage, tracking modules
│       └── tests/               # Unit tests run in CI
├── samples/                     # Sample data
│   └── cleaned_data_test.csv
├── .dockerignore
├── .env.example
├── .gitignore
├── .prefectignore
├── .trivyignore
├── LICENSE
├── README.md
├── requirements.txt
└── run_cd.py
```


## What I Learned

- Data quality must be enforced before loading, not after — bad data can poison downstream analytics
- Modern orchestration tools like Prefect offer significantly better developer experience than traditional tools for mid-size pipelines
- Proper CI/CD with manual approval gates and deployment tagging dramatically increases confidence in production deployments
- Cloud warehousing best practices (partitioning + clustering) have a massive impact on both cost and query performance

## License

MIT License - see LICENSE file for details.
