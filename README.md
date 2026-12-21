# GitHub Activity Lakehouse

An hourly batch pipeline over public GitHub events from GH Archive. Airflow
downloads each hour, Spark cleans it and builds daily aggregates, and a
Streamlit dashboard reads the results with DuckDB. Everything runs locally in
Docker.

![Dashboard](docs/dashboard.png)

## What it does

Every hour Airflow downloads the GH Archive file for the hour that just ended
(`https://data.gharchive.org/YYYY-MM-DD-H.json.gz`) and moves it through
three layers:

- **Bronze**: the raw `.json.gz` file as downloaded, under
  `bronze/gharchive/date=YYYY-MM-DD/hour=HH/`.
- **Silver**: one row per event in Parquet. Spark reads the JSON with an
  explicit schema, removes duplicate event IDs, flattens actor, repo and org
  into columns and flags bots (logins ending in `[bot]`). The payload stays as
  raw JSON because its shape differs per event type. Rows that cannot be
  attributed to a repository go to `rejected/events/` with a `reject_reason`.
- **Gold**: two tables, rebuilt for the whole day on every run.
  - `repo_activity_daily`: one row per repository and day with stars, forks,
    opened and merged pull requests, opened and closed issues, reviews,
    comments, releases, bot events and the number of human contributors.
  - `activity_hourly`: events per hour, event type and bot or human, with
    distinct actors and repositories.

Quality checks run after silver and after gold. A failed check stops the run,
so bad data does not reach gold or the dashboard.

## Architecture

```mermaid
flowchart LR
    gha[GH Archive<br/>hourly .json.gz] -->|download_hour| bronze[(bronze<br/>raw files)]
    bronze -->|bronze_to_silver<br/>Spark| silver[(silver<br/>Parquet)]
    bronze -->|invalid rows| rejected[(rejected)]
    silver -->|check_silver| gate1{checks}
    gate1 -->|silver_to_gold<br/>Spark| gold[(gold<br/>daily aggregates)]
    gold -->|check_gold| gate2{checks}
    gold --> dash[Streamlit + DuckDB]
    subgraph Docker Compose
        bronze
        silver
        rejected
        gold
        dash
    end
```

| Component              | Version | Role                                                                               |
| ---------------------- | ------- | ---------------------------------------------------------------------------------- |
| Apache Airflow         | 3.4.1   | Scheduling, retries, backfill. LocalExecutor, Postgres 16 metadata                 |
| Apache Spark (PySpark) | 4.0.0   | Bronze to silver, silver to gold, quality checks. Local mode, 2 cores, 1 GB driver |
| Parquet on local disk  |         | Data lake, mounted into the containers                                             |
| DuckDB + Streamlit     |         | Dashboard reading gold Parquet directly                                            |

## The DAG

`gharchive_hourly` runs every hour:

```
download_hour → bronze_to_silver → check_silver → silver_to_gold → check_gold
```

| Task               | What it does                                              | Retries         |
| ------------------ | --------------------------------------------------------- | --------------- |
| `download_hour`    | Downloads the hour, verifies the gzip, saves it to bronze | 6, every 10 min |
| `bronze_to_silver` | Spark job: schema, dedup, flattening, quarantine          | 6               |
| `check_silver`     | Quality checks on the silver hour                         | 0               |
| `silver_to_gold`   | Spark job: rebuilds both gold tables for the day          | 6               |
| `check_gold`       | Reconciles gold with silver                               | 0               |

GH Archive often publishes a file a few minutes after the hour ends. Until
then the download gets a 404, and the retry picks it up later.

The checks do not retry. They run on data that does not change between
attempts, so a retry would only delay the failure.

`max_active_runs=1` because gold rewrites a whole day. Two runs for the same
day writing at once could overwrite each other's result.

### Idempotency

Every step can be rerun for the same hour and gives the same result:

- the download writes to a `.tmp` file, checks it, then renames it
- silver and gold overwrite their own partition
- gold is recomputed from silver for the whole day
- if a rerun finds no rejected rows, the old rejected folder for that hour is removed

Because of this, the whole history was reprocessed with one backfill after
the quarantine logic was added.

### Backfill

```
docker compose exec airflow-scheduler airflow backfill create \
  --dag-id gharchive_hourly \
  --from-date 2026-12-19T01:00:00 \
  --to-date 2026-12-20T14:00:00 \
  --max-active-runs 1 \
  --reprocess-behavior completed
```

`--max-active-runs` on a backfill is applied independently of the DAG's own
`max_active_runs`, so it has to be set to 1 here as well.

## Data quality

| Layer  | Check                                                                        | Severity |
| ------ | ---------------------------------------------------------------------------- | -------- |
| silver | `row_count`: the hour is not empty                                           | error    |
| silver | `event_id_unique`                                                            | error    |
| silver | `not_null` on event_id, event_type, created_at, actor_id, repo_id, repo_name | error    |
| silver | `known_event_types`: no event types outside the known list                   | warning  |
| silver | `created_at_in_hour`: at most 5% of events from outside the hour             | warning  |
| silver | `rejected_share`: at most 1% of the hour quarantined                         | warning  |
| gold   | `hourly_reconciles_with_silver`                                              | error    |
| gold   | `repo_daily_reconciles_with_silver`                                          | error    |
| gold   | `repo_id_unique`: one name per repository per day                            | warning  |

`known_event_types` is there because the event stream has already changed
once (see below). If GitHub adds or removes an event type, the check reports it.

Results are written as JSON to `lake/quality/<layer>/date=.../`.

## What the data showed

**GH Archive is much smaller than it used to be.** The same hour was 121 MB in
2024 (2024-12-19, 10:00 UTC) and 4.5 MB in 2026 (2026-12-19, 10:00 UTC). The
whole of 2026-12-19 has 94,676 events in silver. The hours processed here
contain no `PushEvent`, `CreateEvent` or `DeleteEvent` at all. GitHub
[trimmed Events API payloads in 2025](https://github.blog/changelog/2025-08-08-upcoming-changes-to-github-events-api-payloads/)
and stopped returning commit details in October 2025, and Google's open
source team [estimates that GH Archive now captures a much smaller share of
public activity](https://opensource.googleblog.com/2026/09/how-much-should-you-trust-your-oss-data.html).
For this reason the gold layer has no commit-based metrics.

**About 31% of events come from bots.** They are counted separately, and
contributor counts include humans only.

**Some fork events have no source repository.** 3 of 94,679 events on
2026-12-19 were `ForkEvent`s with no `repo`, most likely because the original
repository was deleted or made private. They are quarantined. Before the
quarantine existed, gold grouped them into a repository with a null ID, and
the gold reconciliation still passed because that null row was counted too.
The silver not-null check is what found them.

**Repositories change names during a day.** 41 repositories appeared under
more than one name on 2026-12-19. Gold groups by `repo_id` and `repo_name`,
so these show up as separate rows, and the check reports it as a warning.

Full profiling notes: [docs/data_profiling.md](docs/data_profiling.md).

## Design decisions

| Choice                                           | Instead of                                               | Why                                                                                                                                       |
| ------------------------------------------------ | -------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------- |
| Airflow LocalExecutor                            | CeleryExecutor, the default in the official Compose file | Fits on an 8 GB laptop. One DAG does not need Redis and separate workers                                                                  |
| Spark in local mode inside the Airflow container | A separate Spark cluster                                 | One hour is a few MB. The job code stays the same on a cluster                                                                            |
| Parquet on local disk                            | MinIO                                                    | MinIO community edition was archived in February 2026 and no longer gets releases or security fixes. The lake path comes from `LAKE_PATH` |
| Rebuilding gold for the whole day                | Incremental merge                                        | The data is small, and a full rebuild is simpler and idempotent                                                                           |
| Quarantine folder                                | Dropping bad rows, or failing the run                    | Bad rows stay available for inspection and the pipeline keeps running                                                                     |
| DuckDB + Streamlit                               | A warehouse and a BI tool                                | Reads Parquet directly, no server to run                                                                                                  |

## Problems I ran into

- **`@hourly` in Airflow 3 has no data interval.** A run at 11:00 has
  `data_interval_start` = 11:00, not 10:00 as in Airflow 2. The DAG works out
  the hour itself: run time minus one hour.
- **Git Bash rewrote container paths.** `/opt/airflow/spark/job.py` passed to
  `docker compose exec` became `C:/Program Files/Git/opt/airflow/spark/job.py`.
  Fixed with `MSYS_NO_PATHCONV=1`.
- **Backfill ignored the DAG's concurrency limit** until `--max-active-runs 1`
  was added to the backfill itself.
- **Null repositories passed the gold checks.** Described above. Gold
  reconciliation alone was not enough, the silver checks had to catch it.

## Running it

Requirements: Docker with at least 5 GB of memory (on Windows, set
`memory=5GB` in `%UserProfile%\.wslconfig`) and about 20 GB of free disk.

```
cp .env.example .env
# set AIRFLOW_JWT_SECRET (openssl rand -hex 32) and AIRFLOW_ADMIN_PASSWORD
mkdir -p logs lake
docker compose build
docker compose up airflow-init
docker compose up -d
```

- Airflow: http://localhost:8080, user `airflow`
- Dashboard: http://localhost:8501

Process a single hour, then turn on the schedule:

```
docker compose exec airflow-scheduler airflow dags test gharchive_hourly 2026-12-19T11:00:00+00:00
docker compose exec airflow-scheduler airflow dags unpause gharchive_hourly
```

On Windows with Git Bash, run `export MSYS_NO_PATHCONV=1` first.

## Project structure

```
dags/gharchive_hourly.py     Airflow DAG
spark/bronze_to_silver.py    raw JSON to silver Parquet, quarantine
spark/silver_to_gold.py      daily gold tables
spark/quality_checks.py      silver and gold checks
spark/profile_silver.py      one-off profiling of silver
dashboard/app.py             Streamlit dashboard
docker/                      Airflow and dashboard images
docs/data_profiling.md       profiling notes
```

## Limitations

- Runs on one machine with local storage.
- No unit tests for the Spark jobs yet. The quality checks cover the data, not the code.
- The data only contains what the public Events API still exposes.
- The dashboard runs locally and has no public link.
