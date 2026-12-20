import gzip
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests
from airflow.sdk import dag, task

LAKE_PATH = Path(os.environ.get("LAKE_PATH", "/opt/airflow/lake"))
SPARK_JOBS = "/opt/airflow/spark"
GHARCHIVE_URL = "https://data.gharchive.org/{date}-{hour}.json.gz"


def spark_submit(script, *args):
    return (
        "spark-submit --master 'local[2]' --driver-memory 1g "
        f"{SPARK_JOBS}/{script} " + " ".join(args)
    )


@dag(
    dag_id="gharchive_hourly",
    schedule="@hourly",
    start_date=datetime(2026, 12, 19, tzinfo=timezone.utc),
    catchup=False,
    # gold rewrites a whole day, so two runs must never write it at once
    max_active_runs=1,
    default_args={"retries": 6, "retry_delay": timedelta(minutes=10)},
    tags=["gharchive"],
)
def gharchive_hourly():
    @task
    def download_hour(logical_date=None, dag_run=None):
        run_time = (logical_date or dag_run.run_after).astimezone(timezone.utc)
        # each run fetches the hour that just finished
        hour_start = run_time.replace(minute=0, second=0, microsecond=0) - timedelta(hours=1)

        date_str = hour_start.strftime("%Y-%m-%d")
        url = GHARCHIVE_URL.format(date=date_str, hour=hour_start.hour)

        target_dir = (
            LAKE_PATH / "bronze" / "gharchive"
            / f"date={date_str}" / f"hour={hour_start.hour:02d}"
        )
        target_dir.mkdir(parents=True, exist_ok=True)
        target = target_dir / "events.json.gz"
        tmp = target_dir / "events.json.gz.tmp"

        with requests.get(url, stream=True, timeout=60) as response:
            response.raise_for_status()
            with open(tmp, "wb") as f:
                for chunk in response.iter_content(chunk_size=1024 * 1024):
                    f.write(chunk)

        # catch a truncated download here instead of in Spark later
        with gzip.open(tmp, "rb") as f:
            while f.read(1024 * 1024):
                pass

        tmp.replace(target)
        size_mb = target.stat().st_size / 1024 / 1024
        print(f"Saved {url} -> {target} ({size_mb:.1f} MB)")
        return {"date": date_str, "hour": hour_start.hour}

    @task.bash
    def bronze_to_silver(partition: dict):
        return spark_submit(
            "bronze_to_silver.py",
            f"--date {partition['date']}",
            f"--hour {partition['hour']}",
        )

    # checks run on data that will not change between attempts, so retrying only delays the alert
    @task.bash(retries=0)
    def check_silver(partition: dict):
        return spark_submit(
            "quality_checks.py",
            "--layer silver",
            f"--date {partition['date']}",
            f"--hour {partition['hour']}",
        )

    @task.bash
    def silver_to_gold(partition: dict):
        return spark_submit("silver_to_gold.py", f"--date {partition['date']}")

    @task.bash(retries=0)
    def check_gold(partition: dict):
        return spark_submit(
            "quality_checks.py",
            "--layer gold",
            f"--date {partition['date']}",
        )

    partition = download_hour()
    (
        bronze_to_silver(partition)
        >> check_silver(partition)
        >> silver_to_gold(partition)
        >> check_gold(partition)
    )


gharchive_hourly()