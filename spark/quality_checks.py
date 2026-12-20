import argparse
import json
import os
import sys
from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

LAKE_PATH = os.environ.get("LAKE_PATH", "/opt/airflow/lake")

REQUIRED_COLUMNS = ["event_id", "event_type", "created_at", "actor_id", "repo_id", "repo_name"]
KNOWN_EVENT_TYPES = {
    "CommitCommentEvent", "CreateEvent", "DeleteEvent", "DiscussionEvent",
    "ForkEvent", "GollumEvent", "IssueCommentEvent", "IssuesEvent",
    "MemberEvent", "PublicEvent", "PullRequestEvent",
    "PullRequestReviewCommentEvent", "PullRequestReviewEvent",
    "PullRequestReviewThreadEvent", "PushEvent", "ReleaseEvent",
    "SponsorshipEvent", "WatchEvent",
}


class Checks:
    def __init__(self):
        self.results = []

    def add(self, name, passed, detail, severity="error"):
        self.results.append(
            {"check": name, "passed": passed, "severity": severity, "detail": detail}
        )
        status = "PASS" if passed else severity.upper()
        print(f"[{status}] {name}: {detail}")

    def errors(self):
        return [r for r in self.results if not r["passed"] and r["severity"] == "error"]


def check_silver(spark, checks, date, hour):
    df = spark.read.parquet(
        f"{LAKE_PATH}/silver/events/date={date}/hour={hour:02d}"
    ).cache()
    total = df.count()
    checks.add("row_count", total > 0, f"{total} rows")
    if total == 0:
        return

    duplicates = total - df.select("event_id").distinct().count()
    checks.add("event_id_unique", duplicates == 0, f"{duplicates} duplicate ids")

    for column in REQUIRED_COLUMNS:
        nulls = df.filter(F.col(column).isNull()).count()
        checks.add(f"not_null_{column}", nulls == 0, f"{nulls} nulls")

    seen = {row["event_type"] for row in df.select("event_type").distinct().collect()}
    unknown = sorted(seen - KNOWN_EVENT_TYPES)
    checks.add(
        "known_event_types", not unknown,
        f"unknown types: {unknown}" if unknown else "all types known",
        severity="warning",
    )

    start = datetime.fromisoformat(f"{date}T{hour:02d}:00:00+00:00")
    end = start + timedelta(hours=1)
    outside = df.filter(
        (F.col("created_at") < F.lit(start)) | (F.col("created_at") >= F.lit(end))
    ).count()
    share = outside / total
    checks.add(
        "created_at_in_hour", share <= 0.05,
        f"{share:.1%} of events created outside {start:%H:%M}-{end:%H:%M} UTC",
        severity="warning",
    )
    rejected_path = f"{LAKE_PATH}/rejected/events/date={date}/hour={hour:02d}"
    rejected = spark.read.parquet(rejected_path).count() if os.path.exists(rejected_path) else 0
    rejected_share = rejected / (total + rejected)
    checks.add(
        "rejected_share", rejected_share <= 0.01,
        f"{rejected} rows quarantined ({rejected_share:.2%})",
        severity="warning",
    )


def check_gold(spark, checks, date):
    silver_total = spark.read.parquet(f"{LAKE_PATH}/silver/events/date={date}").count()
    hourly = spark.read.parquet(f"{LAKE_PATH}/gold/activity_hourly/date={date}")
    repo_daily = spark.read.parquet(f"{LAKE_PATH}/gold/repo_activity_daily/date={date}")

    hourly_total = hourly.agg(F.sum("events")).first()[0] or 0
    checks.add(
        "hourly_reconciles_with_silver", hourly_total == silver_total,
        f"gold {hourly_total} vs silver {silver_total}",
    )

    repo_total = repo_daily.agg(F.sum("total_events")).first()[0] or 0
    checks.add(
        "repo_daily_reconciles_with_silver", repo_total == silver_total,
        f"gold {repo_total} vs silver {silver_total}",
    )

    # a repo renamed during the day shows up twice, which is real but worth knowing
    rows = repo_daily.count()
    repos = repo_daily.select("repo_id").distinct().count()
    checks.add(
        "repo_id_unique", rows == repos,
        f"{rows - repos} repos with more than one name",
        severity="warning",
    )


def write_results(checks, layer, date, hour):
    folder = f"{LAKE_PATH}/quality/{layer}/date={date}"
    if hour is not None:
        folder += f"/hour={hour:02d}"
    os.makedirs(folder, exist_ok=True)
    with open(f"{folder}/results.json", "w") as f:
        json.dump(
            {
                "layer": layer,
                "date": date,
                "hour": hour,
                "checked_at": datetime.now(timezone.utc).isoformat(),
                "results": checks.results,
            },
            f,
            indent=2,
        )


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--layer", required=True, choices=["silver", "gold"])
    parser.add_argument("--date", required=True, help="YYYY-MM-DD")
    parser.add_argument("--hour", type=int, help="0-23, required for silver")
    return parser.parse_args()


def main():
    args = parse_args()
    if args.layer == "silver" and args.hour is None:
        sys.exit("--hour is required for silver checks")

    spark = (
        SparkSession.builder
        .appName(f"quality_{args.layer}_{args.date}")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    checks = Checks()
    if args.layer == "silver":
        check_silver(spark, checks, args.date, args.hour)
    else:
        check_gold(spark, checks, args.date)

    write_results(checks, args.layer, args.date, args.hour)
    spark.stop()

    errors = checks.errors()
    if errors:
        sys.exit(f"{len(errors)} quality check(s) failed")
    print("All blocking checks passed")


if __name__ == "__main__":
    main()