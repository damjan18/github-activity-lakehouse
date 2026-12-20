import argparse
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

LAKE_PATH = os.environ.get("LAKE_PATH", "/opt/airflow/lake")
COMMENT_TYPES = ["IssueCommentEvent", "PullRequestReviewCommentEvent", "CommitCommentEvent"]


def count_where(condition):
    return F.count(F.when(condition, 1))


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True, help="YYYY-MM-DD")
    return parser.parse_args()


def main():
    args = parse_args()
    silver_root = f"{LAKE_PATH}/silver/events"
    gold_root = f"{LAKE_PATH}/gold"

    spark = (
        SparkSession.builder
        .appName(f"silver_to_gold_{args.date}")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # basePath keeps the hour= folders as a column
    events = (
        spark.read.option("basePath", silver_root)
        .parquet(f"{silver_root}/date={args.date}")
        .withColumn("action", F.get_json_object("payload_json", "$.action"))
    )

    event_type = F.col("event_type")
    action = F.col("action")

    repo_daily = events.groupBy("repo_id", "repo_name").agg(
        F.count("*").alias("total_events"),
        count_where(event_type == "WatchEvent").alias("stars"),
        count_where(event_type == "ForkEvent").alias("forks"),
        count_where((event_type == "PullRequestEvent") & (action == "opened")).alias("prs_opened"),
        count_where((event_type == "PullRequestEvent") & (action == "merged")).alias("prs_merged"),
        count_where((event_type == "IssuesEvent") & (action == "opened")).alias("issues_opened"),
        count_where((event_type == "IssuesEvent") & (action == "closed")).alias("issues_closed"),
        count_where(event_type == "PullRequestReviewEvent").alias("reviews"),
        count_where(event_type.isin(COMMENT_TYPES)).alias("comments"),
        count_where(event_type == "ReleaseEvent").alias("releases"),
        count_where(F.col("is_bot")).alias("bot_events"),
        F.countDistinct(F.when(~F.col("is_bot"), F.col("actor_id"))).alias("human_contributors"),
    )

    activity_hourly = events.groupBy("hour", "event_type", "is_bot").agg(
        F.count("*").alias("events"),
        F.countDistinct("actor_id").alias("actors"),
        F.countDistinct("repo_id").alias("repos"),
    )

    outputs = {
        "repo_activity_daily": repo_daily,
        "activity_hourly": activity_hourly,
    }
    for table, df in outputs.items():
        target = f"{gold_root}/{table}/date={args.date}"
        df.coalesce(1).write.mode("overwrite").parquet(target)
        rows = spark.read.parquet(target).count()
        print(f"Wrote {rows} rows to {target}")

    spark.stop()


if __name__ == "__main__":
    main()