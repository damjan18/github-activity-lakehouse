import argparse
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, LongType, StringType, StructField, StructType

LAKE_PATH = os.environ.get("LAKE_PATH", "/opt/airflow/lake")

EVENT_SCHEMA = StructType([
    StructField("id", StringType()),
    StructField("type", StringType()),
    StructField("actor", StructType([
        StructField("id", LongType()),
        StructField("login", StringType()),
    ])),
    StructField("repo", StructType([
        StructField("id", LongType()),
        StructField("name", StringType()),
    ])),
    StructField("org", StructType([
        StructField("id", LongType()),
        StructField("login", StringType()),
    ])),
    # payload differs per event type, so it stays raw JSON in silver
    StructField("payload", StringType()),
    StructField("public", BooleanType()),
    StructField("created_at", StringType()),
])


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True, help="YYYY-MM-DD")
    parser.add_argument("--hour", required=True, type=int, help="0-23")
    return parser.parse_args()


def main():
    args = parse_args()
    hour = f"{args.hour:02d}"
    source = f"{LAKE_PATH}/bronze/gharchive/date={args.date}/hour={hour}/events.json.gz"
    target = f"{LAKE_PATH}/silver/events/date={args.date}/hour={hour}"

    spark = (
        SparkSession.builder
        .appName(f"bronze_to_silver_{args.date}_{hour}")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )

    raw = spark.read.schema(EVENT_SCHEMA).json(source)
    raw_count = raw.count()

    events = (
        raw
        .filter(F.col("id").isNotNull())
        .dropDuplicates(["id"])
        .select(
            F.col("id").alias("event_id"),
            F.col("type").alias("event_type"),
            F.to_timestamp("created_at").alias("created_at"),
            F.col("actor.id").alias("actor_id"),
            F.col("actor.login").alias("actor_login"),
            F.col("actor.login").endswith("[bot]").alias("is_bot"),
            F.col("repo.id").alias("repo_id"),
            F.col("repo.name").alias("repo_name"),
            F.split(F.col("repo.name"), "/").getItem(0).alias("repo_owner"),
            F.col("org.login").alias("org_login"),
            F.col("payload").alias("payload_json"),
        )
    )

    # one hour is small, so a single file avoids thousands of tiny ones later
    events.coalesce(1).write.mode("overwrite").parquet(target)

    written = spark.read.parquet(target).count()
    print(f"Read {raw_count} raw events, wrote {written} to {target} "
          f"({raw_count - written} duplicates or invalid rows removed)")

    spark.stop()


if __name__ == "__main__":
    main()