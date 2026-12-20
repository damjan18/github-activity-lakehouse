import argparse
import os
import shutil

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

# a row without any of these cannot be attributed or counted correctly downstream
REQUIRED_COLUMNS = ["event_type", "created_at", "actor_id", "repo_id", "repo_name"]


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True, help="YYYY-MM-DD")
    parser.add_argument("--hour", required=True, type=int, help="0-23")
    return parser.parse_args()


def main():
    args = parse_args()
    hour = f"{args.hour:02d}"
    partition = f"date={args.date}/hour={hour}"
    source = f"{LAKE_PATH}/bronze/gharchive/{partition}/events.json.gz"
    target = f"{LAKE_PATH}/silver/events/{partition}"
    rejected_target = f"{LAKE_PATH}/rejected/events/{partition}"

    spark = (
        SparkSession.builder
        .appName(f"bronze_to_silver_{args.date}_{hour}")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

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
    ).cache()

    is_valid = F.lit(True)
    for column in REQUIRED_COLUMNS:
        is_valid = is_valid & F.col(column).isNotNull()

    valid = events.filter(is_valid)
    rejected = events.filter(~is_valid).withColumn(
        "reject_reason",
        F.concat_ws(", ", *[
            F.when(F.col(column).isNull(), F.lit(f"missing {column}"))
            for column in REQUIRED_COLUMNS
        ]),
    )

    # one hour is small, so a single file avoids thousands of tiny ones later
    valid.coalesce(1).write.mode("overwrite").parquet(target)
    written = spark.read.parquet(target).count()

    # rerunning an hour must not leave rejected rows from an earlier run behind
    rejected_count = rejected.count()
    if rejected_count > 0:
        rejected.coalesce(1).write.mode("overwrite").parquet(rejected_target)
    elif os.path.exists(rejected_target):
        shutil.rmtree(rejected_target)

    duplicates = raw_count - written - rejected_count
    print(f"Read {raw_count} raw events: wrote {written} to silver, "
          f"rejected {rejected_count}, dropped {duplicates} duplicates or rows without id")

    spark.stop()


if __name__ == "__main__":
    main()