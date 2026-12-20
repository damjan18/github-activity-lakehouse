import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

LAKE_PATH = os.environ.get("LAKE_PATH", "/opt/airflow/lake")


def main():
    spark = (
        SparkSession.builder
        .appName("profile_silver")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # partition folders date=/hour= become columns automatically
    events = spark.read.parquet(f"{LAKE_PATH}/silver/events").cache()
    total = events.count()
    print(f"\nTotal events: {total}")

    print("\n1. Events by type")
    (events.groupBy("event_type").count()
        .withColumn("pct", F.round(F.col("count") * 100 / total, 1))
        .orderBy(F.desc("count"))
        .show(30, truncate=False))

    print("2. Bots vs humans")
    (events.groupBy("is_bot").count()
        .withColumn("pct", F.round(F.col("count") * 100 / total, 1))
        .show())

    print("3. Most active repos")
    (events.groupBy("repo_name").count()
        .orderBy(F.desc("count"))
        .show(10, truncate=False))

    print("4. Action values per event type")
    (events
        .withColumn("action", F.get_json_object("payload_json", "$.action"))
        .groupBy("event_type", "action").count()
        .orderBy("event_type", F.desc("count"))
        .show(50, truncate=False))

    print("5. Payload keys per event type")
    (events
        .withColumn("key", F.explode(F.expr("json_object_keys(payload_json)")))
        .groupBy("event_type")
        .agg(F.array_sort(F.collect_set("key")).alias("payload_keys"))
        .orderBy("event_type")
        .show(30, truncate=False))

    spark.stop()


if __name__ == "__main__":
    main()