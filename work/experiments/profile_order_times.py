"""Are order times trustworthy? Compare them with the shopper's purchase event.

Run from resources/:
    docker compose exec spark spark-submit /home/jovyan/work/experiments/profile_order_times.py
    /home/jovyan/data/history
"""

import sys
from pathlib import Path

sys.path.insert(0, "/home/jovyan/work")
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F

from lib import schemas as S  # noqa: E402

root = sys.argv[1]
spark = SparkSession.builder.appName("profile-order-times").config("spark.sql.session.timeZone", "UTC").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")


def show(title, df, n=60):
    print(f"\n=== {title}")
    df.show(n, truncate=False)


clicks = Path(root, "clickstream")
old_events = spark.read.schema(S.CLICKSTREAM_OLD).parquet(*map(str, sorted(clicks.glob("year=*/month=*"))))
new_events = spark.read.schema(S.CLICKSTREAM_NEW).parquet(*map(str, sorted(clicks.glob("ingest_date=*"))))


def purchases(df, name):
    return df.where("event_type = 'purchase'").select(
        "order_id", F.col("event_ts").cast("timestamp_ntz").alias("event_ts"), F.lit(name).alias("platform")
    )


# One time per order, so repeated purchase events cannot multiply rows.
bought = (
    purchases(old_events, "old")
    .unionByName(purchases(new_events, "new"))
    .groupBy("order_id")
    .agg(F.min("event_ts").alias("event_ts"), F.min("platform").alias("platform"), F.count("*").alias("events"))
)

folders = sorted(p for p in Path(root, "orders").iterdir() if p.is_dir())
parts = []
for schema, keep in ((S.ORDERS_OLD, lambda d: d < S.ORDERS_NEW_FROM), (S.ORDERS_NEW, lambda d: d >= S.ORDERS_NEW_FROM)):
    paths = [str(p) for p in folders if keep(p.name.split("=")[1])]
    parts.append(spark.read.schema(schema).parquet(*paths).select("order_id", "line_no", "order_ts", "channel", "city"))
orders = (
    parts[0]
    .unionByName(parts[1])
    .groupBy("order_id")
    .agg(
        F.min("order_ts").alias("order_ts"),
        F.countDistinct("order_ts").alias("times"),
        F.countDistinct("line_no").alias("lines"),
        F.first("channel").alias("channel"),
        F.first("city").alias("city"),
    )
)

j = (
    orders.join(bought, "order_id", "left")
    .withColumn("minutes", F.timestamp_diff("MINUTE", "event_ts", "order_ts"))
    .withColumn(
        "gap",
        F.expr("""case when event_ts is null then 'no purchase event'
         when minutes between -5 and 5 then 'same time' when minutes between 55 and 65 then 'order 1h later'
         when minutes between -65 and -55 then 'order 1h earlier' else 'other' end"""),
    )
    .cache()
)

show(
    "Order time compared with purchase event",
    j.groupBy("gap").agg(F.count("*").alias("orders"), F.min("order_ts").alias("from"), F.max("order_ts").alias("to")),
)
show("By channel", j.groupBy("channel").pivot("gap").count())
show("By city", j.groupBy("city").pivot("gap").count())
show("By month", j.groupBy(F.date_format("order_ts", "yyyy-MM").alias("month")).pivot("gap").count().orderBy("month"))
show(
    "First and last shifted order, by channel",
    j.where("gap = 'order 1h later'")
    .groupBy("channel")
    .agg(F.min("order_ts").alias("first"), F.max("order_ts").alias("last"), F.count("*").alias("orders")),
)
show(
    "Minutes apart where the gap is 'other'",
    j.where("gap = 'other'")
    .groupBy((F.floor(F.col("minutes") / 60)).alias("hours_apart"))
    .count()
    .orderBy(F.desc("count")),
    15,
)
show("Distinct order times within one order", j.groupBy("times").count())
show(
    "Purchase events per order, compared with its lines",
    j.where("events is not null")
    .groupBy("platform")
    .agg(
        F.count("*").alias("orders"),
        F.sum("lines").alias("lines"),
        F.sum("events").alias("purchase_events"),
        F.count_if(F.col("events") == F.col("lines")).alias("orders_where_equal"),
    ),
)
spark.stop()
