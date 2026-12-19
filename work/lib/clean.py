"""Turn raw rows into curated rows and rejected rows.

Every function returns ONE DataFrame with a `reject_reason` column: NULL means
the row is curated. Splitting happens later, so both halves come from the same
rows and always add up to what was read.
"""

import os

from pyspark.sql import Window
from pyspark.sql import functions as F

from lib import rules as R


def batch_month(ts):
    """The month a row belongs to. Rows before or after the history period go to
    the first or last month, where they are rejected as out of period."""
    month = F.trunc(F.to_date(ts), "month")
    return F.greatest(F.lit(R.FIRST_MONTH), F.least(F.lit(R.LAST_MONTH), month))


def _in_period(ts):
    return (ts >= F.lit(R.HISTORY_START).cast("timestamp_ntz")) & (ts < F.lit(R.HISTORY_END).cast("timestamp_ntz"))


def _map(mapping, col):
    return F.create_map(*[F.lit(x) for kv in mapping.items() for x in kv])[col]


def unify_events(old, new):
    """Both platforms in one shape, before any row is judged."""
    common = ["event_id", "session_id", "product_id", "device", "city", "referrer", "order_id", "source_file"]
    old = old.select(
        *common,
        F.col("customer_id"),
        F.col("event_type").alias("raw_event_type"),
        _map(R.OLD_EVENT_TYPES, F.col("event_type")).alias("event_type"),
        F.col("event_ts").alias("event_ts"),
        F.round("price_ghs", 2).cast("decimal(12,2)").alias("price_ghs"),
        F.lit(None).cast("string").alias("app_version"),
        F.lit("old").alias("platform"),
    )
    new = new.select(
        *common,
        F.when(F.col("customer_id") != 0, F.col("customer_id")).alias("customer_id"),  # 0 = anonymous (F-07)
        F.col("event_type").alias("raw_event_type"),
        _map(R.NEW_EVENT_TYPES, F.col("event_type")).alias("event_type"),
        F.col("event_ts").cast("timestamp_ntz").alias("event_ts"),
        (F.col("price_pesewas").cast("decimal(14,0)") / 100).cast("decimal(12,2)").alias("price_ghs"),
        "app_version",
        F.lit("new").alias("platform"),
    )
    return old.unionByName(new).withColumn("batch_month", batch_month(F.col("event_ts")))


def judge_events(events):
    """Mark repeats (F-06) and out-of-period rows (F-08).

    Comparing whole rows is costly and few ids repeat, so first find repeated ids
    from a hash of the id alone. Only those rows are compared in full. Two ids that
    happen to share a hash are compared too, and then both kept.
    """
    if os.environ.get("KK_FULL_DEDUPE") == "1":  # the earlier method, for timing only
        return _compare_copies(events)
    key = F.xxhash64("event_id")
    repeated = events.select(key.alias("_k")).groupBy("_k").count().where("count > 1").select("_k").cache()
    outside = F.when(~_in_period(F.col("event_ts")), "outside_history_period")
    if repeated.isEmpty():
        return events.withColumn("reject_reason", outside)
    flagged = events.withColumn("_k", key)
    single = flagged.join(F.broadcast(repeated), "_k", "left_anti").drop("_k").withColumn("reject_reason", outside)
    return single.unionByName(_compare_copies(flagged.join(F.broadcast(repeated), "_k", "left_semi").drop("_k")))


def _compare_copies(events):
    content = [c for c in events.columns if c not in ("source_file", "batch_month")]
    w = Window.partitionBy("event_id").orderBy("source_file")
    return (
        events.withColumn("_hash", F.xxhash64(*content))
        .withColumn("_copy", F.row_number().over(w))
        .withColumn("_first_hash", F.first("_hash").over(w))
        .withColumn(
            "reject_reason",
            F.when(~_in_period(F.col("event_ts")), "outside_history_period")
            .when((F.col("_copy") > 1) & (F.col("_hash") == F.col("_first_hash")), "repeat_delivery")
            .when(F.col("_copy") > 1, "conflicting_repeat"),
        )
        .drop("_hash", "_copy", "_first_hash")
    )


def unify_orders(old, new):
    """Both platforms in one shape, with the app clock put right (F-01)."""

    def shape(df, customer):
        return df.select(
            "order_id",
            "line_no",
            customer.alias("customer_id"),
            F.col("customer_id").cast("string").alias("raw_customer_id"),
            "product_id",
            "quantity",
            "unit_price_ghs",
            "discount_ghs",
            "promo_code",
            F.col("order_ts").alias("order_ts_recorded"),
            "channel",
            "city",
            "status",
            "exported_at",
            F.to_date(F.regexp_extract("source_file", r"export_date=([\d-]+)", 1)).alias("export_date"),
            "source_file",
        )

    # New platform: "C0000001" is customer 1 (F-07 / looked-wrong list).
    new_customer = F.when(F.col("customer_id").rlike(r"^C\d+$"), F.substring("customer_id", 2, 30).cast("bigint"))
    lines = shape(old, F.col("customer_id")).unionByName(shape(new, new_customer))

    adjusted = (F.col("channel") == "app") & F.col("export_date").between(
        R.APP_CLOCK_FIRST_EXPORT, R.APP_CLOCK_LAST_EXPORT
    )
    return (
        lines.withColumn("order_ts_adjusted", adjusted)  # F-01: app clock one hour late
        .withColumn(
            "order_ts",
            F.when(adjusted, F.col("order_ts_recorded") - F.expr("interval 1 hour")).otherwise(
                F.col("order_ts_recorded")
            ),
        )
        .withColumn("batch_month", batch_month(F.col("order_ts")))
    )


def judge_orders(lines, wholesale_ids):
    """Keep the latest export of each line (F-04); flag wholesale (F-03)."""
    w = Window.partitionBy("order_id", "line_no").orderBy(F.desc("export_date"), F.desc("source_file"))
    return (
        lines.withColumn("is_wholesale", F.col("customer_id").isin(list(wholesale_ids)))
        .withColumn("_copy", F.row_number().over(w))
        .withColumn(
            "reject_reason",
            F.when(~_in_period(F.col("order_ts")), "outside_history_period").when(
                F.col("_copy") > 1, "superseded_by_later_export"
            ),
        )
        .drop("_copy")
    )
