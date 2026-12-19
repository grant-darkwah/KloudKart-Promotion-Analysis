"""Value checks: catch changes that keep the same columns and types but change
what the numbers mean, such as a price written in a different unit. Any failed
check stops the run before anything is written.
"""

from pyspark.sql import functions as F

from lib import rules as R
from lib.contract import ContractError


def _run(df, checks, what, month):
    counts = df.agg(*[F.count_if(cond).alias(name) for name, cond in checks.items()]).first().asDict()
    failed = {k: v for k, v in counts.items() if v}
    if not failed:
        return counts
    lines = []
    for name, n in failed.items():
        examples = [
            r.asDict() for r in df.where(checks[name]).select("source_file", *df.columns[:2]).limit(3).collect()
        ]
        lines.append(f"  {name}: {n:,} row(s), for example {examples}")
    raise ContractError(
        f"STOPPED: {what} for {month} failed value checks. Nothing was written.\n"
        "The raw data changed in a way this pipeline does not handle:\n" + "\n".join(lines)
    )


def check_events(events, products, month):
    """Stop if any event holds a value this pipeline does not expect."""
    e = events.join(products.select("product_id", "list_price_ghs", F.lit(True).alias("_known")), "product_id", "left")
    ratio = F.col("price_ghs") / F.col("list_price_ghs")
    lo, hi = R.EVENT_PRICE_RATIO
    return _run(
        e,
        {
            "unknown_event_type": F.col("event_type").isNull(),
            "missing_id_session_or_time": F.col("event_id").isNull()
            | F.col("session_id").isNull()
            | F.col("event_ts").isNull(),
            "unknown_product": F.col("product_id").isNotNull() & F.col("_known").isNull(),
            "product_without_price": F.col("product_id").isNotNull() & F.col("price_ghs").isNull(),
            "price_outside_list_range": (F.col("price_ghs") != 0) & ((ratio < lo) | (ratio > hi + 0.005)),
            "purchase_without_order": (F.col("event_type") == "purchase") & F.col("order_id").isNull(),
        },
        "events",
        month,
    )


def check_orders(lines, products, month):
    """Stop if any order line holds a value this pipeline does not expect."""
    o = lines.join(products.select("product_id", "list_price_ghs", F.lit(True).alias("_known")), "product_id", "left")
    gross = F.col("quantity") * F.col("unit_price_ghs")
    return _run(
        o,
        {
            "missing_key_or_time": F.col("order_id").isNull()
            | F.col("line_no").isNull()
            | F.col("order_ts_recorded").isNull(),
            "unreadable_customer_id": F.col("customer_id").isNull(),
            "unknown_product": F.col("_known").isNull(),
            "quantity_not_positive": ~F.coalesce(F.col("quantity") > 0, F.lit(False)),
            "price_not_list_price": F.col("unit_price_ghs").isNull()
            | (F.col("unit_price_ghs") != 0) & (F.abs(F.col("unit_price_ghs") / F.col("list_price_ghs") - 1) > 0.005),
            "discount_negative_or_above_gross": F.col("discount_ghs").isNull()
            | (F.col("discount_ghs") < 0)
            | (F.col("discount_ghs") > gross),
            "unknown_status": ~F.coalesce(F.col("status").isin(*R.ORDER_STATUSES), F.lit(False)),
            "unknown_channel": ~F.coalesce(F.col("channel").isin(*R.ORDER_CHANNELS), F.lit(False)),
        },
        "orders",
        month,
    )


def check_not_fewer(spark, ns, counts, month, next_month):
    """Stop if a rebuilt month would hold fewer rows than the month it replaces."""
    lines = []
    for table, source, ts in (("events", "events", "event_ts"), ("order_lines", "orders", "order_ts")):
        stored = (
            spark.table(f"lake.{ns}.{table}")
            .where(f"{ts} >= timestamp_ntz'{month} 00:00:00' AND {ts} < timestamp_ntz'{next_month} 00:00:00'")
            .count()
        )
        new = counts[source].get("curated", 0)
        if new < stored:
            lines.append(f"  {table}: {new:,} rows now, {stored:,} stored, {stored - new:,} fewer")
    if lines:
        raise ContractError(
            f"STOPPED: {month:%Y-%m} would lose rows. Nothing was written for this month.\n"
            + "\n".join(lines)
            + "\nA raw file is probably missing. If fewer rows is right, see 'Missing data' in runbooks/recovery.md."
        )
