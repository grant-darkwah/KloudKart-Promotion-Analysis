"""Build one month of the curated history: read -> clean -> check -> replace."""

import os
from pathlib import Path

from pyspark import StorageLevel
from pyspark.sql import functions as F

from lib import checks, clean, corrections, raw
from lib import rules as R
from lib import schemas as S
from lib import tables as T


def configure(spark):
    """Spark settings for month-sized work. Whole-history queries need other values,
    so these are not in session.py. Measurements are in runtime_report.md."""
    # 32 pieces per shuffle, not Spark's 200: a month is too small for 200.
    spark.conf.set("spark.sql.shuffle.partitions", os.environ.get("KK_SHUFFLE_PARTITIONS", "32"))
    # List files here rather than with one Spark task per file (95 s for July 2025).
    spark.conf.set("spark.sql.sources.parallelPartitionDiscovery.threshold", "100000")
    # Compressing the cached month took 37 s; leaving it uncompressed takes 6 s.
    spark.conf.set("spark.sql.inMemoryColumnarStorage.compressed", "false")


def read_and_clean(spark, ev_paths, od_paths, month, wholesale, fixes):
    """Every raw row of the month in one shape, with a reject_reason where it is not kept."""
    in_month = F.col("batch_month") == F.lit(month)
    old = [p for p in ev_paths if "/year=" in p]
    new = [p for p in ev_paths if "/ingest_date=" in p]
    events = clean.judge_events(
        clean.unify_events(
            raw.read_files(spark, S.CLICKSTREAM_OLD, old), raw.read_files(spark, S.CLICKSTREAM_NEW, new)
        ).where(in_month)
    )
    old = [p for p in od_paths if Path(p).parent.name.split("=")[1] < S.ORDERS_NEW_FROM]
    new = [p for p in od_paths if Path(p).parent.name.split("=")[1] >= S.ORDERS_NEW_FROM]
    lines = clean.judge_orders(
        clean.unify_orders(raw.read_files(spark, S.ORDERS_OLD, old), raw.read_files(spark, S.ORDERS_NEW, new)).where(
            in_month
        ),
        wholesale,
    )
    lines = corrections.apply_to(lines, fixes)  # F-05: in the same commit as the month
    return events, lines


def count_by_reason(events, lines):
    """Rows per source that are curated, or rejected for each reason."""
    counts = {}
    for name, df in (("events", events), ("orders", lines)):
        counts[name] = {
            r.reason or "curated": r.n
            for r in df.groupBy(F.col("reject_reason").alias("reason")).agg(F.count("*").alias("n")).collect()
        }
    return counts


def rejected_rows(events, lines):
    """The rows that were not kept, each with its reason and the whole row as JSON."""

    def rejects_of(df, source, key, ts):
        payload = [c for c in df.columns if c not in ("reject_reason", "batch_month")]
        return df.where("reject_reason IS NOT NULL").select(
            F.lit(source).alias("source"),
            "reject_reason",
            "batch_month",
            key.alias("row_key"),
            F.col(ts).alias("row_ts"),
            "source_file",
            F.to_json(F.struct(*payload)).alias("raw_record"),
        )

    return rejects_of(events, "events", F.col("event_id"), "event_ts").unionByName(
        rejects_of(lines, "orders", F.concat_ws(":", "order_id", "line_no"), "order_ts")
    )


def write(spark, ns, events, lines, month, run_id):
    """Replace the month in each table, one commit per table."""
    nxt = raw.add_months(month, 1)
    ev_cols = [c.name for c in spark.table(f"lake.{ns}.events").schema]
    od_cols = [c.name for c in spark.table(f"lake.{ns}.order_lines").schema]

    snapshots = {}
    for table, df in (
        (f"lake.{ns}.events", events.where("reject_reason IS NULL").select(*ev_cols)),
        (f"lake.{ns}.order_lines", lines.where("reject_reason IS NULL").select(*od_cols)),
        (f"lake.{ns}.rejects", rejected_rows(events, lines)),
    ):
        T.replace_month(df, table, month, nxt, run_id)
        snapshots[table.split(".")[-1]] = T.current_snapshot(spark, table)
    return snapshots


def build_month(spark, ns, files, month, products, wholesale, fixes, run_id, accept_less=False):
    """Read, clean, check and replace one month. Returns the row counts and details for the log."""
    ev_paths, od_paths = (
        raw.files_for_month(files, s, month, R.FIRST_MONTH, R.LAST_MONTH) for s in ("events", "orders")
    )
    events, lines = read_and_clean(spark, ev_paths, od_paths, month, wholesale, fixes)
    events = events.persist(StorageLevel.MEMORY_AND_DISK)
    lines = lines.persist(StorageLevel.MEMORY_AND_DISK)
    try:
        checks.check_events(events, products, month)
        checks.check_orders(lines, products, month)
        counts = count_by_reason(events, lines)
        if not accept_less:
            checks.check_not_fewer(spark, ns, counts, month, raw.add_months(month, 1))
        snapshots = write(spark, ns, events, lines, month, run_id)
    finally:
        events.unpersist()
        lines.unpersist()
    read = sum(sum(c.values()) for c in counts.values())
    curated = sum(c.get("curated", 0) for c in counts.values())
    return (
        read,
        curated,
        read - curated,
        {"counts": counts, "snapshots": snapshots, "files_read": {"events": len(ev_paths), "orders": len(od_paths)}},
    )


def reconcile_all(spark, ns, files):
    """Every raw row, counted from the file footers, is now curated or rejected exactly once."""
    raw_rows = {s: sum(f.rows for f in files if f.source == s) for s in ("events", "orders")}
    got = {"events": spark.table(f"lake.{ns}.events").count(), "orders": spark.table(f"lake.{ns}.order_lines").count()}
    rej = {r.source: r.n for r in spark.sql(f"SELECT source, count(*) n FROM lake.{ns}.rejects GROUP BY 1").collect()}
    return {
        s: {
            "raw": raw_rows[s],
            "curated": got[s],
            "rejected": rej.get(s, 0),
            "difference": raw_rows[s] - got[s] - rej.get(s, 0),
        }
        for s in raw_rows
    }
