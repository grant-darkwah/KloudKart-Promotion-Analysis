"""Read the raw exports. Each platform's files use that platform's own schema."""

import os
from datetime import date, datetime, time, timedelta
from pathlib import Path

from pyspark.sql import functions as F

from lib import schemas as S


def read_orders(spark, root):
    """Every raw order line from both platforms, plus the export date it came from."""
    folders = sorted(p for p in Path(root, "orders").iterdir() if p.is_dir())
    old = [str(p) for p in folders if p.name.split("=")[1] < S.ORDERS_NEW_FROM]
    new = [str(p) for p in folders if p.name.split("=")[1] >= S.ORDERS_NEW_FROM]

    def read(schema, paths):
        return (
            spark.read.schema(schema)
            .parquet(*paths)
            .withColumn("export", F.regexp_extract(F.input_file_name(), r"export_date=([\d-]+)", 1))
            .withColumn("customer_raw", F.col("customer_id").cast("string"))
            .drop("customer_id")
        )

    return read(S.ORDERS_OLD, old).unionByName(read(S.ORDERS_NEW, new))


def read_promotions(spark, root):
    """Marketing's promotion calendar."""
    return (
        spark.read.schema(S.PROMOTIONS)
        .option("header", True)
        .option("mode", "FAILFAST")
        .option("timestampNTZFormat", "yyyy-MM-dd HH:mm")
        .csv(str(Path(root, "reference", "promotions.csv")))
    )


def read_corrections(spark, root):
    """Finance's correction list, as text (see schemas.CORRECTIONS)."""
    return (
        spark.read.schema(S.CORRECTIONS)
        .option("header", True)
        .option("mode", "FAILFAST")
        .csv(str(Path(root, "corrections", "finance_corrections.csv")))
    )


def read_events(spark, root):
    """Every raw event from both platforms in one shape.

    event_ts is plain UTC (Ghana is on UTC all year). Prices keep their own
    columns, because they are in different units. The session must run in UTC.
    """
    clicks = Path(root, "clickstream")

    def read(schema, pattern, platform):
        return (
            spark.read.schema(schema)
            .parquet(*map(str, sorted(clicks.glob(pattern))))
            .withColumn("event_ts", F.col("event_ts").cast("timestamp_ntz"))
            .withColumn("platform", F.lit(platform))
            .withColumn("folder", F.regexp_extract(F.input_file_name(), r"clickstream/(.+)/[^/]+$", 1))
        )

    return read(S.CLICKSTREAM_OLD, "year=*/month=*", "old").unionByName(
        read(S.CLICKSTREAM_NEW, "ingest_date=*", "new"), allowMissingColumns=True
    )


def read_products(spark, root):
    """The product catalogue."""
    return spark.read.schema(S.PRODUCTS).parquet(str(Path(root, "reference", "products.parquet")))


# --- Month-scoped reading for the pipeline ---------------------------------


def add_months(d, n):
    """The first day of the month `n` months after `d`."""
    y, m = divmod(d.month - 1 + n, 12)
    return d.replace(year=d.year + y, month=m + 1, day=1)


def files_for_month(files, source, month, first_month, last_month):
    """The raw files that can hold rows for `month`.

    Events arrive late: up to 7 days into a later new-platform folder, and into
    the next monthly folder on the old platform. The first and last months also
    take every earlier or later file, so rows outside the history period are
    read once and rejected rather than never seen. Order exports are chosen by the
    first and last order time inside each file, so a month exported again later is found.
    A reconciliation against every file's row count checks these rules.
    """
    if source == "orders":
        exports = [f for f in files if f.source == "orders"]
        if os.environ.get("KK_ALL_EXPORTS") == "1" or month in (first_month, last_month):
            return [f.path for f in exports]
        lo, hi = datetime.combine(month, time()), datetime.combine(add_months(month, 1), time())
        hour = timedelta(hours=1)  # app orders may move back one hour (F-01)
        return [f.path for f in exports if f.first_ts is None or (f.first_ts - hour < hi and f.last_ts >= lo)]
    start, end = month, add_months(month, 1)
    lo = date.min if month == first_month else None
    hi = date.max if month == last_month else None
    chosen = []
    for f in files:
        if f.source != "events":
            continue
        if f.platform == "new":
            low, high = start - timedelta(days=1), end + timedelta(days=8)
        else:  # monthly folder: holds its own month and the end of the previous one
            low, high = add_months(start, -1), add_months(end, 1)
        if (lo or low) <= f.folder_date < (hi or high):
            chosen.append(f.path)
    return chosen


def read_files(spark, schema, paths):
    """The given files with one explicit schema, and each row's file in `source_file`."""
    if not paths:
        return spark.createDataFrame([], schema).withColumn("source_file", F.lit(None).cast("string"))
    return (
        spark.read.schema(schema)
        .parquet(*paths)
        .withColumn("_path", F.input_file_name())
        # From "clickstream/" or "orders/" onwards. Not a regular expression: that took 20 s a month.
        .withColumn(
            "source_file",
            F.expr("substring(_path, greatest(instr(_path, '/clickstream/'), instr(_path, '/orders/')) + 1)"),
        )
        .drop("_path")
    )
