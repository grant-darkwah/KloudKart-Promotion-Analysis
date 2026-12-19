"""The curated Iceberg tables: what they hold, and the only ways we write them.

Each month is replaced in ONE commit per table: Iceberg writes the new files
first, then switches the table to them in a single step. A job killed part-way
leaves the table exactly as it was, and readers never see a half-written month.
"""

import json
import os
from datetime import datetime, timezone

from pyspark.sql import functions as F

from lib import rules as R

TABLES = {
    "events": """
        event_id       STRING    COMMENT 'Storefront event id. Unique after cleaning',
        session_id     STRING,
        customer_id    BIGINT    COMMENT 'NULL for shoppers who were not logged in',
        product_id     INT,
        event_type     STRING
            COMMENT 'view, add_to_cart, search, wishlist, purchase (new platform names on both platforms)',
        event_ts       TIMESTAMP_NTZ COMMENT 'When it happened, Ghana time (= UTC)',
        price_ghs      DECIMAL(12,2) COMMENT 'Price shown or paid, in cedis, on both platforms',
        device         STRING,
        city           STRING,
        referrer       STRING,
        order_id       STRING    COMMENT 'Set on purchase events only',
        app_version    STRING    COMMENT 'New platform only',
        platform       STRING    COMMENT 'old (to 12 Jul 2025) or new (from 13 Jul 2025)',
        raw_event_type STRING    COMMENT 'Event name as the platform wrote it',
        source_file    STRING    COMMENT 'Raw export file this row came from'""",
    "order_lines": """
        order_id          STRING,
        line_no           INT,
        customer_id       BIGINT,
        product_id        INT,
        quantity          INT,
        unit_price_ghs    DECIMAL(12,2) COMMENT 'Catalogue price per item. 0 for a free gift',
        discount_ghs      DECIMAL(12,2) COMMENT 'Discount on the whole line',
        promo_code        STRING,
        order_ts          TIMESTAMP_NTZ COMMENT 'When the order was placed, Ghana time. Corrected for the app clock',
        order_ts_recorded TIMESTAMP_NTZ COMMENT 'Time as the order system recorded it',
        order_ts_adjusted BOOLEAN   COMMENT 'TRUE where order_ts was moved back one hour (app, Mar 2025 to Apr 2026)',
        channel           STRING,
        city              STRING,
        status            STRING    COMMENT 'delivered, pending, cancelled, returned, as of the export kept',
        is_wholesale      BOOLEAN   COMMENT 'Customer is on the reviewed wholesale list',
        raw_customer_id   STRING    COMMENT 'Customer id as the platform wrote it',
        export_date       DATE      COMMENT 'Export this line was taken from (the latest one holding it)',
        exported_at       TIMESTAMP_NTZ,
        source_file       STRING,
        correction_reason STRING    COMMENT 'Why Finance corrected the discount. NULL = never corrected'""",
    "rejects": """
        source        STRING    COMMENT 'events or orders',
        reject_reason STRING,
        batch_month   DATE      COMMENT 'Month whose run judged this row',
        row_key       STRING    COMMENT 'event_id, or order_id:line_no',
        row_ts        TIMESTAMP_NTZ,
        source_file   STRING,
        raw_record    STRING    COMMENT 'The whole row as read, in JSON'""",
}
PARTITIONS = {"events": "months(event_ts)", "order_lines": "months(order_ts)", "rejects": "batch_month"}
MONTH_COLUMN = {"events": "event_ts", "order_lines": "order_ts"}

# Tasks (and so files) per month. Iceberg's default sends a whole month to one
# task while the other CPUs wait. KK_EVEN_WRITE=0 restores that, for timing only
# (experiments/tune_month.sh; results in runtime_report.md).
WRITE_TASKS = {"events": 4, "order_lines": 1, "rejects": 1}
PRODUCT_GROUP = 100


def create_tables(spark, ns):
    """Create any curated table that does not exist yet."""
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS lake.{ns}")
    new_events = not spark.catalog.tableExists(f"lake.{ns}.events")
    for name, columns in TABLES.items():
        spark.sql(f"""CREATE TABLE IF NOT EXISTS lake.{ns}.{name} ({columns})
                      USING iceberg PARTITIONED BY ({PARTITIONS[name]})
                      TBLPROPERTIES ('format-version' = '2')""")
    if new_events:  # a table that already exists is changed only by jobs/group_events_by_product.py
        group_events_by_product(spark, ns)
    spark.sql(f"""CREATE TABLE IF NOT EXISTS lake.{ns}.wholesale_customers (
                    customer_id BIGINT, reason STRING, added_on DATE) USING iceberg""")
    spark.createDataFrame(R.WHOLESALE_CUSTOMERS, "customer_id bigint, reason string, added_on string").withColumn(
        "added_on", F.to_date("added_on")
    ).createOrReplaceTempView("_wholesale_seed")
    spark.sql(f"""MERGE INTO lake.{ns}.wholesale_customers t USING _wholesale_seed s
                  ON t.customer_id = s.customer_id WHEN NOT MATCHED THEN INSERT *""")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS lake.{ns}.run_log (
                    run_id STRING, job STRING, step STRING, at TIMESTAMP, month DATE,
                    rows_read BIGINT, rows_curated BIGINT, rows_rejected BIGINT,
                    details STRING, message STRING) USING iceberg""")


def add_correction_reason(spark, ns):
    """Add order_lines.correction_reason to a table made before it existed. Changes the
    table's description only: no data file is rewritten, and old rows read as NULL."""
    table = f"lake.{ns}.order_lines"
    if "correction_reason" in spark.table(table).columns:
        return False
    spark.sql(f"""ALTER TABLE {table} ADD COLUMN correction_reason STRING
                  COMMENT 'Why Finance corrected the discount. NULL = never corrected'""")
    return True


def group_events_by_product(spark, ns):
    """From now on, file events by month AND by blocks of 100 product ids (each category is
    its own range of ids). Changes the table's description only: files already written stay
    as they are, and each month moves to the new layout when it is next rebuilt."""
    if has_product_groups(spark, f"lake.{ns}.events"):
        return False
    spark.sql(
        f"ALTER TABLE lake.{ns}.events ADD PARTITION FIELD truncate({PRODUCT_GROUP}, product_id) AS product_group"
    )
    return True


def has_product_groups(spark, table):
    """Is this events table already grouped by product?"""
    return "product_group" in spark.table(f"{table}.files").schema["partition"].dataType.names


def replace_month(df, table, month, next_month, run_id):
    """Replace one month of `table` with `df`, in a single commit."""
    name = table.split(".")[-1]
    if name == "rejects":
        condition = F.col("batch_month") == F.lit(month)
    else:
        col = F.col(MONTH_COLUMN[name])
        condition = (col >= F.lit(month).cast("timestamp_ntz")) & (col < F.lit(next_month).cast("timestamp_ntz"))
    writer = df.writeTo(table)
    if os.environ.get("KK_EVEN_WRITE", "1") == "1":
        if name == "events" and has_product_groups(df.sparkSession, table):
            # One task per product group, so one file per group instead of one per group per task.
            df = df.repartition(16, F.expr(f"product_id div {PRODUCT_GROUP}"))
        else:
            # No shuffle before the write: the rows are one month and already evenly spread.
            df = df.coalesce(WRITE_TASKS[name])
        writer = df.writeTo(table).option("distribution-mode", "none").option("fanout-enabled", "true")
    writer.option("snapshot-property.run-id", run_id).overwrite(condition)


def current_snapshot(spark, table):
    """The ID of the version readers see."""
    # The version in use, which after a rollback is not the newest one.
    row = spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name = 'main'").first()
    return row.snapshot_id if row else None


def log(spark, ns, run_id, job, step, month=None, read=None, curated=None, rejected=None, details=None, message=None):
    """Add one row to run_log."""
    row = [
        (
            run_id,
            job,
            step,
            datetime.now(timezone.utc),
            month,
            read,
            curated,
            rejected,
            json.dumps(details) if details else None,
            message,
        )
    ]
    spark.createDataFrame(row, spark.table(f"lake.{ns}.run_log").schema).writeTo(f"lake.{ns}.run_log").append()
