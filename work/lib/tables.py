"""The curated Iceberg tables: what they hold, and the only ways we write them.

Each month is replaced in ONE commit per table: Iceberg writes the new files
first, then switches the table to them in a single step. A job killed part-way
leaves the table exactly as it was, and readers never see a half-written month.
"""

import json
from datetime import datetime, timezone

from pyspark.sql import functions as F

from lib import rules as R

TABLES = {
    "events": """
        event_id       STRING    COMMENT 'Storefront event id. Unique after cleaning',
        session_id     STRING,
        customer_id    BIGINT    COMMENT 'NULL for shoppers who were not logged in',
        product_id     INT,
        event_type     STRING    COMMENT 'view, add_to_cart, search, wishlist, purchase (new platform names on both platforms)',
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
        source_file       STRING""",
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


def create_tables(spark, ns):
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS lake.{ns}")
    for name, columns in TABLES.items():
        spark.sql(f"""CREATE TABLE IF NOT EXISTS lake.{ns}.{name} ({columns})
                      USING iceberg PARTITIONED BY ({PARTITIONS[name]})
                      TBLPROPERTIES ('format-version' = '2')""")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS lake.{ns}.wholesale_customers (
                    customer_id BIGINT, reason STRING, added_on DATE) USING iceberg""")
    spark.createDataFrame(R.WHOLESALE_CUSTOMERS, "customer_id bigint, reason string, added_on string") \
        .withColumn("added_on", F.to_date("added_on")).createOrReplaceTempView("_wholesale_seed")
    spark.sql(f"""MERGE INTO lake.{ns}.wholesale_customers t USING _wholesale_seed s
                  ON t.customer_id = s.customer_id WHEN NOT MATCHED THEN INSERT *""")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS lake.{ns}.run_log (
                    run_id STRING, job STRING, step STRING, at TIMESTAMP, month DATE,
                    rows_read BIGINT, rows_curated BIGINT, rows_rejected BIGINT,
                    details STRING, message STRING) USING iceberg""")


def replace_month(df, table, month, next_month, run_id):
    """Replace one month of `table` with `df`, in a single commit."""
    name = table.split(".")[-1]
    if name == "rejects":
        condition = F.col("batch_month") == F.lit(month)
    else:
        col = F.col(MONTH_COLUMN[name])
        condition = (col >= F.lit(month).cast("timestamp_ntz")) & (col < F.lit(next_month).cast("timestamp_ntz"))
    df.writeTo(table).option("snapshot-property.run-id", run_id).overwrite(condition)


def current_snapshot(spark, table):
    row = spark.sql(f"SELECT snapshot_id FROM {table}.snapshots ORDER BY committed_at DESC LIMIT 1").first()
    return row.snapshot_id if row else None


def log(spark, ns, run_id, job, step, month=None, read=None, curated=None, rejected=None, details=None, message=None):
    row = [(run_id, job, step, datetime.now(timezone.utc), month, read, curated, rejected,
            json.dumps(details) if details else None, message)]
    spark.createDataFrame(row, spark.table(f"lake.{ns}.run_log").schema).writeTo(f"lake.{ns}.run_log").append()
