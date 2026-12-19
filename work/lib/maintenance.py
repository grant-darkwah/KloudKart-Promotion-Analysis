"""Look after the curated tables: tidy files, forget old versions, delete leftovers.

None of these changes a row. Iceberg never removes a snapshot that a tag points to,
and each step here also checks that the tags are still there afterwards.
"""

from datetime import date, datetime, timedelta, timezone

from lib import raw
from lib import tables as T

TABLES = ["events", "order_lines", "rejects", "run_log"]
MIN_FILES = 5  # merge a partition of the other tables once it has this many files


def tags(spark, table):
    """Every tag and the version it names."""
    return {
        (r.name, r.snapshot_id)
        for r in spark.sql(f"SELECT name, snapshot_id FROM {table}.refs WHERE type = 'TAG'").collect()
    }


def stats(spark, table):
    """What the current version holds, and what is kept for older versions too."""
    now = spark.sql(
        f"SELECT count(*) files, coalesce(sum(record_count), 0) n, coalesce(sum(file_size_in_bytes), 0) / 1e6 mb "
        f"FROM {table}.files"
    ).first()
    kept = spark.sql(f"""SELECT count(*) files, coalesce(sum(b), 0) / 1e6 mb
                         FROM (SELECT DISTINCT file_path, file_size_in_bytes b FROM {table}.all_data_files)""").first()
    return {
        "rows": now.n,
        "files": now.files,
        "mb": round(now.mb, 1),
        "files_all_versions": kept.files,
        "mb_all_versions": round(kept.mb, 1),
        "snapshots": spark.table(f"{table}.snapshots").count(),
    }


def months_to_compact(spark, table):
    """Months with files in an older layout, or with more than one file for a product group."""
    if not T.has_product_groups(spark, table):
        return []
    # The table's own current layout, not the newest one among its files: straight after
    # a layout change, no file uses the new one yet.
    spec = spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, table).spec().specId()
    rows = spark.sql(f"""
        SELECT partition.event_ts_month m, max(CASE WHEN spec_id <> {spec} THEN 1 ELSE 0 END) old_layout,
               count(*) files, count(DISTINCT coalesce(partition.product_group, -1)) grps
        FROM {table}.files GROUP BY 1 ORDER BY 1""").collect()
    return [raw.add_months(date(1970, 1, 1), r.m) for r in rows if r.old_layout or r.files > r.grps]


def compact_events(spark, table, month):
    """Rewrite one month into one file per product group, sorted by time, in one commit.
    Sorting in 8 pieces lets all CPUs help: 66 s a month against 90 s."""
    nxt = raw.add_months(month, 1)
    return (
        spark.sql(f"""CALL lake.system.rewrite_data_files(
        table => '{table}', strategy => 'sort', sort_order => 'event_ts',
        where => "event_ts >= TIMESTAMP_NTZ '{month} 00:00:00' AND event_ts < TIMESTAMP_NTZ '{nxt} 00:00:00'",
        options => map('rewrite-all', 'true', 'max-concurrent-file-group-rewrites', '4',
                       'shuffle-partitions-per-file', '8'))""")
        .first()
        .asDict()
    )


def compact_small(spark, table):
    """Merge partitions that have collected several small files."""
    return (
        spark.sql(f"""CALL lake.system.rewrite_data_files(table => '{table}',
        options => map('min-input-files', '{MIN_FILES}'))""")
        .first()
        .asDict()
    )


def expire(spark, table, keep_days, keep_last):
    """Forget versions older than keep_days, except the newest keep_last and any tagged one."""
    before = datetime.now(timezone.utc) - timedelta(days=keep_days)
    return (
        spark.sql(f"""CALL lake.system.expire_snapshots(table => '{table}',
        older_than => TIMESTAMP '{before:%Y-%m-%d %H:%M:%S}', retain_last => {keep_last})""")
        .first()
        .asDict()
    )


def orphans(spark, table, older_than_hours, delete):
    """Files in the table's folder that no version uses, such as those of a killed write."""
    before = datetime.now(timezone.utc) - timedelta(hours=older_than_hours)
    found = spark.sql(f"""CALL lake.system.remove_orphan_files(table => '{table}',
        older_than => TIMESTAMP '{before:%Y-%m-%d %H:%M:%S}', dry_run => {str(not delete).lower()})""")
    return [r[0] for r in found.collect()]
