"""How do file count, compression, order and partition size change query speed? Reads the curated tables only.

    spark-submit /home/jovyan/work/experiments/layout_test.py write   once: copy May 2026 events in five other
    layouts to lake.layout_test
    spark-submit /home/jovyan/work/experiments/layout_test.py month   time queries on May 2026 in seven layouts
    spark-submit /home/jovyan/work/experiments/layout_test.py scan    files opened and rows read by the same queries
    spark-submit /home/jovyan/work/experiments/layout_test.py write_products, then category    the same for questions
    about one category
    spark-submit /home/jovyan/work/experiments/layout_test.py write_products groups_small_blocks, then sorted    does
    sorting by time still help inside product groups?
    spark-submit /home/jovyan/work/experiments/layout_test.py full    time queries on the 24-month tables: one or
    four files a month

The real table holds May as one file and lake.kloudkart_tune holds the same rows as
four, so those two need no copy. Each query runs once as a warm-up, then in 3 timed
rounds; the layouts take turns and the order flips each round. Results:
experiments/results/layout_<part>.csv.
"""

import csv
import json
import statistics as st
import sys
import time
import urllib.request

sys.path.insert(0, "/home/jovyan/work")
from pyspark.sql import functions as F  # noqa: E402

from lib.session import get_spark  # noqa: E402

part, ROUNDS = sys.argv[1], 3
spark = get_spark(f"layout-{part}")
spark.conf.set("spark.sql.shuffle.partitions", "16")
sc = spark.sparkContext
REAL, TUNE, TEST = "lake.kloudkart.events", "lake.kloudkart_tune.events", "lake.layout_test"
window = lambda a, b: f"event_ts >= timestamp_ntz'{a}' AND event_ts < timestamp_ntz'{b}'"  # noqa: E731
MAY = window("2026-05-01", "2026-06-01")
HASH = "SELECT count(*), sum(cast(xxhash64(*) AS decimal(38,0))) FROM "
# Each category is one unbroken range of product ids, so product_id can stand in for it.
GROCERIES = "product_id BETWEEN 10913 AND 11200"
BY_PRODUCT = ["daily_by_product", "month_and_product_group"]
WRITTEN = ["four_snappy", "four_gzip", "200_small_files", "four_by_time", "daily_partitions"]


def write(names):
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {TEST}")
    src = spark.table(TUNE).where(MAY)
    by_time = lambda n: src.repartitionByRange(n, "event_ts").sortWithinPartitions("event_ts")  # noqa: E731
    how = {
        "four_snappy": (src.coalesce(4), None, "snappy"),
        "four_gzip": (src.coalesce(4), None, "gzip"),
        "200_small_files": (src.repartition(200), None, "zstd"),
        "four_by_time": (by_time(4), None, "zstd"),
        "daily_partitions": (by_time(31), F.days("event_ts"), "zstd"),
        # exact days per task, so one file a day
        "daily_by_product": (
            src.repartition(16, F.to_date("event_ts")).sortWithinPartitions(F.to_date("event_ts"), "product_id"),
            F.days("event_ts"),
            "zstd",
        ),
        # product ids in groups of 100: about 13 files a month
        "month_and_product_group": (
            src.withColumn("_g", F.expr("product_id div 100"))
            .repartition(16, "_g")
            .sortWithinPartitions("_g", "event_ts")
            .drop("_g"),
            "truncate(100, product_id)",
            "zstd",
        ),
    }
    # the same files, cut into 2 MB blocks inside, so a reader can skip blocks outside its hours
    how["groups_small_blocks"] = how["month_and_product_group"]
    want = tuple(spark.sql(f"{HASH} {REAL} WHERE {MAY}").first())
    for name in names:
        df, by, codec = how[name]
        w = (
            df.writeTo(f"{TEST}.{name}")
            .using("iceberg")
            .tableProperty("write.parquet.compression-codec", codec)
            .tableProperty("write.distribution-mode", "none")
            .tableProperty("write.spark.fanout.enabled", "true")
        )
        t0 = time.time()
        if isinstance(by, str):  # the DataFrame writer does not know truncate(), SQL does
            columns = ", ".join(f"{c} {k}" for c, k in src.dtypes)
            block = 2 << 20 if name == "groups_small_blocks" else 128 << 20
            spark.sql(f"""CREATE OR REPLACE TABLE {TEST}.{name} ({columns}) USING iceberg
                          PARTITIONED BY ({by}) TBLPROPERTIES ('write.parquet.compression-codec' = '{codec}',
                          'write.parquet.row-group-size-bytes' = '{block}',
                          'write.distribution-mode' = 'none', 'write.spark.fanout.enabled' = 'true')""")
            df.writeTo(f"{TEST}.{name}").append()
        else:
            (w.partitionedBy(by) if by is not None else w).createOrReplace()
        took = time.time() - t0
        same = tuple(spark.sql(f"{HASH} {TEST}.{name}").first()) == want
        print(f"{name}: written in {took:.0f}s, rows {'SAME' if same else 'DIFFERENT'}", flush=True)


def run(sql, group):
    sc.setJobGroup(group, group)
    t0 = time.time()
    spark.sql(sql).write.format("noop").mode("overwrite").save()
    return time.time() - t0


def scan(tables, queries):
    """Files opened and rows read, from each query plan's own counters."""
    port = sc.uiWebUrl.rsplit(":", 1)[1]
    api = f"http://localhost:{port}/api/v1/applications/{sc.applicationId}/sql?details=true&length=1000"
    with open(
        f"/home/jovyan/work/experiments/results/layout_scan{'_' + part if part in ('category', 'sorted') else ''}.csv",
        "w",
        newline="",
    ) as f:
        out = csv.writer(f, lineterminator="\n")
        out.writerow(["query", "layout", "files_opened", "rows_read"])
        for q, sql in queries.items():
            for n, t in tables.items():
                run(sql.format(t=t), "scan")
                time.sleep(2)
                last = max(json.load(urllib.request.urlopen(api)), key=lambda e: int(e["id"]))
                got = {m["name"]: m["value"] for x in last["nodes"] if "Scan" in x["nodeName"] for m in x["metrics"]}
                if n == list(tables)[0] and q == list(queries)[0]:
                    print(got, flush=True)
                row = [
                    q,
                    n,
                    got.get("number of scanned data files", got.get("number of result data files")),
                    got.get("number of output rows"),
                ]
                out.writerow(row)
                print(*row, sep=" | ", flush=True)


def measure(tables, queries, month=None):
    size = "SELECT count(*) n, sum(file_size_in_bytes)/1e6 mb, sum(record_count) r FROM {t}.files"
    info = {
        n: spark.sql(
            size.format(t=t) + (f" WHERE partition.event_ts_month = {month}" if month and TEST not in t else "")
        ).first()
        for n, t in tables.items()
    }
    for n, i in info.items():
        print(f"{n}: {i.n} files, {i.mb:.0f} MB, {i.r:,} rows", flush=True)
    with open(f"/home/jovyan/work/experiments/results/layout_{part}.csv", "w", newline="") as f:
        out = csv.writer(f, lineterminator="\n")
        out.writerow(["query", "layout", "files", "size_mb", "median_s", "min_s", "max_s"])
        for q, sql in queries.items():
            times = {n: [] for n in tables}
            for t in tables.values():
                run(sql.format(t=t), "warm-up")
            for i in range(ROUNDS):
                for n in list(tables)[:: 1 if i % 2 == 0 else -1]:
                    times[n].append(run(sql.format(t=tables[n]), "timed"))
            for n, ts in times.items():
                row = [q, n, info[n].n, round(info[n].mb), *(round(x, 2) for x in (st.median(ts), min(ts), max(ts)))]
                out.writerow(row)
                print(*row, sep=" | ", flush=True)


by_product = "SELECT to_date(event_ts), product_id, count(*) FROM {t} WHERE %s GROUP BY 1, 2"
three_hours = "SELECT product_id, event_type, count(*) FROM {t} WHERE %s GROUP BY 1, 2"
if part == "write":
    write(WRITTEN)
elif part == "write_products":
    write(sys.argv[2:] or BY_PRODUCT)
elif part == "category":
    tables = {
        "four_files": TUNE,
        "daily_partitions": f"{TEST}.daily_partitions",
        **{n: f"{TEST}.{n}" for n in BY_PRODUCT},
    }
    daily = "SELECT to_date(event_ts), event_type, count(*) FROM {t} WHERE %s GROUP BY 1, 2"
    queries = {
        "month by day, one category": daily % f"{MAY} AND {GROCERIES}",
        "7 days by day, one category": daily % f"{window('2026-05-11', '2026-05-18')} AND {GROCERIES}",
        "month by day, every category": daily % MAY,
    }
    scan(tables, queries)
    measure(tables, queries, month=(2026 - 1970) * 12 + 4)
elif part == "sorted":
    tables = {
        "four_by_time": f"{TEST}.four_by_time",
        "groups_unsorted": TUNE,
        "groups_sorted": f"{TEST}.month_and_product_group",
        "groups_small_blocks": f"{TEST}.groups_small_blocks",
    }
    queries = {
        "3 hours": three_hours % window("2026-05-14 12:00", "2026-05-14 15:00"),
        "3 hours, one category": three_hours % f"{window('2026-05-14 12:00', '2026-05-14 15:00')} AND {GROCERIES}",
        "month, one category": three_hours % f"{MAY} AND {GROCERIES}",
    }
    scan(tables, queries)
    measure(tables, queries, month=(2026 - 1970) * 12 + 4)
elif part in ("month", "scan"):
    tables = {"one_file": REAL, "four_files": TUNE, **{n: f"{TEST}.{n}" for n in WRITTEN}}
    queries = {
        "3 hours": three_hours % window("2026-05-14 12:00", "2026-05-14 15:00"),
        "7 days": by_product % window("2026-05-11", "2026-05-18"),
        "whole month": by_product % MAY,
    }
    if part == "scan":
        scan(tables, queries)
    else:
        measure(tables, queries, month=(2026 - 1970) * 12 + 4)
else:
    measure(
        {"one_file_a_month": REAL, "four_files_a_month": TUNE},
        {
            "3 hours": three_hours % window("2025-09-12 12:00", "2025-09-12 15:00"),
            "90 days": by_product % window("2025-08-01", "2025-10-30"),
        },
    )
spark.stop()
