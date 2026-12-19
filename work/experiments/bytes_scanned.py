"""How many bytes does each question have to read in each file layout? Read-only.

    spark-submit /home/jovyan/work/experiments/bytes_scanned.py

Spark's own "input size" stays near zero for Iceberg tables, so this is worked out from what
Iceberg records for every data file: its lowest and highest time and product, and the
compressed size of each column. A question reads the columns it names, in every file whose
range could hold its rows. The number of files found this way must equal the number the
query plans opened (layout_scan*.csv, partition_change.csv); a mismatch is an error.
"""

import csv
import json
import sys

sys.path.insert(0, "/home/jovyan/work")
from lib.session import get_spark  # noqa: E402

OUT = "/home/jovyan/work/experiments/results"
spark = get_spark("bytes-scanned")
spark.conf.set("spark.sql.shuffle.partitions", "4")
REAL, TUNE, TEST = "lake.kloudkart.events", "lake.kloudkart_tune.events", "lake.layout_test"
old_tune = f"VERSION AS OF {json.load(open(OUT + '/partition_change_before.json'))['snapshot']}"
# The real table as it was before maintenance: 28 files, May 2026 in one file.
old_real = "VERSION AS OF " + str(
    spark.sql(f"""SELECT snapshot_id FROM {REAL}.snapshots
    WHERE summary['total-data-files'] = '28' ORDER BY committed_at DESC LIMIT 1""").first()[0]
)

three, two = ("event_ts", "product_id", "event_type"), ("event_ts", "product_id")
MAY, WEEK = ("2026-05-01", "2026-06-01"), ("2026-05-11", "2026-05-18")
HOURS, DAYS90 = ("2026-05-14 12:00:00", "2026-05-14 15:00:00"), ("2026-03-03", "2026-06-01")
GROCERIES = (10913, 11200)
plain = {
    "one_file": (REAL, old_real),
    "four_files": (TUNE, old_tune),
    **{
        n: (f"{TEST}.{n}", "")
        for n in ("four_snappy", "four_gzip", "200_small_files", "four_by_time", "daily_partitions")
    },
}
grouped = {
    "four_files": (TUNE, old_tune),
    **{n: (f"{TEST}.{n}", "") for n in ("daily_partitions", "daily_by_product", "month_and_product_group")},
}
change = {"old": (TUNE, old_tune), "new": (TUNE, "")}
# file with the counts to agree with -> question -> layouts, time window, products, columns
questions = [
    ("layout_scan.csv", "3 hours", plain, HOURS, None, three),
    ("layout_scan.csv", "7 days", plain, WEEK, None, two),
    ("layout_scan.csv", "whole month", plain, MAY, None, two),
    ("layout_scan_category.csv", "month by day, one category", grouped, MAY, GROCERIES, three),
    ("layout_scan_category.csv", "7 days by day, one category", grouped, WEEK, GROCERIES, three),
    ("layout_scan_category.csv", "month by day, every category", grouped, MAY, None, three),
    ("partition_change.csv", "one category, by product ids", change, DAYS90, GROCERIES, three),
    ("partition_change.csv", "every category", change, DAYS90, (0, 10**9), three),
]
wanted = {}
for name in {q[0] for q in questions}:
    for r in csv.reader(open(f"{OUT}/{name}")):
        wanted[(name, r[0], r[1])] = r[2]

rows, bad = [], 0
for source, question, layouts, (a, b), products, columns in questions:
    for layout, (table, version) in layouts.items():
        m = "readable_metrics"
        where = f"{m}.event_ts.upper_bound >= timestamp_ntz'{a}' AND {m}.event_ts.lower_bound < timestamp_ntz'{b}'"
        if products:
            where += f" AND {m}.product_id.upper_bound >= {products[0]} AND {m}.product_id.lower_bound <= {products[1]}"
        size = " + ".join(f"{m}.{c}.column_size" for c in columns)
        r = spark.sql(f"""SELECT count(*) n, sum({size}) / 1e6 AS needed, sum(file_size_in_bytes) / 1e6 AS whole
                          FROM {table}.files {version} WHERE {where}""").first()
        agrees = str(r.n) == wanted[(source, question, layout)]
        bad += not agrees
        rows.append([question, layout, r.n, round(r.needed, 1), round(r.whole, 1)])
        print(
            *rows[-1],
            "" if agrees else f"MISMATCH: plan opened {wanted[(source, question, layout)]}",
            sep=" | ",
            flush=True,
        )
if bad:
    sys.exit(f"{bad} file counts differ from the query plans; nothing saved")
with open(f"{OUT}/bytes_scanned.csv", "w", newline="") as f:
    csv.writer(f, lineterminator="\n").writerows(
        [["query", "layout", "files_opened", "mb_of_columns_needed", "mb_of_files_opened"], *rows]
    )
print("all file counts agree with the query plans")
