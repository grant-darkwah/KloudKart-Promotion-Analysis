"""Four ways to share a month of events between tasks when writing it by product group.

    spark-submit /home/jovyan/work/experiments/uneven_write.py

Reads March 2026 from a test copy, keeps it in memory as the monthly job does, and writes it
to scratch tables in lake.layout_test. Each way runs once per round; the order flips.
"""

import csv
import statistics as st
import sys
import time

sys.path.insert(0, "/home/jovyan/work")
from pyspark import StorageLevel  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from lib import month as M  # noqa: E402
from lib.session import get_spark  # noqa: E402

ROUNDS = 3
spark = get_spark("uneven-write")
M.configure(spark)
src = (
    spark.table("lake.kloudkart_tune.events")
    .where("event_ts >= timestamp_ntz'2026-03-01' AND event_ts < timestamp_ntz'2026-04-01'")
    .repartition(8)
    .persist(StorageLevel.MEMORY_AND_DISK)
)
rows = src.count()
group = F.expr("product_id div 100")
ways = {
    "by_hash (now)": lambda: src.repartition(16, group),
    "by_range": lambda: src.repartitionByRange(8, group),
    "by_range_and_time": lambda: src.repartitionByRange(8, group, "event_ts"),
    "no_shuffle": lambda: src.coalesce(4),
}
table = {n: f"lake.layout_test.uneven_{i}" for i, n in enumerate(ways)}
for t in table.values():
    spark.sql(f"""CREATE OR REPLACE TABLE {t} ({", ".join(f"{c} {k}" for c, k in src.dtypes)}) USING iceberg
                  PARTITIONED BY (months(event_ts), truncate(100,
                      product_id)) TBLPROPERTIES ('format-version' = '2')""")
times = {n: [] for n in ways}
for i in range(ROUNDS):
    for n in list(ways)[:: 1 if i % 2 == 0 else -1]:
        spark.sparkContext.setJobGroup(n, n)
        t0 = time.time()
        (
            ways[n]()
            .writeTo(table[n])
            .option("distribution-mode", "none")
            .option("fanout-enabled", "true")
            .overwrite(F.lit(True))
        )
        times[n].append(time.time() - t0)
        print(f"round {i + 1} {n}: {times[n][-1]:.1f}s", flush=True)
H = "SELECT count(*), sum(cast(xxhash64(*) AS decimal(38,0))) FROM "
src.createOrReplaceTempView("src")
want = tuple(spark.sql(H + "src").first())
with open("/home/jovyan/work/experiments/results/uneven_write.csv", "w", newline="") as f:
    out = csv.writer(f, lineterminator="\n")
    out.writerow(["way", "median_s", "min_s", "max_s", "files", "mb", "biggest_file_mb", "rows_same"])
    for n, t in table.items():
        s = spark.sql(
            f"SELECT count(*) n, sum(file_size_in_bytes)/1e6 mb, max(file_size_in_bytes)/1e6 big FROM {t}.files"
        ).first()
        row = [
            n,
            *(round(x, 1) for x in (st.median(times[n]), min(times[n]), max(times[n]))),
            s.n,
            round(s.mb),
            round(s.big, 1),
            tuple(spark.sql(H + t).first()) == want,
        ]
        out.writerow(row)
        print("RESULT", *row, sep=" | ", flush=True)
spark.stop()
