"""Does experiments/single_machine.py give the same rows as the real tables? Read-only.

    spark-submit /home/jovyan/work/tests/check_single_machine.py [--out <folder>] [--namespace kloudkart]

Compares a row count and a hash of every row, per month, for the months in the folder.
For rejects the raw_record text is left out: the two engines write JSON differently.
"""

import argparse
import sys
from pathlib import Path

sys.path.insert(0, "/home/jovyan/work")
from pyspark.sql import functions as F  # noqa: E402

from lib.session import get_spark  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--out", default="/home/jovyan/lake/experiments/single_machine")
ap.add_argument("--namespace", default="kloudkart")
args = ap.parse_args()
spark = get_spark("check-single-machine")
spark.conf.set("spark.sql.shuffle.partitions", "8")
bad = 0
for table, month in (("events", "event_ts"), ("order_lines", "order_ts"), ("rejects", "batch_month")):
    real = spark.table(f"lake.{args.namespace}.{table}")
    months = sorted(p.stem for p in Path(args.out, table).glob("*.parquet"))
    mine = spark.read.schema(real.schema).parquet(*(f"{args.out}/{table}/{m}.parquet" for m in months))
    cols = [c for c in real.columns if c not in ("raw_record", "correction_reason")]  # reason: added in Milestone 7
    # Date ranges, so Iceberg skips the other months.
    kind = "date" if table == "rejects" else "timestamp_ntz"
    wanted = " OR ".join(f"({month} >= {kind}'{m}-01' AND {month} < add_months(date'{m}-01', 1))" for m in months)
    got = {}
    for name, df in (("real", real.where(wanted)), ("mine", mine)):
        hashed = df.selectExpr(f"date_format({month}, 'yyyy-MM') AS m", f"xxhash64({', '.join(cols)}) AS h")
        got[name] = {
            r.m: (r.n, r.h)
            for r in hashed.groupBy("m")
            .agg(F.count("*").alias("n"), F.sum(F.col("h").cast("decimal(38,0)")).alias("h"))
            .collect()
        }
    different = [m for m in months if got["real"].get(m) != got["mine"].get(m)]
    bad += len(different)
    rows = sum(n for n, _ in got["mine"].values())
    print(
        f"{'DIFFERENT ' + str(different) if different else 'SAME'}  {table}: {len(months)} month(s), {rows:,} rows",
        flush=True,
    )
spark.stop()
sys.exit(1 if bad else 0)
