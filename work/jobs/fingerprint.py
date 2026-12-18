"""Record a fingerprint of every month of every curated table. Read-only.

    spark-submit /home/jovyan/work/jobs/fingerprint.py --namespace kloudkart --out <file.json>

Per table and month: the row count, a hash of every row's contents (order does
not matter), and a hash of the list of data files. Equal content hashes mean
equal data; equal file hashes mean the month was not rewritten at all.
"""

import argparse
import hashlib
import json
import sys

sys.path.insert(0, "/home/jovyan/work")
from lib.session import get_spark  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--namespace", default="kloudkart")
ap.add_argument("--out", required=True)
args = ap.parse_args()
spark = get_spark("fingerprint")
ns = args.namespace

result = {}
# Each table's month expression, and the same month from its partition in Iceberg's file list.
for table, month, part in (("events", "trunc(event_ts, 'MM')", "add_months(date'1970-01-01', partition.event_ts_month)"),
                           ("order_lines", "trunc(order_ts, 'MM')", "add_months(date'1970-01-01', partition.order_ts_month)"),
                           ("rejects", "batch_month", "partition.batch_month")):
    t = f"lake.{ns}.{table}"
    cols = ", ".join(f"`{c}`" for c in spark.table(t).columns)
    content = {r.m: {"rows": r.rows, "content": str(r.h)} for r in spark.sql(f"""
        SELECT date_format({month}, 'yyyy-MM') AS m, count(*) AS rows,
               sum(cast(xxhash64({cols}) AS decimal(38, 0))) AS h FROM {t} GROUP BY 1""").collect()}
    files = {}
    for r in spark.sql(f"""SELECT date_format({part}, 'yyyy-MM') AS m, sort_array(collect_list(file_path)) AS fs
                           FROM {t}.files GROUP BY 1""").collect():
        files[r.m] = hashlib.sha256("\n".join(r.fs).encode()).hexdigest()[:16]
    result[table] = {m: {**content.get(m, {}), "files": files.get(m)} for m in sorted(set(content) | set(files))}
with open(args.out, "w") as f:
    json.dump(result, f, indent=1, sort_keys=True)
print(f"fingerprint of lake.{ns} written to {args.out}")
spark.stop()
