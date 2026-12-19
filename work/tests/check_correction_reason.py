"""Adding correction_reason: what changed and what did not. Read-only.

    spark-submit /home/jovyan/work/tests/check_correction_reason.py --namespace kloudkart --before <snapshot id>

--before: the order_lines snapshot that was current before the change.
"""

import argparse
import sys

sys.path.insert(0, "/home/jovyan/work")
from pyspark.sql import functions as F  # noqa: E402

from lib.session import get_spark  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--namespace", default="kloudkart")
ap.add_argument("--before", required=True)
args = ap.parse_args()
spark = get_spark("check-correction-reason")
spark.conf.set("spark.sql.shuffle.partitions", "8")
t = f"lake.{args.namespace}.order_lines"
now, old = spark.table(t), spark.sql(f"SELECT * FROM {t} VERSION AS OF {args.before}")
cols = [c for c in now.columns if c != "correction_reason"]


def content(df):
    """Row count and a hash of every row, by month: equal means equal data."""
    row_hash = f"cast(xxhash64({', '.join(cols)}) AS decimal(38,0)) AS h"
    rows = df.selectExpr("date_format(order_ts, 'yyyy-MM') AS m", row_hash)
    return {tuple(r) for r in rows.groupBy("m").agg(F.count("*"), F.sum("h")).collect()}


def one(query):
    return spark.sql(query).first()


def files(version):
    return {r.file_path for r in spark.sql(f"SELECT file_path FROM {t}.files {version}").collect()}


kept, before = files(""), files(f"VERSION AS OF {args.before}")
filled = one(f"""SELECT count(correction_reason) n, count(DISTINCT correction_reason) reasons,
                 count_if(correction_reason IS NOT NULL AND date_format(order_ts,
                     'yyyy-MM') <> '2026-03') other_months FROM {t}""")
applied = one(f"SELECT count(*) n FROM lake.{args.namespace}.finance_corrections WHERE outcome = 'applied'").n
checks = {
    "every applied correction has its reason, and nothing else does": filled.n == applied and filled.other_months == 0,
    "all other columns are unchanged, row for row": content(now) == content(old),
    "only one month's file was rewritten": len(before - kept) == 1,
    "the audit tag still reads, without any reason": one(
        f"SELECT count(*) n FROM {t} VERSION AS OF 'before_finance_corrections' WHERE promo_code = 'FS2603A'"
    ).n
    > 0,
}
for name, ok in checks.items():
    print("PASS" if ok else "FAIL", name)
print(f"{filled.n:,} reasons; {len(before & kept)} of {len(before)} files untouched")
spark.stop()
sys.exit(0 if all(checks.values()) else 1)
