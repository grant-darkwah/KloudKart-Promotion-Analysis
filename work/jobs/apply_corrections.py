"""Apply Finance's discount corrections to the curated order lines.

    spark-submit /home/jovyan/work/jobs/apply_corrections.py [--data <folder>] [--namespace kloudkart]

Steps: check the list -> tag the table as it is now -> record what happens to
every listed row in `finance_corrections` -> MERGE the discounts in one commit.
Safe to run again: the tag never moves and already-correct lines are not touched.

Before:  SELECT ... FROM lake.kloudkart.order_lines VERSION AS OF 'before_finance_corrections'
After:   SELECT ... FROM lake.kloudkart.order_lines

The steps themselves are in lib/corrections.py.
"""

import argparse
import sys

sys.path.insert(0, "/home/jovyan/work")
from lib import corrections, job  # noqa: E402
from lib import tables as T
from lib.session import get_spark  # noqa: E402

JOB, TAG = "apply_corrections", corrections.TAG


def parse_args():
    """Command-line options."""
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="/home/jovyan/data/history")
    ap.add_argument("--namespace", default="kloudkart")
    return ap.parse_args()


def main():
    args = parse_args()
    ns = args.namespace
    orders, listed = f"lake.{ns}.order_lines", f"lake.{ns}.finance_corrections"
    spark = get_spark(JOB)
    spark.conf.set("spark.sql.shuffle.partitions", "8")
    with job.logged_run(spark, ns, JOB, f"data={args.data}") as run:
        corrections.read_listed(spark, args.data).createOrReplaceTempView("listed")
        spark.sql(f"ALTER TABLE {orders} CREATE TAG IF NOT EXISTS {TAG}")
        if T.add_correction_reason(spark, ns):
            print("added the correction_reason column")
        corrections.judge(spark, orders, TAG)
        corrections.record(spark, listed)
        before, after = corrections.merge(spark, orders, TAG)
        outcomes = {r.outcome: r.n for r in spark.sql("SELECT outcome, count(*) n FROM judged GROUP BY 1").collect()}
        run.details = {"outcomes": outcomes, "snapshot": T.current_snapshot(spark, orders)}
        print(f"run {run.id}: {outcomes}; order lines {before:,} before and {after:,} after")
        corrections.show_before_and_after(spark, orders, TAG)


if __name__ == "__main__":
    main()
