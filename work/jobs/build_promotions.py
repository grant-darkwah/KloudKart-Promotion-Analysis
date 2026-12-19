"""Build lake.<namespace>.promotion_results: what each promotion did, next to ordinary days.

    spark-submit /home/jovyan/work/jobs/build_promotions.py [--orders-tag before_finance_corrections]

One row per promotion and scope: the sale's own category, and the whole shop.
"Ordinary" is the average of the same hours on comparable days (ADR-003): same
weekday, up to 4 weeks either side, no promotion that day, shop open, and
December only with December. Cancelled and returned lines are left out of every
figure; returned money has its own column. The table is replaced in one commit.
The calculation is in lib/promotions.py.
"""

import argparse
import sys

sys.path.insert(0, "/home/jovyan/work")
from lib import job  # noqa: E402
from lib import promotions as P
from lib import tables as T
from lib.session import get_spark  # noqa: E402

JOB = "build_promotions"


def parse_args():
    """Command-line options."""
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="/home/jovyan/data/history")
    ap.add_argument("--namespace", default="kloudkart")
    ap.add_argument("--orders-tag", help="read order lines as they were at this tag")
    return ap.parse_args()


def main():
    args = parse_args()
    ns, version = args.namespace, args.orders_tag or "current"
    table = f"lake.{ns}.promotion_results"
    orders = f"lake.{ns}.order_lines" + (f" VERSION AS OF '{args.orders_tag}'" if args.orders_tag else "")
    spark = get_spark(JOB)
    spark.conf.set("spark.sql.shuffle.partitions", "16")
    with job.logged_run(spark, ns, JOB, f"orders={version}") as run:
        P.load_reference(spark, args.data)
        P.hourly_activity(spark, ns, orders)
        P.comparison_windows(spark)
        result = P.compare(spark)
        rows, promos = P.check_complete(spark, result)
        P.save(spark, result, table, run.id, args.orders_tag)
        run.details = {"rows": rows, "orders": version, "snapshot": T.current_snapshot(spark, table)}
    print(f"run {run.id}: {rows} rows for {promos} promotions, orders = {version}")


if __name__ == "__main__":
    main()
