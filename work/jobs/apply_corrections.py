"""Apply Finance's discount corrections to the curated order lines.

    spark-submit /home/jovyan/work/jobs/apply_corrections.py [--data <folder>] [--namespace kloudkart]

Steps: check the list -> tag the table as it is now -> record what happens to
every listed row in `finance_corrections` -> MERGE the discounts in one commit.
Safe to run again: the tag never moves and already-correct lines are not touched.

Before:  SELECT ... FROM lake.kloudkart.order_lines VERSION AS OF 'before_finance_corrections'
After:   SELECT ... FROM lake.kloudkart.order_lines
"""

import argparse
import sys
import uuid

sys.path.insert(0, "/home/jovyan/work")
from lib import corrections, tables as T  # noqa: E402
from lib.contract import ContractError  # noqa: E402
from lib.session import get_spark  # noqa: E402

JOB, TAG = "apply_corrections", "before_finance_corrections"

ap = argparse.ArgumentParser()
ap.add_argument("--data", default="/home/jovyan/data/history")
ap.add_argument("--namespace", default="kloudkart")
args = ap.parse_args()
ns, run_id = args.namespace, uuid.uuid4().hex[:12]
orders, listed = f"lake.{ns}.order_lines", f"lake.{ns}.finance_corrections"
spark = get_spark(JOB)
spark.conf.set("spark.sql.shuffle.partitions", "8")
T.log(spark, ns, run_id, JOB, "started", message=f"data={args.data}")
try:
    corrections.read_listed(spark, args.data).createOrReplaceTempView("listed")
    spark.sql(f"ALTER TABLE {orders} CREATE TAG IF NOT EXISTS {TAG}")

    spark.sql(f"""
        SELECT l.order_id, l.line_no, l.correct_discount_ghs, l.reason, l.raised_on,
               CASE WHEN o.order_id IS NULL THEN 'not_applied_unknown_order'
                    WHEN l.copy > 1 THEN 'not_applied_repeat' ELSE 'applied' END AS outcome,
               o.discount_ghs AS discount_before_ghs, o.quantity * o.unit_price_ghs AS gross
        FROM listed l LEFT JOIN {orders} VERSION AS OF '{TAG}' o
          ON o.order_id = l.order_id AND o.line_no = l.line_no""").cache().createOrReplaceTempView("judged")
    too_big = spark.sql("SELECT count(*) n FROM judged WHERE correct_discount_ghs > gross").first().n
    if too_big:
        raise ContractError(f"STOPPED: {too_big} corrected discount(s) are larger than the line itself. Ask Finance.")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {listed} (
        order_id STRING, line_no INT, correct_discount_ghs DECIMAL(12,2), reason STRING, raised_on DATE,
        outcome STRING COMMENT 'applied, not_applied_repeat or not_applied_unknown_order',
        discount_before_ghs DECIMAL(12,2) COMMENT 'Discount on the line before corrections') USING iceberg""")
    spark.sql(f"""INSERT OVERWRITE {listed} SELECT order_id, line_no, correct_discount_ghs, reason, raised_on,
                  outcome, discount_before_ghs FROM judged""")

    rows_before = spark.table(orders).count()
    spark.sql(f"""MERGE INTO {orders} t
                  USING (SELECT order_id, line_no, correct_discount_ghs FROM judged WHERE outcome = 'applied') c
                  ON t.order_id = c.order_id AND t.line_no = c.line_no
                  WHEN MATCHED AND t.discount_ghs <> c.correct_discount_ghs
                  THEN UPDATE SET discount_ghs = c.correct_discount_ghs""")

    wrong = spark.sql(f"""SELECT count(*) n FROM judged j LEFT JOIN {orders} o USING (order_id, line_no)
                          WHERE j.outcome = 'applied' AND NOT (o.discount_ghs <=> j.correct_discount_ghs)""").first().n
    rows_after = spark.table(orders).count()
    if wrong or rows_after != rows_before:
        raise RuntimeError(f"After the merge {wrong} line(s) are still wrong; rows {rows_before} -> {rows_after}. "
                           f"Roll back with the tag '{TAG}' (runbooks/recovery.md).")
    outcomes = {r.outcome: r.n for r in spark.sql("SELECT outcome, count(*) n FROM judged GROUP BY 1").collect()}
    T.log(spark, ns, run_id, JOB, "succeeded",
          details={"outcomes": outcomes, "snapshot": T.current_snapshot(spark, orders)})
    print(f"run {run_id}: {outcomes}; order lines {rows_before:,} before and {rows_after:,} after")
    spark.sql(f"""
        SELECT 'before' AS version, count(*) lines, sum(quantity * unit_price_ghs) gross, sum(discount_ghs) discount,
               sum(quantity * unit_price_ghs - discount_ghs) net FROM {orders} VERSION AS OF '{TAG}' WHERE promo_code = 'FS2603A'
        UNION ALL
        SELECT 'after', count(*), sum(quantity * unit_price_ghs), sum(discount_ghs),
               sum(quantity * unit_price_ghs - discount_ghs) FROM {orders} WHERE promo_code = 'FS2603A'""").show(truncate=False)
except Exception as e:
    T.log(spark, ns, run_id, JOB, "failed", message=f"{type(e).__name__}: {e}"[:4000])
    print(f"run {run_id} FAILED: {e}", file=sys.stderr)
    sys.exit(1)
finally:
    spark.stop()
