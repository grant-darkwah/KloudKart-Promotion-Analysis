"""Check that each cleaning decision holds in the curated tables. Read-only.

    spark-submit /home/jovyan/work/tests/check_rules.py [--namespace kloudkart] [--only F-08 Rejects]

Each check prints PASS or FAIL with the numbers behind it; the script exits 1 if
any check fails. --only runs the checks whose names start with the given words.
"""

import argparse
import sys

sys.path.insert(0, "/home/jovyan/work")
from lib.session import get_spark  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--namespace", default="kloudkart")
ap.add_argument("--only", nargs="+", default=[""])
args = ap.parse_args()
ns = args.namespace
spark = get_spark("check-rules")
spark.sparkContext.setLogLevel("ERROR")
E, LINES, R = f"lake.{ns}.events", f"lake.{ns}.order_lines", f"lake.{ns}.rejects"

CHECKS = [
    (
        "F-01 app clock: every order with a purchase event is within 5 minutes of it",
        f"""
        WITH p AS (SELECT order_id, min(event_ts) AS ts FROM {E} WHERE event_type = 'purchase' GROUP BY 1),
             o AS (SELECT order_id, min(order_ts) AS ts, bool_or(order_ts_adjusted) AS adj FROM {LINES} GROUP BY 1)
        SELECT count(*) AS orders_checked, count_if(adj) AS adjusted_orders,
               count_if(abs(timestampdiff(SECOND, p.ts, o.ts)) > 300) AS more_than_5_min_apart
        FROM o JOIN p USING (order_id)""",
        lambda r: r.more_than_5_min_apart == 0 and r.adjusted_orders > 0,
    ),
    (
        "F-01 app clock: only app orders in the affected period were moved",
        f"""
        SELECT count_if(order_ts_adjusted AND channel <> 'app') AS non_app_moved,
               count_if(order_ts_adjusted AND (order_ts < '2025-03-01' OR order_ts >= '2026-05-01')) AS outside_period,
               count_if(order_ts_adjusted AND order_ts <> order_ts_recorded - INTERVAL 1 HOUR) AS not_one_hour
        FROM {LINES}""",
        lambda r: r.non_app_moved == r.outside_period == r.not_one_hour == 0,
    ),
    (
        "F-02 event names: only the five new-platform names",
        f"""
        SELECT count(DISTINCT event_type) AS names, count_if(event_type NOT IN
               ('view', 'add_to_cart', 'search', 'wishlist', 'purchase') OR event_type IS NULL) AS other FROM {E}""",
        lambda r: r.names == 5 and r.other == 0,
    ),
    (
        "F-03 wholesale: only customer 100001 is flagged, on all of their lines",
        f"""
        SELECT count(DISTINCT customer_id) FILTER (WHERE is_wholesale) AS flagged_customers,
               count_if(is_wholesale AND customer_id <> 100001) AS wrong_flags,
               count_if(NOT is_wholesale AND customer_id = 100001) AS missed_lines FROM {LINES}""",
        lambda r: r.flagged_customers == 1 and r.wrong_flags == r.missed_lines == 0,
    ),
    (
        "F-04 November: one row per order line in the whole table",
        f"""
        SELECT count(*) AS lines, count(DISTINCT order_id, line_no) AS distinct_lines,
               count_if(order_ts >= '2025-11-01' AND order_ts < '2025-12-01' AND status = 'pending') AS nov_pending
                   FROM {LINES}""",
        lambda r: r.lines == r.distinct_lines,
    ),
    (
        "F-05 corrections: every applied correction is in the table, and the sale has no zero discounts",
        f"""
        SELECT (SELECT count(*) FROM lake.{ns}.finance_corrections WHERE outcome = 'applied') AS applied,
               (SELECT count(*) FROM lake.{ns}.finance_corrections c LEFT JOIN {LINES} o USING (order_id, line_no)
                WHERE c.outcome = 'applied' AND NOT (o.discount_ghs <=> c.correct_discount_ghs)) AS not_in_table,
               (SELECT count(*) FROM {LINES} WHERE promo_code = 'FS2603A' AND discount_ghs = 0) AS zero_discounts""",
        lambda r: r.applied > 0 and r.not_in_table == r.zero_discounts == 0,
    ),
    (
        "F-06 repeats: event ids are unique, February purchases equal February order lines",
        f"""
        SELECT (SELECT count(*) - count(DISTINCT event_id) FROM {E}) AS repeated_ids,
               (SELECT count(*) FROM {E} WHERE event_type = 'purchase' AND event_ts >= '2026-02-01'
                   AND event_ts < '2026-03-01') AS feb_purchases,
               (SELECT count(*) FROM {LINES} WHERE order_ts >= '2026-02-01'
                   AND order_ts < '2026-03-01') AS feb_lines""",
        lambda r: r.repeated_ids == 0 and r.feb_purchases == r.feb_lines,
    ),
    (
        "F-07 anonymous: no customer id 0 remains",
        f"SELECT count_if(customer_id = 0) AS zero_ids FROM {E}",
        lambda r: r.zero_ids == 0,
    ),
    (
        "F-08 period: nothing outside 1 Oct 2024 to 30 Sep 2026",
        f"""
        SELECT (SELECT count_if(event_ts < '2024-10-01' OR event_ts >= '2026-10-01') FROM {E}) AS events_outside,
               (SELECT count_if(order_ts < '2024-10-01' OR order_ts >= '2026-10-01') FROM {LINES}) AS orders_outside""",
        lambda r: r.events_outside == r.orders_outside == 0,
    ),
    (
        "Rejects: every rejected row has a reason and its raw row",
        f"""
        SELECT count(*) AS rejected, count_if(reject_reason IS NULL OR raw_record IS NULL) AS incomplete FROM {R}""",
        lambda r: r.incomplete == 0,
    ),
]

CHECKS = [c for c in CHECKS if c[0].startswith(tuple(args.only))]
if not CHECKS:
    sys.exit("No check matches --only")
failed = 0
for name, sql, ok in CHECKS:
    row = spark.sql(sql).first()
    passed = ok(row)
    failed += not passed
    print(f"{'PASS' if passed else 'FAIL'}  {name}\n      {row.asDict()}", flush=True)
print(f"\n{len(CHECKS) - failed} of {len(CHECKS)} checks passed")
spark.stop()
sys.exit(1 if failed else 0)
