"""Build lake.<namespace>.promotion_results: what each promotion did, next to ordinary days.

    spark-submit /home/jovyan/work/jobs/build_promotions.py [--orders-tag before_finance_corrections]

One row per promotion and scope: the sale's own category, and the whole shop.
"Ordinary" is the average of the same hours on comparable days (ADR-003): same
weekday, up to 4 weeks either side, no promotion that day, shop open, and
December only with December. Cancelled and returned lines are left out of every
figure; returned money has its own column. The table is replaced in one commit.
"""

import argparse
import sys
import uuid

sys.path.insert(0, "/home/jovyan/work")
from pyspark.sql import functions as F  # noqa: E402

from lib import raw, rules as R, tables as T  # noqa: E402
from lib.session import get_spark  # noqa: E402

JOB = "build_promotions"
ap = argparse.ArgumentParser()
ap.add_argument("--data", default="/home/jovyan/data/history")
ap.add_argument("--namespace", default="kloudkart")
ap.add_argument("--orders-tag", help="read order lines as they were at this tag")
args = ap.parse_args()
ns, run_id = args.namespace, uuid.uuid4().hex[:12]
table = f"lake.{ns}.promotion_results"
orders = f"lake.{ns}.order_lines" + (f" VERSION AS OF '{args.orders_tag}'" if args.orders_tag else "")
spark = get_spark(JOB)
spark.conf.set("spark.sql.shuffle.partitions", "16")
T.log(spark, ns, run_id, JOB, "started", message=f"orders={args.orders_tag or 'current'}")
try:
    raw.read_products(spark, args.data).select("product_id", "category").createOrReplaceTempView("products")
    raw.read_promotions(spark, args.data).createOrReplaceTempView("promos")
    odd = spark.sql("""SELECT count(*) n FROM promos WHERE ends_at_local <= starts_at_local
        OR date_trunc('HOUR', starts_at_local) <> starts_at_local OR date_trunc('HOUR', ends_at_local) <> ends_at_local
        OR to_date(ends_at_local - INTERVAL 1 SECOND) <> to_date(starts_at_local)""").first().n
    if odd:
        raise ValueError(f"{odd} promotion(s) do not fit whole hours within one day, which this job relies on")

    # Sales and shopper activity per hour, for each category and for the whole shop ('ALL').
    spark.sql(f"""
        CREATE OR REPLACE TEMP VIEW hourly_sales AS
        SELECT date_trunc('HOUR', order_ts) AS hr, coalesce(category, 'ALL') AS cat,
               count(DISTINCT order_id) FILTER (WHERE kept AND NOT is_wholesale AND unit_price_ghs > 0) AS orders,
               sum(net) FILTER (WHERE kept AND NOT is_wholesale) AS net, sum(discount_ghs) FILTER (WHERE kept AND NOT is_wholesale) AS discount,
               sum(net) FILTER (WHERE NOT is_wholesale AND status = 'returned') AS returned,
               sum(net) FILTER (WHERE NOT is_wholesale AND status = 'pending') AS pending,
               sum(net) FILTER (WHERE kept AND is_wholesale) AS w_net, sum(discount_ghs) FILTER (WHERE kept AND is_wholesale) AS w_discount
        FROM (SELECT o.*, p.category, status <> 'returned' AS kept, quantity * unit_price_ghs - discount_ghs AS net
              FROM {orders} o JOIN products p USING (product_id) WHERE status <> 'cancelled')
        GROUP BY GROUPING SETS ((date_trunc('HOUR', order_ts), category), (date_trunc('HOUR', order_ts)))""")
    spark.sql(f"""
        CREATE OR REPLACE TEMP VIEW hourly_events AS
        SELECT hr, coalesce(category, 'ALL') AS cat, sum(views) AS views, sum(cart_adds) AS cart_adds, sum(purchases) AS purchases
        FROM (SELECT date_trunc('HOUR', event_ts) AS hr, product_id, count_if(event_type = 'view') AS views,
                     count_if(event_type = 'add_to_cart') AS cart_adds, count_if(event_type = 'purchase') AS purchases
              FROM lake.{ns}.events WHERE event_type IN ('view', 'add_to_cart', 'purchase') GROUP BY 1, 2)
        JOIN products USING (product_id)
        GROUP BY GROUPING SETS ((hr, category), (hr))""")

    closed = ", ".join(f"date'{d}'" for d in R.CLOSED_DAYS)
    spark.sql(f"""
        CREATE OR REPLACE TEMP VIEW windows AS
        WITH p AS (SELECT *, to_date(starts_at_local) AS day FROM promos),
             comparable AS (
               SELECT promo_code, day AS promo_day, date_add(day, 7 * k) AS day
               FROM p LATERAL VIEW explode(array(-4, -3, -2, -1, 1, 2, 3, 4)) AS k
               WHERE date_add(day, 7 * k) >= date'{R.HISTORY_START[:10]}' AND date_add(day, 7 * k) < date'{R.HISTORY_END[:10]}'
                 AND date_add(day, 7 * k) NOT IN (SELECT day FROM p) AND date_add(day, 7 * k) NOT IN ({closed})
                 AND (month(date_add(day, 7 * k)) = 12) = (month(day) = 12)),
             days AS (SELECT promo_code, day, true AS in_promo FROM p UNION ALL SELECT promo_code, day, false FROM comparable),
             scopes AS (SELECT promo_code, 'whole_shop' AS scope, 'ALL' AS cat FROM p
                        UNION ALL SELECT promo_code, 'sale_category', category FROM p WHERE category <> 'ALL')
        SELECT promo_code, scope, cat, d.day, in_promo,
               explode(sequence(hour(starts_at_local), hour(starts_at_local) + int(timestampdiff(HOUR, starts_at_local, ends_at_local)) - 1)) AS h
        FROM days d JOIN p USING (promo_code) JOIN scopes USING (promo_code)""")

    sales = ["orders", "net", "discount", "returned", "pending", "w_net", "w_discount"]
    activity = ["views", "cart_adds", "purchases"]
    sums = ", ".join(f"sum(if(in_promo, {c}, 0)) AS {c}, sum(if(in_promo, 0, {c})) / count(DISTINCT if(in_promo, NULL, day)) AS {c}_ord"
                     for c in sales + activity)
    money = lambda c: f"cast({c} AS decimal(14,2))"  # noqa: E731
    result = spark.sql(f"""
        WITH x AS (
          SELECT w.promo_code, w.scope, count(DISTINCT if(in_promo, NULL, day)) AS comparison_days,
                 sort_array(collect_set(if(in_promo, NULL, day))) AS comparison_dates, {sums}
          FROM (SELECT w.promo_code, w.scope, w.day, w.in_promo,
                       {", ".join(f"coalesce({c}, 0) AS {c}" for c in sales + activity)}
                FROM (SELECT *, cast(day AS timestamp_ntz) + make_dt_interval(0, h) AS hr FROM windows) w
                LEFT JOIN hourly_sales s ON s.hr = w.hr AND s.cat = w.cat
                LEFT JOIN hourly_events e ON e.hr = w.hr AND e.cat = w.cat) w
          GROUP BY w.promo_code, w.scope)
        SELECT promo_code, promo_name, category, scope, discount_pct, starts_at_local AS starts_at, ends_at_local AS ends_at,
               comparison_days, comparison_dates,
               orders AS retail_orders, round(orders_ord, 1) AS retail_orders_ordinary,
               {money("net")} AS retail_net_ghs, {money("net_ord")} AS retail_net_ordinary_ghs,
               {money("net - net_ord")} AS retail_net_change_ghs, {money("discount")} AS retail_discount_ghs,
               {money("returned")} AS retail_returned_net_ghs, {money("pending")} AS retail_pending_net_ghs,
               {money("w_net")} AS wholesale_net_ghs, {money("w_net_ord")} AS wholesale_net_ordinary_ghs,
               {money("w_discount")} AS wholesale_discount_ghs,
               views, round(views_ord, 1) AS views_ordinary, cart_adds, round(cart_adds_ord, 1) AS cart_adds_ordinary,
               purchases, round(purchases_ord, 1) AS purchases_ordinary
        FROM x JOIN promos USING (promo_code) ORDER BY starts_at, scope""").cache()
    n, promos = result.count(), spark.table("promos").count()
    flash = spark.sql("SELECT count_if(category <> 'ALL') n FROM promos").first().n
    none = result.where("comparison_days = 0").count()
    if n != promos + flash or none:
        raise RuntimeError(f"{n} rows for {promos} promotions ({flash} flash sales); {none} have no comparison day")
    if spark.catalog.tableExists(table):
        result.coalesce(1).writeTo(table).option("snapshot-property.run-id", run_id).overwrite(F.col("promo_code").isNotNull())
    else:
        result.coalesce(1).writeTo(table).using("iceberg").option("snapshot-property.run-id", run_id).create()
    if args.orders_tag:
        spark.sql(f"ALTER TABLE {table} CREATE OR REPLACE TAG {args.orders_tag}")
    T.log(spark, ns, run_id, JOB, "succeeded", details={"rows": n, "orders": args.orders_tag or "current",
                                                       "snapshot": T.current_snapshot(spark, table)})
    print(f"run {run_id}: {n} rows for {promos} promotions, orders = {args.orders_tag or 'current'}")
except Exception as e:
    T.log(spark, ns, run_id, JOB, "failed", message=f"{type(e).__name__}: {e}"[:4000])
    print(f"run {run_id} FAILED: {str(e)[:600]}", file=sys.stderr)
    sys.exit(1)
finally:
    spark.stop()
