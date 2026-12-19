"""Check promotion_results against a separate Pandas calculation. Read-only.

    spark-submit /home/jovyan/work/tests/check_promotions.py   (run experiments/hourly_sales.py first)

The Pandas side shares no code with jobs/build_promotions.py. Also prints the
before and after figures for the corrected sale, by time travel.
"""

import sys

sys.path[:0] = ["/home/jovyan/work", "/home/jovyan/work/experiments"]
from compare_baselines import cats, cube, h, pool, promos  # noqa: E402

from lib.session import get_spark  # noqa: E402

spark = get_spark("check-promotions")
spark.conf.set("spark.sql.shuffle.partitions", "8")
t = "lake.kloudkart.promotion_results"
got = {(r.promo_code, r.scope): r for r in spark.table(t).collect()}
bad, wanted = [], set()
for p in promos.itertuples():
    hours = list(range(24)) if p.category == "ALL" else list(range(p.starts_at_local.hour, p.ends_at_local.hour))
    days = pool(p.day, 4)
    for scope, cs in (("whole_shop", cats), ("sale_category", [p.category])):
        if scope == "sale_category" and p.category == "ALL":
            continue
        wanted.add((p.promo_code, scope))
        r = got.get((p.promo_code, scope))
        day = sum(cube["retail_net"][c][hours].sum(axis=1) for c in cs)
        whole = h[(h.day == p.day) & h.hour.isin(hours) & h.category.isin(cs)].wholesale_net.sum()
        want = (len(days), day[p.day], day[days].mean(), whole)
        have = r and (
            r.comparison_days,
            float(r.retail_net_ghs),
            float(r.retail_net_ordinary_ghs),
            float(r.wholesale_net_ghs),
        )
        if not have or any(abs(a - b) > 0.02 for a, b in zip(want, have, strict=True)):
            bad.append((p.promo_code, scope, want, have))
print(
    f"{'FAIL' if bad or wanted != set(got) else 'PASS'}: "
    f"{len(wanted)} rows expected, {len(got)} found, {len(bad)} differ",
    *bad[:5],
    sep="\n",
)
for version in ("VERSION AS OF 'before_finance_corrections'", ""):
    spark.sql(f"""SELECT '{"before" if version else "after"}' AS corrections, scope, retail_net_ghs,
        retail_net_change_ghs,
                  retail_discount_ghs, wholesale_net_ghs FROM {t} {version} WHERE promo_code = 'FS2603A'""").show(
        truncate=False
    )
spark.sql(f"""SELECT count(*) AS rows_changed_by_corrections FROM {t} a
    JOIN {t} VERSION AS OF 'before_finance_corrections' b
              USING (promo_code, scope) WHERE a.retail_net_ghs <> b.retail_net_ghs
                  OR a.retail_net_ordinary_ghs <> b.retail_net_ordinary_ghs""").show()
print("Flash sales, by category:")
spark.sql(f"""SELECT category, scope, count(*) sales, count_if(retail_net_change_ghs < 0) below_ordinary,
    sum(retail_net_change_ghs) net_change,
              sum(retail_discount_ghs) discount, min(comparison_days) fewest_days,
                  round(median(views / views_ordinary), 2) views_x,
              round(median(retail_orders / retail_orders_ordinary), 2) orders_x
              FROM {t} WHERE category <> 'ALL' GROUP BY 1, 2 ORDER BY 2, 1""").show(truncate=False)
spark.sql(f"""SELECT promo_code, comparison_days, retail_orders, retail_orders_ordinary, retail_net_ghs,
    retail_net_ordinary_ghs, retail_net_change_ghs,
              retail_discount_ghs, wholesale_net_ghs, wholesale_net_ordinary_ghs, retail_returned_net_ghs,
                  retail_pending_net_ghs
              FROM {t} WHERE category = 'ALL'""").show(vertical=True)
spark.sql(f"""SELECT scope, sum(retail_net_ghs) net, sum(retail_returned_net_ghs) returned,
    sum(retail_pending_net_ghs) pending
              FROM {t} WHERE category <> 'ALL' GROUP BY 1""").show()
spark.stop()
sys.exit(1 if bad or wanted != set(got) else 0)
