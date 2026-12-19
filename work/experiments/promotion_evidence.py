"""Evidence for the client memo: totals by kind of promotion, the profit margin each needs to break
even, and whether sales dip around a promotion. Reads the curated tables only.

    spark-submit /home/jovyan/work/experiments/promotion_evidence.py
"""

import sys
from collections import defaultdict
from datetime import timedelta

sys.path.insert(0, "/home/jovyan/work")
from lib import rules as R  # noqa: E402
from lib.session import get_spark  # noqa: E402

spark = get_spark("promotion-evidence")
rows = [r.asDict() for r in spark.table("lake.kloudkart.promotion_results").where("scope = 'whole_shop'").collect()]
f = lambda x: float(x or 0)  # noqa: E731


def line(name, rs):
    net, base, disc = (
        sum(f(r[c]) for r in rs) for c in ("retail_net_ghs", "retail_net_ordinary_ghs", "retail_discount_ghs")
    )
    gain = net - base
    # Costs rise with goods sold at list price: profit change = gain - (1 - margin) * (gain + discount)
    need = f"{disc / (gain + disc):.0%}" if gain > 0 else "never"
    w = [
        sum(f(r[c]) for r in rs) for c in ("wholesale_net_ghs", "wholesale_net_ordinary_ghs", "wholesale_discount_ghs")
    ]
    print(
        f"{name:34} n={len(rs):3} net={net / 1e6:7.2f}M ordinary={base / 1e6:7.2f}M change={gain / 1e6:+7.2f}M "
        f"({net / base:4.1f}x) discount={disc / 1e6:6.2f}M "
        f"down={sum(f(r['retail_net_change_ghs']) < 0 for r in rs)} margin_needed={need} "
        f"pending={sum(f(r['retail_pending_net_ghs']) for r in rs) / 1e6:.2f}M "
        f"returned={sum(f(r['retail_returned_net_ghs']) for r in rs) / 1e6:.2f}M "
        f"| wholesale change={(w[0] - w[1]) / 1e6:+.2f}M discount={w[2] / 1e6:.2f}M",
        flush=True,
    )


flash = [r for r in rows if r["category"] != "ALL"]
line("ALL PROMOTIONS", rows)
line("All flash sales", flash)
groups = defaultdict(list)
for r in flash:
    groups[r["category"]].append(r)
for c, rs in sorted(groups.items()):
    line("Flash: " + c, rs)
    for d in sorted({r["discount_pct"] for r in rs}):
        line(f"   {c} {d}% off", [r for r in rs if r["discount_pct"] == d])
for y in (2024, 2025, 2026):
    line(f"Flash sales {y}", [r for r in flash if r["starts_at"].year == y])
for r in rows:
    if r["category"] == "ALL":
        line(r["promo_name"] + " " + str(r["starts_at"].date()), [r])
print(
    "calendar:",
    min(r["starts_at"] for r in rows),
    max(r["starts_at"] for r in rows),
    "hours",
    sorted({r["starts_at"].hour for r in flash}),
)

# Dips: the rest of the sale day, and the 1-3 days after, against the same hours and weekday
# on the sale's comparison days.
hourly = {
    r.hr: float(r.net)
    for r in spark.sql("""SELECT date_trunc('HOUR', order_ts) hr, sum(quantity * unit_price_ghs - discount_ghs) net
    FROM lake.kloudkart.order_lines WHERE status NOT IN ('cancelled', 'returned') AND NOT is_wholesale
        GROUP BY 1""").collect()
}
promo_days = {r["starts_at"].date() for r in rows}
closed = {str(d)[:10] for d in R.CLOSED_DAYS}
day = defaultdict(float)
for h, n in hourly.items():
    day[h.date()] += n


def value(x, during, k):
    """Sales on day x; on the sale day itself (k = 0), without the hours of the sale."""
    in_sale = sum(n for h, n in hourly.items() if h.date() == x and h.hour in during) if k == 0 else 0
    return day[x] - in_sale


for label, rs in (("flash sales", flash), ("whole-shop events", [r for r in rows if r["category"] == "ALL"])):
    for k in (-1, 0, 1, 2, 3):
        got = want = used = 0
        for r in rs:
            d = r["starts_at"].date() + timedelta(days=k)
            during = {
                r["starts_at"].hour + i for i in range(int((r["ends_at"] - r["starts_at"]).total_seconds() // 3600))
            }
            base = [c + timedelta(days=k) for c in r["comparison_dates"]]
            base = [
                b
                for b in base
                if b not in promo_days and str(b) not in closed and b in day and (b.month == 12) == (d.month == 12)
            ]
            if (
                not base
                or (k and d in promo_days)
                or d not in day
                or str(d) in closed
                or (k == 0 and len(during) == 24)
            ):
                continue
            got, want, used = (
                got + value(d, during, k),
                want + sum(value(b, during, k) for b in base) / len(base),
                used + 1,
            )
        if used:
            print(
                f"around {label}: day {k:+d}{' (hours outside the sale)' if k == 0 else ''}: "
                f"{got / want - 1:+.1%} vs ordinary, {(got - want) / 1e6:+.2f}M, {used} sales",
                flush=True,
            )
spark.stop()
