"""Which definition of "comparable ordinary days" predicts best?

    python /home/jovyan/work/experiments/compare_baselines.py   (needs hourly_sales.py first)

Placebo test: take 2-hour windows on days with NO promotion, at the hours real
sales run, and predict them from each definition. There is no promotion, so the
right answer is the actual figure and any gap is the definition's own error.
"""

import numpy as np
import pandas as pd

W = "/home/jovyan/work/tests/output/hourly_sales.csv"
h = pd.read_csv(W, parse_dates=["day"])
promos = pd.read_csv(
    "/home/jovyan/data/history/reference/promotions.csv", parse_dates=["starts_at_local", "ends_at_local"]
)
promos["day"] = promos.starts_at_local.dt.normalize()
days = pd.date_range("2024-10-01", "2026-09-30")
cats = sorted(h.category.unique())
cube = {
    m: {
        c: h[h.category == c]
        .pivot_table(index="day", columns="hour", values=m, aggfunc="sum")
        .reindex(index=days, columns=range(24))
        .fillna(0)
        for c in cats
    }
    for m in ("retail_orders", "retail_net")
}
closed = set(pd.to_datetime(["2025-07-12", "2025-07-13"]))
promo_days = set(promos.day)
flash = promos[promos.category != "ALL"]
starts = sorted(flash.starts_at_local.dt.hour.unique())


def pool(day, weeks, same_weekday=True, december=True, clean=True):
    span = range(-7 * weeks, 7 * weeks + 1, 7 if same_weekday else 1)
    out = [day + pd.Timedelta(days=d) for d in span if d]
    out = [d for d in out if days[0] <= d <= days[-1] and d not in closed]
    if clean:
        out = [d for d in out if d not in promo_days]
    if december:
        out = [d for d in out if (d.month == 12) == (day.month == 12)]
    return out


OPTIONS = {
    "A. same weekday, week before only": lambda d: [x for x in pool(d, 1, december=False) if x < d],
    "B. same weekday, 4 weeks each side, promo days left in": lambda d: pool(d, 4, december=False, clean=False),
    "C. as B, promo days removed": lambda d: pool(d, 4, december=False),
    "D. as C, December only with December": lambda d: pool(d, 4),
    "E. as D, 2 weeks each side": lambda d: pool(d, 2),
    "F. every clean day within 2 weeks, any weekday, December split": lambda d: pool(d, 2, same_weekday=False),
}
if __name__ == "__main__":
    ordinary = [d for d in days[28:-28] if d not in promo_days and d not in closed]
    for metric in cube:
        # One column per (category, start hour); one row per day. All windows at once.
        w = np.column_stack([(cube[metric][c][s] + cube[metric][c][s + 1]).to_numpy() for c in cats for s in starts])
        at = {d: i for i, d in enumerate(days)}
        parts = []
        for name, pick in OPTIONS.items():
            for d in ordinary:
                p = [at[x] for x in pick(d)]
                pred = w[p].mean(axis=0) if p else np.full(w.shape[1], np.nan)
                parts.append(pd.DataFrame({"option": name, "dec": d.month == 12, "act": w[at[d]], "pred": pred}))
        r = pd.concat(parts, ignore_index=True)
        r["pct"] = (r.act / r.pred - 1) * 100
        g = r.dropna(subset=["pct"]).groupby("option")
        out = pd.DataFrame(
            {
                "typical_miss_%": g.pct.apply(lambda x: x.abs().median()),
                "p90_miss_%": g.pct.apply(lambda x: x.abs().quantile(0.9)),
                "bias_%": (g.act.sum() / g.pred.sum() - 1) * 100,
                "dec_bias_%": r[r.dec]
                .dropna()
                .groupby("option")
                .apply(lambda x: (x.act.sum() / x.pred.sum() - 1) * 100, include_groups=False),
                "no_days_%": r.groupby("option").pred.apply(lambda x: x.isna().mean() * 100),
            }
        )
        print(f"\n== {metric}: {len(ordinary)} ordinary days")
        print(out.round(1).to_string())
    print("\nDays available for each real flash sale, and flash lift in orders / net")
    tab = []
    for p in promos.itertuples():
        row = {"promo": p.promo_code, "day": p.day.date()}
        hrs = range(24) if p.category == "ALL" else range(p.starts_at_local.hour, p.ends_at_local.hour)
        cs = cats if p.category == "ALL" else [p.category]
        for k in ("C", "D", "E", "F"):
            ds = next(f for n, f in OPTIONS.items() if n.startswith(k))(p.day)
            row[k + "_n"] = len(ds)
            for m in ("retail_orders", "retail_net"):
                w = sum(cube[m][c][list(hrs)].sum(axis=1) for c in cs)
                row[f"{k}_{m[7:]}"] = round(w[p.day] / w[ds].mean(), 2) if ds else None
        tab.append(row)
    t = pd.DataFrame(tab)
    print(t[[c for c in t if c.endswith("_n")]].describe().loc[["min", "50%", "max"]])
    print(t[(t.D_n < 4) | (t.day.astype(str).str[5:7].isin(["12", "11"]))].to_string())
    print("medians", t.drop(columns=["promo", "day"]).median().round(2).to_dict())
    print("\nSales near flash sales, same category, whole day vs option D (orders, net), and the 2h before/after")
    for off in range(-3, 8):
        o = []
        for p in flash.itertuples():
            d = p.day + pd.Timedelta(days=off)
            if d in closed or (off and d in promo_days) or d not in days:
                continue
            ds = pool(d, 4)
            if ds:
                o.append(
                    [cube[m][p.category].sum(axis=1)[d] / cube[m][p.category].sum(axis=1)[ds].mean() for m in cube]
                )
        print(off, len(o), np.round(np.median(o, axis=0), 3))
    for lab, a, b in (("3h before", -3, 0), ("during", 0, 2), ("3h after", 2, 5)):
        for scope in ("same category", "other categories"):
            o = []
            for p in flash.itertuples():
                s = p.starts_at_local.hour
                hrs = [x for x in range(s + a, s + b) if 0 <= x < 24]
                ds = pool(p.day, 4)
                cs = [p.category] if scope == "same category" else [c for c in cats if c != p.category]
                if hrs and ds:
                    o.append(
                        [
                            sum(cube[m][c][hrs].sum(axis=1)[p.day] for c in cs)
                            / sum(cube[m][c][hrs].sum(axis=1)[ds].mean() for c in cs)
                            for m in cube
                        ]
                    )
            print(lab, scope, len(o), np.round(np.median(o, axis=0), 3))
