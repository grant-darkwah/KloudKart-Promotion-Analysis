"""Did maintenance leave every row as it was? Compares the tables with their versions from before. Reads only.

... check_maintenance.py --namespace kloudkart save    before maintenance: note the current versions
... check_maintenance.py --namespace kloudkart check   after: same rows in every month, tags still readable, speed
old against new
"""

import argparse
import json
import statistics as st
import sys
import time

sys.path.insert(0, "/home/jovyan/work")
from lib import maintenance as M  # noqa: E402
from lib import tables as T
from lib.session import get_spark  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--namespace", required=True)
ap.add_argument("part", choices=["save", "check"])
args = ap.parse_args()
spark = get_spark(f"check-maintenance-{args.part}")
spark.conf.set("spark.sql.shuffle.partitions", "16")
STATE = f"/home/jovyan/work/tests/output/maintenance_before_{args.namespace}.json"
MONTH = {"events": "trunc(event_ts, 'MM')", "order_lines": "trunc(order_ts, 'MM')", "rejects": "batch_month"}
name = lambda t: f"lake.{args.namespace}.{t}"  # noqa: E731
bad = 0


def ok(what, passed):
    global bad
    bad += not passed
    print(f"{'PASS' if passed else 'FAIL'}  {what}", flush=True)


def content(source, month):
    return {
        str(r.m): (r.n, r.h)
        for r in spark.sql(
            f"SELECT {month} m, count(*) n, sum(cast(xxhash64(*) AS decimal(38,0))) h FROM {source} GROUP BY {month}"
        ).collect()
    }


if args.part == "save":
    json.dump(
        {t: {"snapshot": T.current_snapshot(spark, name(t)), "tags": sorted(M.tags(spark, name(t)))} for t in MONTH},
        open(STATE, "w"),
    )
    print(open(STATE).read(), flush=True)
else:
    before = json.load(open(STATE))
    for t, month in MONTH.items():
        b = before[t]
        old, new = content(f"{name(t)} VERSION AS OF {b['snapshot']}", month), content(name(t), month)
        ok(
            f"{t}: {sum(n for n, _ in new.values()):,} rows in {len(new)} months, identical to before",
            old == new and (len(new) > 0 or t == "rejects"),
        )  # a copy may hold no rejects
        ok(f"{t}: tags kept: {[x for x, _ in b['tags']]}", sorted(map(list, M.tags(spark, name(t)))) == b["tags"])
        for tag, _ in b["tags"]:
            rows = spark.sql(f"SELECT * FROM {name(t)} VERSION AS OF '{tag}'").count()
            ok(f"{t}: version '{tag}' still readable, {rows:,} rows", True)
    sql = """SELECT to_date(event_ts), event_type, count(*) FROM {} WHERE event_ts >= timestamp_ntz'2026-03-03'
             AND event_ts < timestamp_ntz'2026-06-01' AND product_id BETWEEN 10913 AND 11200 GROUP BY 1, 2"""
    layouts = {"before": f"{name('events')} VERSION AS OF {before['events']['snapshot']}", "after": name("events")}
    times = {k: [] for k in layouts}
    for i in range(6):  # the first round is a warm-up
        for k in list(layouts)[:: 1 if i % 2 else -1]:
            t0 = time.time()
            spark.sql(sql.format(layouts[k])).write.format("noop").mode("overwrite").save()
            times[k] += [time.time() - t0] if i else []
    for k, ts in times.items():
        print(f"90 days, one category, {k}: median {st.median(ts):.2f}s ({min(ts):.2f}-{max(ts):.2f})", flush=True)
spark.stop()
sys.exit(1 if bad else 0)
