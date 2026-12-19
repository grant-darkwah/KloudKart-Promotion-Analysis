"""Change how events are grouped, on the test copy lake.kloudkart_tune. Never writes to the real tables.

    ... partition_change.py evolve    switch to month + product group; check that no file was rewritten
    (then rebuild March, April and May 2026 with jobs/build_history.py --namespace kloudkart_tune)
    ... partition_change.py check     rows equal the real tables, other months' files untouched
    ... partition_change.py compare   90-day questions, old layout against new

"Old" is the same table read at its snapshot from before the change, so old and new take
turns in one session. Each question runs once as a warm-up, then in 5 timed rounds.
"""

import csv
import json
import statistics as st
import sys
import time
import urllib.request

sys.path.insert(0, "/home/jovyan/work")
from lib import raw  # noqa: E402
from lib import tables as T
from lib.session import get_spark  # noqa: E402

part, ROUNDS = sys.argv[1], 5
NS, TABLE = "kloudkart_tune", "lake.kloudkart_tune.events"
OUT = "/home/jovyan/work/experiments/results"
STATE = f"{OUT}/partition_change_before.json"
spark = get_spark(f"partition-change-{part}")
spark.conf.set("spark.sql.shuffle.partitions", "16")
sc = spark.sparkContext
window = lambda c, a, b: f"{c} >= timestamp_ntz'{a}' AND {c} < timestamp_ntz'{b}'"  # noqa: E731
MONTHS = [("2026-03-01", "2026-04-01"), ("2026-04-01", "2026-05-01"), ("2026-05-01", "2026-06-01")]
NEW_MONTHS = [(2026 - 1970) * 12 + m for m in (2, 3, 4)]


def files():
    return {
        r.file_path: r.m
        for r in spark.sql(f"SELECT file_path, partition.event_ts_month m FROM {TABLE}.files").collect()
    }


def ok(name, passed):
    print(f"{'PASS' if passed else 'FAIL'}  {name}", flush=True)


def evolve():
    before, snap = files(), T.current_snapshot(spark, TABLE)
    json.dump({"snapshot": snap, "files": before}, open(STATE, "w"), indent=1)
    t0 = time.time()
    changed = T.group_events_by_product(spark, NS)
    print(f"changed={changed} in {time.time() - t0:.1f}s, snapshot before {snap}", flush=True)
    ok("same files, none rewritten", files() == before)
    ok("no new snapshot", T.current_snapshot(spark, TABLE) == snap)
    spark.sql(f"DESCRIBE {TABLE}").where("col_name like 'Part%'").show(truncate=False)


def check():
    before, now = json.load(open(STATE))["files"], files()
    other = lambda d: {p for p, m in d.items() if m not in NEW_MONTHS}  # noqa: E731
    ok(f"other months: the same {len(other(before))} files", other(before) == other(now))
    spark.sql(f"""SELECT spec_id, partition.event_ts_month m, count(*) files, round(sum(file_size_in_bytes)/1e6) mb,
                  round(min(file_size_in_bytes)/1e6, 1) smallest_mb, round(max(file_size_in_bytes)/1e6,
                      1) largest_mb, sum(record_count) row_count
                  FROM {TABLE}.files WHERE partition.event_ts_month >= {NEW_MONTHS[0] - 1} GROUP BY 1, 2
                      ORDER BY 2""").show()
    for a, b in MONTHS:
        for name, cond in (
            ("events", window("event_ts", a, b)),
            ("order_lines", window("order_ts", a, b)),
            ("rejects", f"batch_month = date'{a}'"),
        ):
            got = [
                tuple(
                    spark.sql(
                        f"SELECT count(*), sum(cast(xxhash64(*) AS decimal(38,0))) FROM lake.{ns}.{name} WHERE {cond}"
                    ).first()
                )
                for ns in (NS, "kloudkart")
            ]
            ok(f"{a[:7]} {name}: {got[0][0]:,} rows, same as the real table", got[0] == got[1])


def run(sql):
    t0 = time.time()
    spark.sql(sql).write.format("noop").mode("overwrite").save()
    return time.time() - t0


def scan(sql):
    """Files opened and rows read from events, from the query plan's own counters."""
    run(sql)
    time.sleep(2)
    port = sc.uiWebUrl.rsplit(":", 1)[1]
    api = f"http://localhost:{port}/api/v1/applications/{sc.applicationId}/sql?details=true&length=1000"
    last = max(json.load(urllib.request.urlopen(api)), key=lambda e: int(e["id"]))
    scans = [{m["name"]: m["value"] for m in x["metrics"]} for x in last["nodes"] if "Scan" in x["nodeName"]]
    got = [s for s in scans if "number of scanned data files" in s or "number of result data files" in s]
    assert len(got) == 1, scans
    s = got[0]
    return s.get("number of scanned data files", s.get("number of result data files")), s.get("number of output rows")


def compare():
    raw.read_products(spark, "/home/jovyan/data/history").createOrReplaceTempView("products")
    old = f"{TABLE} VERSION AS OF {json.load(open(STATE))['snapshot']}"
    layouts = {"old": old, "new": TABLE}
    days = window("event_ts", "2026-03-03", "2026-06-01")  # the last 90 days
    daily = "SELECT to_date(event_ts), event_type, count(*) FROM {t} WHERE %s GROUP BY 1, 2"
    named = (
        "SELECT to_date(e.event_ts), p.category, e.event_type, count(*) FROM (SELECT * FROM {t}) e JOIN products p "
        "ON p.product_id = e.product_id WHERE %s GROUP BY 1, 2, 3"
    )
    queries = {
        "one category, by product ids": daily % f"{days} AND product_id BETWEEN 10913 AND 11200",
        "one category, by its name": named % f"{days} AND p.category = 'Groceries'",
        "every category": named % days,
    }
    with open(f"{OUT}/partition_change.csv", "w", newline="") as f:
        out = csv.writer(f, lineterminator="\n")
        out.writerow(["question_90_days", "layout", "files_opened", "rows_read", "median_s", "min_s", "max_s"])
        for q, sql in queries.items():
            sqls = {n: sql.format(t=t) for n, t in layouts.items()}
            answers = [sorted(map(str, spark.sql(s).collect())) for s in sqls.values()]
            ok(f"{q}: {len(answers[0])} answer rows, same from both", answers[0] == answers[1] and len(answers[0]) > 0)
            seen, times = {n: scan(s) for n, s in sqls.items()}, {n: [] for n in sqls}
            for i in range(ROUNDS):
                for n in list(sqls)[:: 1 if i % 2 == 0 else -1]:
                    times[n].append(run(sqls[n]))
            for n, ts in times.items():
                row = [q, n, *seen[n], *(round(x, 2) for x in (st.median(ts), min(ts), max(ts)))]
                out.writerow(row)
                print(*row, sep=" | ", flush=True)


{"evolve": evolve, "check": check, "compare": compare}[part]()
spark.stop()
