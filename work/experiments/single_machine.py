"""The full rebuild on one machine without Spark: same raw files, same rules, plain Parquet out (experiment only).

    python /home/jovyan/work/experiments/single_machine.py --all
    python /home/jovyan/work/experiments/single_machine.py --month 2026-02 --threads 2 --memory 1200MB

Same steps as jobs/build_history.py: check every raw file -> clean -> value checks ->
write the month. The rules' values come from lib/rules.py; only the engine differs.
Check the rows with tests/check_single_machine.py.
"""

import argparse
import csv
import json
import resource
import shutil
import sys
import time
from datetime import date, datetime, timezone
from pathlib import Path

# lib/ names Spark types in its schemas, so Spark's Python files must be importable. No Spark is started.
sys.path[:0] = [
    "/home/jovyan/work",
    "/home/jovyan/work/.tools",
    "/usr/local/spark/python",
    *map(str, Path("/usr/local/spark/python/lib").glob("py4j-*.zip")),
]
import duckdb  # noqa: E402

from lib import contract, raw  # noqa: E402
from lib import rules as R
from lib import schemas as S

EVENT_COLUMNS = """event_id, session_id, customer_id, product_id, event_type, event_ts, price_ghs, device, city,
    referrer, order_id, app_version, platform, raw_event_type, source_file"""
ORDER_COLUMNS = """order_id, line_no, customer_id, product_id, quantity, unit_price_ghs, discount_ghs, promo_code,
    order_ts, order_ts_recorded, order_ts_adjusted, channel, city, status, is_wholesale, raw_customer_id,
    export_date, exported_at, source_file"""
PERIOD = "{0} >= TIMESTAMP '" + R.HISTORY_START + "' AND {0} < TIMESTAMP '" + R.HISTORY_END + "'"
BATCH = f"greatest(DATE '{R.FIRST_MONTH}', least(DATE '{R.LAST_MONTH}', date_trunc('month', {{0}})::DATE))"


def sql_list(items):
    return ", ".join("'" + str(i).replace("'", "''") + "'" for i in items)


def case(column, mapping):
    return f"CASE {column} " + " ".join(f"WHEN '{k}' THEN '{v}'" for k, v in mapping.items()) + " END"


def source(paths, columns, root):
    """Read files already checked against their schema; nothing at all if there are none."""
    return (
        f"SELECT {columns}, substr(filename, {len(root) + 2}) AS source_file "
        f"FROM read_parquet([{sql_list(paths)}], filename = true, hive_partitioning = false)"
    )


def load_events(con, paths, root, month):
    common = "event_id, session_id, product_id, device, city, referrer, order_id, event_type AS raw_event_type"
    parts = []
    old, new = [p for p in paths if "/year=" in p], [p for p in paths if "/ingest_date=" in p]
    if old:
        parts.append(
            source(
                old,
                f"""{common}, customer_id, {case("event_type", R.OLD_EVENT_TYPES)} AS event_type, event_ts,
            price_ghs::DECIMAL(12,2) AS price_ghs, NULL::VARCHAR AS app_version, 'old' AS platform""",
                root,
            )
        )
    if new:
        parts.append(
            source(
                new,
                f"""{common}, nullif(customer_id, 0) AS customer_id,
                    {case("event_type", R.NEW_EVENT_TYPES)} AS event_type,
            event_ts AT TIME ZONE 'UTC' AS event_ts,
                (price_pesewas::DECIMAL(14,0) * 0.01::DECIMAL(3,2))::DECIMAL(12,2) AS price_ghs,
            app_version, 'new' AS platform""",
                root,
            )
        )
    con.execute(f"""CREATE OR REPLACE TEMP TABLE ev AS SELECT *, {BATCH.format("event_ts")} AS batch_month
                    FROM ({" UNION ALL BY NAME ".join(parts)}) WHERE {BATCH.format("event_ts")} = DATE '{month}'""")
    content = EVENT_COLUMNS.replace(", source_file", "")
    con.execute(
        "CREATE OR REPLACE TEMP TABLE repeated AS SELECT hash(event_id) AS k FROM ev GROUP BY 1 HAVING count(*) > 1"
    )
    con.execute(f"""CREATE OR REPLACE TEMP TABLE copies AS
        SELECT rid, CASE WHEN copy > 1 AND h = first_h THEN 'repeat_delivery' WHEN copy > 1
            THEN 'conflicting_repeat' END AS reason
        FROM (SELECT rid, h, row_number() OVER w AS copy, first_value(h) OVER w AS first_h
              FROM (SELECT rowid AS rid, event_id, source_file, hash({content}) AS h FROM ev
                  WHERE hash(event_id) IN (SELECT k FROM repeated))
              WINDOW w AS (PARTITION BY event_id ORDER BY source_file)) WHERE copy > 1""")
    con.execute(f"""CREATE OR REPLACE TEMP VIEW events AS SELECT ev.*,
        CASE WHEN NOT ({PERIOD.format("event_ts")}) THEN 'outside_history_period' ELSE reason END AS reject_reason
        FROM ev LEFT JOIN copies ON ev.rowid = copies.rid""")


def load_orders(con, paths, root, month, wholesale):
    common = """order_id, line_no, customer_id::VARCHAR AS raw_customer_id, product_id, quantity, unit_price_ghs,
        discount_ghs,
                promo_code, order_ts AS order_ts_recorded, channel, city, status, exported_at"""
    old = [p for p in paths if Path(p).parent.name.split("=")[1] < S.ORDERS_NEW_FROM]
    new = [p for p in paths if p not in old]
    parts = []
    if old:
        parts.append(source(old, f"{common}, customer_id", root))
    if new:
        parts.append(
            source(
                new,
                f"""{common}, CASE WHEN regexp_matches(customer_id, '^C[0-9]+$')
                                     THEN substr(customer_id, 2)::BIGINT END AS customer_id""",
                root,
            )
        )
    con.execute(f"""CREATE OR REPLACE TEMP TABLE lines AS
        WITH a AS (SELECT *, regexp_extract(source_file, 'export_date=([0-9-]+)', 1)::DATE AS export_date
                   FROM ({" UNION ALL BY NAME ".join(parts)})),
             b AS (SELECT *, channel = 'app' AND export_date BETWEEN DATE '{R.APP_CLOCK_FIRST_EXPORT}'
                 AND DATE '{R.APP_CLOCK_LAST_EXPORT}'
                          AS order_ts_adjusted FROM a),
             c AS (SELECT *, CASE WHEN order_ts_adjusted THEN order_ts_recorded - INTERVAL 1 HOUR
                 ELSE order_ts_recorded END AS order_ts FROM b),
             d AS (SELECT *, {BATCH.format("order_ts")} AS batch_month FROM c),
             e AS (SELECT *, customer_id IN ({", ".join(map(str, wholesale))}) AS is_wholesale,
                          CASE WHEN NOT ({PERIOD.format("order_ts")}) THEN 'outside_history_period'
                               WHEN row_number() OVER (PARTITION BY order_id, line_no ORDER BY export_date DESC,
                                   source_file DESC) > 1
                               THEN 'superseded_by_later_export' END AS reject_reason
                   FROM d WHERE batch_month = DATE '{month}')
        SELECT e.* REPLACE (CASE WHEN e.reject_reason IS NULL THEN coalesce(f.correct_discount_ghs, e.discount_ghs)
            ELSE e.discount_ghs END
                            ::DECIMAL(12,2) AS discount_ghs)
        FROM e LEFT JOIN fixes f USING (order_id, line_no)""")


def check_values(con, month):
    """The same stops as lib/checks.py."""
    lo, hi = R.EVENT_PRICE_RATIO
    checks = {
        "events": (
            "events",
            f"""count(*) FILTER (event_type IS NULL), count(*) FILTER (event_id IS NULL OR session_id IS NULL
                OR event_ts IS NULL),
            count(*) FILTER (e.product_id IS NOT NULL AND p.product_id IS NULL),
                count(*) FILTER (e.product_id IS NOT NULL AND price_ghs IS NULL),
            count(*) FILTER (price_ghs <> 0 AND (price_ghs::DOUBLE / list_price_ghs < {lo}
                OR price_ghs::DOUBLE / list_price_ghs > {hi} + 0.005)),
            count(*) FILTER (event_type = 'purchase' AND order_id IS NULL)""",
        ),
        "orders": (
            "lines",
            f"""count(*) FILTER (order_id IS NULL OR line_no IS NULL OR order_ts_recorded IS NULL),
                count(*) FILTER (customer_id IS NULL),
            count(*) FILTER (p.product_id IS NULL), count(*) FILTER (NOT coalesce(quantity > 0, false)),
            count(*) FILTER (unit_price_ghs IS NULL OR unit_price_ghs <> 0
                AND abs(unit_price_ghs::DOUBLE / list_price_ghs - 1) > 0.005),
            count(*) FILTER (discount_ghs IS NULL OR discount_ghs < 0 OR discount_ghs > quantity * unit_price_ghs),
            count(*) FILTER (NOT coalesce(status IN ({sql_list(R.ORDER_STATUSES)}), false)),
            count(*) FILTER (NOT coalesce(channel IN ({sql_list(R.ORDER_CHANNELS)}), false))""",
        ),
    }
    for what, (table, counts) in checks.items():
        failed = con.execute(
            f"SELECT {counts} FROM {table} e LEFT JOIN products p ON e.product_id = p.product_id"
        ).fetchone()
        if any(failed):
            raise contract.ContractError(
                f"STOPPED: {what} for {month} failed value checks {failed}. Nothing was written."
            )


def write(con, out, month):
    tables = {
        "events": f"SELECT {EVENT_COLUMNS} FROM events WHERE reject_reason IS NULL",
        "order_lines": f"SELECT {ORDER_COLUMNS} FROM lines WHERE reject_reason IS NULL",
        "rejects": """SELECT 'events' AS source, reject_reason, batch_month, event_id AS row_key, event_ts AS row_ts,
            source_file,
                                   to_json(events)::VARCHAR AS raw_record FROM events WHERE reject_reason IS NOT NULL
                            UNION ALL SELECT 'orders', reject_reason, batch_month, order_id || ':' || line_no,
                                order_ts, source_file,
                                   to_json(lines)::VARCHAR FROM lines WHERE reject_reason IS NOT NULL""",
    }
    for name, query in tables.items():
        target = Path(out, name, f"{month:%Y-%m}.parquet")
        target.parent.mkdir(parents=True, exist_ok=True)
        con.execute(f"COPY ({query}) TO '{target}.tmp' (FORMAT parquet, COMPRESSION zstd)")
        Path(f"{target}.tmp").rename(target)  # readers never see half a file


def main():
    ap = argparse.ArgumentParser()
    scope = ap.add_mutually_exclusive_group(required=True)
    scope.add_argument("--all", action="store_true")
    scope.add_argument("--month", nargs="+")
    ap.add_argument("--data", default="/home/jovyan/data/history")
    ap.add_argument("--out", default="/home/jovyan/lake/experiments/single_machine")
    ap.add_argument("--threads", type=int, default=4)
    ap.add_argument("--memory", default="4GB", help="DuckDB's own limit; it uses disk beyond it")
    ap.add_argument("--label", default="")
    args = ap.parse_args()
    months = [date.fromisoformat(m + "-01") for m in args.month or []]
    if args.all:
        months = [raw.add_months(R.FIRST_MONTH, i) for i in range(24)]
    t0 = time.time()
    files = contract.check_raw_files(args.data)
    checked = time.time() - t0
    print(f"checked {len(files):,} raw files in {checked:.0f}s", flush=True)
    spill = Path(args.out, "_spill")
    con = duckdb.connect(
        config={
            "threads": args.threads,
            "memory_limit": args.memory,
            "temp_directory": str(spill),
            "preserve_insertion_order": False,
        }
    )
    con.execute("SET TimeZone = 'UTC'")
    con.execute(
        f"CREATE TEMP TABLE products AS SELECT product_id, list_price_ghs FROM '{args.data}/reference/products.parquet'"
    )
    # Finance's list, one row per order line. Its own checks are in lib/corrections.py and are not repeated here.
    con.execute(f"""CREATE TEMP TABLE fixes AS SELECT DISTINCT order_id, line_no::INT AS line_no,
        correct_discount_ghs::DECIMAL(12,2) AS correct_discount_ghs
                    FROM read_csv('{args.data}/corrections/finance_corrections.csv', header = true,
                        all_varchar = true)""")
    totals, month_s = {}, []
    for month in months:
        t = time.time()
        pick = lambda s: raw.files_for_month(files, s, month, R.FIRST_MONTH, R.LAST_MONTH)  # noqa: B023, E731
        load_events(con, pick("events"), args.data, month)
        load_orders(con, pick("orders"), args.data, month, [w[0] for w in R.WHOLESALE_CUSTOMERS])
        check_values(con, month)
        counts = {
            f"{s}:{r or 'curated'}": n
            for s, r, n in con.execute(
                "SELECT 'events', reject_reason, count(*) FROM events GROUP BY 2 "
                "UNION ALL SELECT 'orders', reject_reason, count(*) FROM lines GROUP BY 2"
            ).fetchall()
        }
        write(con, args.out, month)
        for k, n in counts.items():
            totals[k] = totals.get(k, 0) + n
        month_s.append(time.time() - t)
        print(f"  {month:%Y-%m}: {month_s[-1]:.1f}s  {counts}", flush=True)
    con.close()
    shutil.rmtree(spill, ignore_errors=True)
    if args.all:
        for s in ("events", "orders"):
            want, got = (
                sum(f.rows for f in files if f.source == s),
                sum(n for k, n in totals.items() if k.startswith(s)),
            )
            print(f"reconciliation {s}: raw {want:,}, curated + rejected {got:,}, difference {want - got}")
            if want != got:
                raise contract.ContractError("STOPPED: raw rows do not reconcile")
    use, kids = resource.getrusage(resource.RUSAGE_SELF), resource.getrusage(resource.RUSAGE_CHILDREN)
    row = {
        "finished": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "label": args.label,
        "data": args.data,
        "months": len(months),
        "threads": args.threads,
        "memory": args.memory,
        "seconds": round(time.time() - t0, 1),
        "check_s": round(checked, 1),
        "slowest_month_s": round(max(month_s), 1),
        "cpu_s": round(use.ru_utime + use.ru_stime + kids.ru_utime + kids.ru_stime),
        "peak_mb": round(use.ru_maxrss / 1024),
    }
    print(json.dumps(row))
    log = Path("/home/jovyan/work/experiments/results/single_machine_runs.csv")
    with open(log, "a", newline="") as f:
        w = csv.DictWriter(f, row, lineterminator="\n")
        if f.tell() == 0:
            w.writeheader()
        w.writerow(row)


if __name__ == "__main__":
    main()
