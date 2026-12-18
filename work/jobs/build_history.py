"""Build the curated history from the raw exports.

    # everything, month by month
    spark-submit /home/jovyan/work/jobs/build_history.py --all
    # one month only; other months are not touched
    spark-submit /home/jovyan/work/jobs/build_history.py --month 2026-03

Options: --data <folder of raw exports> (default /home/jovyan/data/history)
         --namespace <name> (default: kloudkart for the full history,
                             kloudkart_<folder> for any other copy)

Steps for each month: check files -> read -> clean -> value checks ->
reconcile -> replace the month in each table (one commit each) -> log.
A run that stops for any reason writes a 'failed' row, unless the process is
killed outright; see runbooks/recovery.md.
"""

import argparse
import os
import sys
import time
import uuid
from datetime import date
from pathlib import Path

sys.path.insert(0, "/home/jovyan/work")
from pyspark import StorageLevel  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from lib import checks, clean, contract, corrections, raw, rules as R, schemas as S, tables as T  # noqa: E402
from lib.session import get_spark  # noqa: E402

JOB = "build_history"


def parse_args():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    scope = ap.add_mutually_exclusive_group(required=True)
    scope.add_argument("--all", action="store_true", help="every month of the history")
    scope.add_argument("--month", help="one month, as YYYY-MM")
    ap.add_argument("--data", default="/home/jovyan/data/history")
    ap.add_argument("--namespace")
    args = ap.parse_args()
    folder = Path(args.data).name
    args.namespace = args.namespace or ("kloudkart" if folder == "history" else f"kloudkart_{folder.replace('.', '_')}")
    if args.month:
        m = date.fromisoformat(args.month + "-01")
        if not R.FIRST_MONTH <= m <= R.LAST_MONTH:
            ap.error(f"--month must be between {R.FIRST_MONTH:%Y-%m} and {R.LAST_MONTH:%Y-%m}")
        args.months = [m]
    else:
        args.months, m = [], R.FIRST_MONTH
        while m <= R.LAST_MONTH:
            args.months.append(m)
            m = raw.add_months(m, 1)
    return args


def build_month(spark, ns, files, month, products, wholesale, fixes, run_id):
    nxt = raw.add_months(month, 1)
    pick = lambda source: raw.files_for_month(files, source, month, R.FIRST_MONTH, R.LAST_MONTH)  # noqa: E731
    ev_paths, od_paths = pick("events"), pick("orders")
    in_month = F.col("batch_month") == F.lit(month)

    old = [p for p in ev_paths if "/year=" in p]
    new = [p for p in ev_paths if "/ingest_date=" in p]
    events = clean.judge_events(clean.unify_events(
        raw.read_files(spark, S.CLICKSTREAM_OLD, old), raw.read_files(spark, S.CLICKSTREAM_NEW, new)).where(in_month))
    old = [p for p in od_paths if Path(p).parent.name.split("=")[1] < S.ORDERS_NEW_FROM]
    new = [p for p in od_paths if Path(p).parent.name.split("=")[1] >= S.ORDERS_NEW_FROM]
    lines = clean.judge_orders(clean.unify_orders(
        raw.read_files(spark, S.ORDERS_OLD, old), raw.read_files(spark, S.ORDERS_NEW, new)).where(in_month), wholesale)
    lines = corrections.apply_to(lines, fixes)  # F-05: in the same commit as the month

    events = events.persist(StorageLevel.MEMORY_AND_DISK)
    lines = lines.persist(StorageLevel.MEMORY_AND_DISK)
    try:
        checks.check_events(events, products, month)
        checks.check_orders(lines, products, month)

        counts = {}
        for name, df in (("events", events), ("orders", lines)):
            counts[name] = {r.reason or "curated": r.n for r in
                            df.groupBy(F.col("reject_reason").alias("reason")).agg(F.count("*").alias("n")).collect()}
        read = sum(sum(c.values()) for c in counts.values())
        curated = sum(c.get("curated", 0) for c in counts.values())
        rejected = read - curated

        def rejects_of(df, source, key, ts):
            payload = [c for c in df.columns if c not in ("reject_reason", "batch_month")]
            return df.where("reject_reason IS NOT NULL").select(
                F.lit(source).alias("source"), "reject_reason", "batch_month", key.alias("row_key"),
                F.col(ts).alias("row_ts"), "source_file", F.to_json(F.struct(*payload)).alias("raw_record"))

        rejects = rejects_of(events, "events", F.col("event_id"), "event_ts").unionByName(
            rejects_of(lines, "orders", F.concat_ws(":", "order_id", "line_no"), "order_ts"))
        ev_cols = [c.name for c in spark.table(f"lake.{ns}.events").schema]
        od_cols = [c.name for c in spark.table(f"lake.{ns}.order_lines").schema]

        snapshots = {}
        for table, df in ((f"lake.{ns}.events", events.where("reject_reason IS NULL").select(*ev_cols)),
                          (f"lake.{ns}.order_lines", lines.where("reject_reason IS NULL").select(*od_cols)),
                          (f"lake.{ns}.rejects", rejects)):
            T.replace_month(df, table, month, nxt, run_id)
            snapshots[table.split(".")[-1]] = T.current_snapshot(spark, table)
    finally:
        events.unpersist()
        lines.unpersist()
    return read, curated, rejected, {"counts": counts, "snapshots": snapshots,
                                     "files_read": {"events": len(ev_paths), "orders": len(od_paths)}}


def reconcile_all(spark, ns, files):
    """Every raw row, counted from the file footers, is now curated or rejected exactly once."""
    raw_rows = {s: sum(f.rows for f in files if f.source == s) for s in ("events", "orders")}
    got = {"events": spark.table(f"lake.{ns}.events").count(), "orders": spark.table(f"lake.{ns}.order_lines").count()}
    rej = {r.source: r.n for r in spark.sql(f"SELECT source, count(*) n FROM lake.{ns}.rejects GROUP BY 1").collect()}
    result = {s: {"raw": raw_rows[s], "curated": got[s], "rejected": rej.get(s, 0),
                  "difference": raw_rows[s] - got[s] - rej.get(s, 0)} for s in raw_rows}
    return result


def main():
    args = parse_args()
    ns, run_id = args.namespace, uuid.uuid4().hex[:12]
    spark = get_spark(f"{JOB}-{args.month or 'all'}")
    # 32 pieces per shuffle, not Spark's 200: a month is too small for 200 (runtime_report.md).
    # Set here, not in session.py: whole-history queries still need the smaller pieces.
    spark.conf.set("spark.sql.shuffle.partitions", os.environ.get("KK_SHUFFLE_PARTITIONS", "32"))
    T.create_tables(spark, ns)
    started = time.time()
    scope = args.month or "all"
    T.log(spark, ns, run_id, JOB, "started", message=f"scope={scope} data={args.data}")
    print(f"run {run_id}: {scope} from {args.data} into lake.{ns}", flush=True)
    try:
        files = contract.check_raw_files(args.data)
        products = spark.read.schema(S.PRODUCTS).parquet(str(Path(args.data, "reference/products.parquet"))).cache()
        wholesale = {r.customer_id for r in spark.table(f"lake.{ns}.wholesale_customers").collect()}
        fixes = corrections.usable(spark, args.data).cache()
        for month in args.months:
            t0 = time.time()
            read, curated, rejected, details = build_month(spark, ns, files, month, products, wholesale, fixes, run_id)
            details["seconds"] = round(time.time() - t0, 1)
            T.log(spark, ns, run_id, JOB, "month_done", month, read, curated, rejected, details)
            print(f"  {month:%Y-%m}: read {read:,}  curated {curated:,}  rejected {rejected:,}  "
                  f"({details['seconds']}s)  {details['counts']}", flush=True)
        details = {"seconds": round(time.time() - started, 1)}
        if args.all:
            details["reconciliation"] = rec = reconcile_all(spark, ns, files)
            print(f"reconciliation: {rec}", flush=True)
            bad = {s: r for s, r in rec.items() if r["difference"]}
            if bad:
                raise contract.ContractError(f"STOPPED: raw rows do not reconcile with the tables: {bad}")
        T.log(spark, ns, run_id, JOB, "succeeded", details=details)
        print(f"run {run_id} succeeded in {details['seconds']}s", flush=True)
    except Exception as e:
        T.log(spark, ns, run_id, JOB, "failed", message=f"{type(e).__name__}: {e}"[:4000])
        print(f"\nrun {run_id} FAILED: {e}", file=sys.stderr, flush=True)
        sys.exit(1)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
