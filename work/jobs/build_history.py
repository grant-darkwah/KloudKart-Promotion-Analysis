"""Build the curated history from the raw exports.

    # everything, month by month
    spark-submit /home/jovyan/work/jobs/build_history.py --all
    # one month only; other months are not touched
    spark-submit /home/jovyan/work/jobs/build_history.py --month 2026-03

Options: --data <folder of raw exports> (default /home/jovyan/data/history)
         --namespace <name> (default: kloudkart for the full history,
                             kloudkart_<folder> for any other copy)
         --accept-less-data "<why>"  build even if raw data is missing or a month
                             would lose rows. The reason is logged

Steps for each month: check files -> read -> clean -> value checks ->
check no rows would be lost -> replace the month in each table (one commit each) -> log.
A run that stops for any reason writes a 'failed' row, unless the process is
killed outright; see runbooks/recovery.md. The work itself is in lib/month.py.
"""

import argparse
import sys
import time
from datetime import date
from pathlib import Path

sys.path.insert(0, "/home/jovyan/work")
from lib import contract, corrections, job, raw  # noqa: E402
from lib import month as M
from lib import rules as R
from lib import tables as T
from lib.session import get_spark  # noqa: E402

JOB = "build_history"


def parse_args():
    """Command-line options, with --all or --month turned into a list of months."""
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    scope = ap.add_mutually_exclusive_group(required=True)
    scope.add_argument("--all", action="store_true", help="every month of the history")
    scope.add_argument("--month", help="one month, as YYYY-MM")
    ap.add_argument("--data", default="/home/jovyan/data/history")
    ap.add_argument("--namespace")
    ap.add_argument("--accept-less-data", metavar="WHY")
    args = ap.parse_args()
    if args.accept_less_data is not None and not args.accept_less_data.strip():
        ap.error("--accept-less-data needs a reason")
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


def main():
    args = parse_args()
    ns, scope = args.namespace, args.month or "all"
    spark = get_spark(f"{JOB}-{scope}")
    M.configure(spark)
    T.create_tables(spark, ns)
    started = time.time()
    with job.logged_run(
        spark,
        ns,
        JOB,
        f"scope={scope} data={args.data}"
        + (f" accepted less data: {args.accept_less_data}" if args.accept_less_data else ""),
    ) as run:
        print(f"run {run.id}: {scope} from {args.data} into lake.{ns}", flush=True)
        files = contract.check_raw_files(args.data)
        if not args.accept_less_data:
            contract.check_deliveries(files, args.months)
        products = raw.read_products(spark, args.data).cache()
        wholesale = {r.customer_id for r in spark.table(f"lake.{ns}.wholesale_customers").collect()}
        fixes = corrections.usable(spark, args.data).cache()
        corrected = corrections.started(spark, f"lake.{ns}.order_lines")
        if not corrected:
            fixes = fixes.where("false")  # keep a "before" version; apply_corrections.py tags it first
        for month in args.months:
            t0 = time.time()
            read, curated, rejected, details = M.build_month(
                spark, ns, files, month, products, wholesale, fixes, run.id, accept_less=bool(args.accept_less_data)
            )
            details["seconds"] = round(time.time() - t0, 1)
            T.log(spark, ns, run.id, JOB, "month_done", month, read, curated, rejected, details)
            print(
                f"  {month:%Y-%m}: read {read:,}  curated {curated:,}  rejected {rejected:,}  "
                f"({details['seconds']}s)  {details['counts']}",
                flush=True,
            )
        run.details = {"seconds": round(time.time() - started, 1), "finance_corrections": corrected}
        if args.all:
            run.details["reconciliation"] = rec = M.reconcile_all(spark, ns, files)
            print(f"reconciliation: {rec}", flush=True)
            bad = {s: r for s, r in rec.items() if r["difference"]}
            if bad:
                raise contract.ContractError(f"STOPPED: raw rows do not reconcile with the tables: {bad}")
    print(f"run {run.id} succeeded in {run.details['seconds']}s", flush=True)
    if not corrected:
        print(
            "NEXT: Finance's corrections are NOT in these tables yet. Run jobs/apply_corrections.py "
            "before using any figure.",
            flush=True,
        )


if __name__ == "__main__":
    main()
