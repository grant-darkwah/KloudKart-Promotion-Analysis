"""Look after the curated tables. No row changes; every step shows before and after.

    spark-submit /home/jovyan/work/jobs/maintain_tables.py --namespace kloudkart --steps look
    spark-submit /home/jovyan/work/jobs/maintain_tables.py --namespace kloudkart --steps compact,expire,orphans

Steps:
  look     show the state and what the other steps would do; changes nothing
  compact  events: rewrite months in an old layout, or with extra files, into one file per
           product group sorted by time (one commit a month). Others: merge small files
  expire   forget old versions (--keep-days, --keep-last). Tagged versions are always kept.
           You can no longer roll back to a forgotten version
  orphans  delete files that no version uses, older than --orphan-hours (at least 24)

Do not run it while another job is writing: the catalog allows one writer.
"""

import argparse
import sys
import time

sys.path.insert(0, "/home/jovyan/work")
from lib import job, month  # noqa: E402
from lib import maintenance as M
from lib.session import get_spark  # noqa: E402

JOB, STEPS = "maintain_tables", ["look", "compact", "expire", "orphans"]


def parse_args():
    """Command-line options, refusing any that could harm the tables."""
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--namespace", required=True)
    ap.add_argument("--steps", required=True, help="comma-separated")
    ap.add_argument("--keep-days", type=float, default=30)
    ap.add_argument("--keep-last", type=int, default=5)
    ap.add_argument("--orphan-hours", type=int, default=72)
    args = ap.parse_args()
    args.steps = args.steps.split(",")
    if not set(args.steps) <= set(STEPS):
        ap.error(f"--steps must be from {STEPS}")
    if args.orphan_hours < 24:
        ap.error("--orphan-hours must be at least 24: a younger file may belong to a write still running")
    if args.keep_last < 1 or args.keep_days < 0:
        ap.error("--keep-last must be at least 1 and --keep-days at least 0")
    return args


def look(spark, table, args):
    """Say what the other steps would do. Changes nothing."""
    if table.endswith(".events"):
        todo = M.months_to_compact(spark, table)
        print(f"    would compact {len(todo)} months: {', '.join(f'{m:%Y-%m}' for m in todo)}", flush=True)
    found = M.orphans(spark, table, args.orphan_hours, delete=False)
    print(f"    files no version uses, older than {args.orphan_hours} h: {len(found)} {found[:3]}", flush=True)


def compact(spark, table, args):
    """Rewrite old layouts and merge small files."""
    if not table.endswith(".events"):
        print(f"    {M.compact_small(spark, table)}", flush=True)
        return
    for m in M.months_to_compact(spark, table):
        t0 = time.time()
        r = M.compact_events(spark, table, m)
        print(
            f"    {m:%Y-%m}: {r['rewritten_data_files_count']} files -> {r['added_data_files_count']} "
            f"in {time.time() - t0:.0f}s",
            flush=True,
        )


def expire(spark, table, args):
    """Forget old versions, keeping the newest and every tagged one."""
    print(f"    {M.expire(spark, table, args.keep_days, args.keep_last)}", flush=True)


def orphans(spark, table, args):
    """Delete files no version uses."""
    print(f"    deleted {len(M.orphans(spark, table, args.orphan_hours, delete=True))} files", flush=True)


def main():
    args = parse_args()
    spark = get_spark(f"{JOB}-{args.namespace}")
    month.configure(spark)
    with job.logged_run(
        spark,
        args.namespace,
        JOB,
        f"steps={','.join(args.steps)} keep_days={args.keep_days} "
        f"keep_last={args.keep_last} orphan_hours={args.orphan_hours}",
    ) as run:
        for name in M.TABLES:
            table = f"lake.{args.namespace}.{name}"
            tagged, before = M.tags(spark, table), M.stats(spark, table)
            print(f"{table}: {before}, tags {sorted(t for t, _ in tagged)}", flush=True)
            run.details[name] = {"start": before}
            for step in args.steps:
                t0 = time.time()
                print(f"  {step}", flush=True)
                {"look": look, "compact": compact, "expire": expire, "orphans": orphans}[step](spark, table, args)
                after = M.stats(spark, table)
                if after["rows"] != before["rows"] or M.tags(spark, table) != tagged:
                    raise RuntimeError(f"STOPPED: {step} changed the rows or tags of {table}: {before} -> {after}")
                run.details[name][step] = {**after, "seconds": round(time.time() - t0, 1)}
                print(f"    after: {run.details[name][step]}", flush=True)


if __name__ == "__main__":
    main()
