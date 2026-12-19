"""Group an existing events table by month and product group (ADR-004), without rewriting history.

    spark-submit /home/jovyan/work/jobs/group_events_by_product.py --namespace kloudkart

Checks that the table still has exactly the same files and snapshot afterwards. Safe to
run again: it does nothing to a table that is already grouped this way. Months move to the
new layout when they are next rebuilt or compacted.
"""

import argparse
import sys

sys.path.insert(0, "/home/jovyan/work")
from lib import job  # noqa: E402
from lib import tables as T
from lib.session import get_spark  # noqa: E402

JOB = "group_events_by_product"


def state(spark, table):
    """The files in use and the current version, to show that neither changes."""
    files = {tuple(r) for r in spark.sql(f"SELECT file_path, record_count FROM {table}.files").collect()}
    return files, T.current_snapshot(spark, table)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--namespace", required=True)
    ns = ap.parse_args().namespace
    spark = get_spark(f"{JOB}-{ns}")
    table = f"lake.{ns}.events"
    with job.logged_run(spark, ns, JOB, f"table={table}") as run:
        before = state(spark, table)
        changed = T.group_events_by_product(spark, ns)
        after = state(spark, table)
        if before != after:
            raise RuntimeError(f"STOPPED: the files or snapshot of {table} changed")
        files, snapshot = after
        run.details = {"changed": changed, "files": len(files), "rows": sum(n for _, n in files), "snapshot": snapshot}
        print(f"{table}: {run.details}; same files and snapshot as before", flush=True)
        spark.sql(f"DESCRIBE {table}").where("col_name like 'Part%'").show(truncate=False)


if __name__ == "__main__":
    main()
