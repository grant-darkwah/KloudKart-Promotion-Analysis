"""Did the last runs finish? Read-only: safe to run at any time.

    spark-submit /home/jovyan/work/jobs/run_status.py [--namespace kloudkart] [--runs 5]

For each recent run: its scope, the months it finished, and how it ended.
A run that 'started' but has no 'succeeded' or 'failed' row was killed or is
still running: check for a live process before doing anything else.
"""

import argparse
import sys

sys.path.insert(0, "/home/jovyan/work")
from lib.session import get_spark  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--namespace", default="kloudkart")
ap.add_argument("--runs", type=int, default=5)
args = ap.parse_args()
spark = get_spark("run-status")
spark.sparkContext.setLogLevel("ERROR")
ns = args.namespace

print(f"\nLatest {args.runs} runs in lake.{ns}:")
spark.sql(f"""
    SELECT run_id, min(at) AS started,
           max_by(step, at) AS last_step,
           CASE WHEN count_if(step = 'succeeded') > 0 THEN 'SUCCEEDED'
                WHEN count_if(step = 'failed') > 0 THEN 'FAILED'
                ELSE 'NO END RECORDED: still running, or killed' END AS outcome,
           any_value(message) FILTER (WHERE step = 'started') AS scope,
           count_if(step = 'month_done') AS months_done,
           array_join(transform(array_sort(collect_list(month) FILTER (WHERE step = 'month_done')),
                                m -> date_format(m, 'yyyy-MM')), ' ') AS months_finished,
           max(at) AS last_activity
    FROM lake.{ns}.run_log GROUP BY run_id ORDER BY started DESC LIMIT {args.runs}
""").show(truncate=60, vertical=True)

failed = spark.sql(f"""SELECT run_id, message FROM lake.{ns}.run_log WHERE step = 'failed' AND run_id IN
                       (SELECT run_id FROM lake.{ns}.run_log GROUP BY run_id ORDER BY min(at) DESC LIMIT {args.runs})
                       ORDER BY at DESC LIMIT 1""").first()
if failed:
    print(f"Most recent failure among these runs ({failed.run_id}):\n{failed.message}\n")

print("Version of each table in use now (run-id links it to the run above; maintenance leaves it NULL):")
for t in ("events", "order_lines", "rejects"):
    spark.sql(f"""SELECT '{t}' AS table, snapshot_id, committed_at, operation,
                         summary['run-id'] AS run_id, summary['added-records'] AS added_rows,
                         summary['deleted-records'] AS deleted_rows
                  FROM lake.{ns}.{t}.snapshots
                  WHERE snapshot_id = (SELECT snapshot_id FROM lake.{ns}.{t}.refs WHERE name = 'main')""").show(
        truncate=False
    )
spark.stop()
