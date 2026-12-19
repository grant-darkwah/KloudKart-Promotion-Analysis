"""Tasks, shuffle, spill and CPU of finished runs, from Spark's event logs. Changes nothing.

    python /home/jovyan/work/experiments/run_evidence.py <log id> [<log id> ...]

A log id is the number at the end of a folder in /home/jovyan/lake/spark-events, also the
last part of the application ID in the history server.
"""

import collections
import glob
import io
import json
import sys

import pyarrow as pa

print(
    "log id          application               seconds stages  tasks  shuffled MB  "
    "spilled to disk MB  CPU-seconds  longest task s  adaptive"
)
for log_id in sys.argv[1:]:
    folder = glob.glob(f"/home/jovyan/lake/spark-events/eventlog_v2_*{log_id}")[0]
    c, name, start, end, adaptive = collections.Counter(), "", 0, 0, "true (default)"
    for f in glob.glob(folder + "/events_*"):
        for line in io.TextIOWrapper(
            io.BufferedReader(pa.CompressedInputStream(pa.OSFile(f), "zstd")), errors="replace"
        ):
            head = line[:80]
            if "ApplicationStart" in head:
                e = json.loads(line)
                name, start = e["App Name"], e["Timestamp"]
            elif "ApplicationEnd" in head:
                end = json.loads(line)["Timestamp"]
            elif "EnvironmentUpdate" in head:
                adaptive = dict(json.loads(line)["Spark Properties"]).get("spark.sql.adaptive.enabled", adaptive)
            elif "StageCompleted" in head:
                c["stages"] += 1
            elif "TaskEnd" in head:
                m = json.loads(line).get("Task Metrics") or {}
                c["tasks"] += 1
                c["shuffle"] += m.get("Shuffle Write Metrics", {}).get("Shuffle Bytes Written", 0)
                c["spill"] += m.get("Disk Bytes Spilled", 0)
                c["cpu"] += m.get("Executor CPU Time", 0)
                c["longest"] = max(c["longest"], m.get("Executor Run Time", 0))
    print(
        f"{log_id}  {name:24} {(end - start) / 1e3:8.0f} {c['stages']:6} {c['tasks']:6,} {c['shuffle'] / 1e6:12,.0f} "
        f"{c['spill'] / 1e6:19,.0f} {c['cpu'] / 1e9:12,.0f} {c['longest'] / 1e3:15.0f}  {adaptive}"
    )
