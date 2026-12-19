"""Where did a job's time go? Reads Spark's event logs.

    python /home/jovyan/work/experiments/stage_report.py <app name starts with> [how many latest] [stages to list]

For each run: wall time, time with no stage running, CPU used, then a timeline.
"""

import collections
import glob
import io
import json
import sys

import pyarrow as pa

want, last, top = (
    sys.argv[1],
    int(sys.argv[2]) if len(sys.argv) > 2 else 1,
    int(sys.argv[3]) if len(sys.argv) > 3 else 12,
)
found = 0
for d in sorted(glob.glob("/home/jovyan/lake/spark-events/eventlog_v2_*"), reverse=True):
    name, start, end, stages, tasks, keep = None, 0, 0, {}, collections.defaultdict(collections.Counter), True
    for f in sorted(glob.glob(d + "/events_*"), key=lambda p: int(p.split("/events_")[1].split("_")[0])):
        for line in io.TextIOWrapper(
            io.BufferedReader(pa.CompressedInputStream(pa.OSFile(f), "zstd")), errors="replace"
        ):
            head = line[:80]
            if "ApplicationStart" in head:
                e = json.loads(line)
                name, start = e["App Name"], e["Timestamp"]
                if not name.startswith(want):
                    keep = False
                    break
            elif "ApplicationEnd" in head:
                end = json.loads(line)["Timestamp"]
            elif "StageCompleted" in head:
                i = json.loads(line)["Stage Info"]
                stages[i["Stage ID"]] = (
                    i["Submission Time"],
                    i["Completion Time"],
                    i["Number of Tasks"],
                    i["Stage Name"][:45],
                )
            elif "TaskEnd" in head:
                e = json.loads(line)
                m = e.get("Task Metrics") or {}
                c = tasks[e["Stage ID"]]
                c["run"] += m.get("Executor Run Time", 0)
                c["cpu"] += m.get("Executor CPU Time", 0) / 1e6
                c["longest"] = max(c["longest"], m.get("Executor Run Time", 0))
                c["shuffle"] += m.get("Shuffle Write Metrics", {}).get("Shuffle Bytes Written", 0)
        if not keep:
            break
    if not keep or not name or not stages:
        continue
    busy, at, gaps = 0, start, []
    for a, b, *_ in sorted(stages.values()):
        if a > at:
            gaps.append((a - at, at))
        busy += max(0, b - max(a, at))
        at = max(at, b)
    gaps.append((end - at, at))
    cpu = sum(c["cpu"] for c in tasks.values())
    print(
        f"\n## {name} {d[-13:]}: wall {(end - start) / 1e3:.0f}s, "
        f"no stage running {(end - start - busy) / 1e3:.0f}s, CPU {cpu / 1e3:.0f}s"
    )
    print(
        "   longest gaps:",
        ", ".join(f"{g / 1e3:.0f}s at {(t - start) / 1e3:.0f}s" for g, t in sorted(gaps, reverse=True)[:4]),
    )
    for s, (a, b, n, label) in sorted(
        sorted(stages.items(), key=lambda x: x[1][0] - x[1][1])[:top], key=lambda x: x[1][0]
    ):
        c = tasks[s]
        if c["run"] > 1500:
            print(
                f"   {(a - start) / 1e3:5.0f}s +{(b - a) / 1e3:4.0f}s  stage {s:3} tasks {n:4} "
                f"longest {c['longest'] / 1e3:3.0f}s cpu {c['cpu'] / 1e3:4.0f}s "
                f"shuffle {c['shuffle'] / 1e6:4.0f}MB  {label}"
            )
    found += 1
    if found == last:
        break
