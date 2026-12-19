"""Which stages have uneven tasks? Reads Spark's event logs; changes nothing.

    python /home/jovyan/work/experiments/skew_report.py <app name starts with> [how many latest]

For each stage with a task of 3 s or more: typical (median) and longest task, and the rows
each read. "lost" is how much sooner the stage could end if its work were spread evenly
over 4 CPUs: the stage's length minus total task time / 4.
"""

import collections
import glob
import io
import json
import statistics as st
import sys

import pyarrow as pa

want, last = sys.argv[1], int(sys.argv[2]) if len(sys.argv) > 2 else 1
found = 0
for d in sorted(glob.glob("/home/jovyan/lake/spark-events/eventlog_v2_*"), reverse=True):
    name, stages, tasks, keep = None, {}, collections.defaultdict(list), True
    for f in sorted(glob.glob(d + "/events_*"), key=lambda p: int(p.split("/events_")[1].split("_")[0])):
        for line in io.TextIOWrapper(
            io.BufferedReader(pa.CompressedInputStream(pa.OSFile(f), "zstd")), errors="replace"
        ):
            head = line[:80]
            if "ApplicationStart" in head:
                name = json.loads(line)["App Name"]
                if not name.startswith(want):
                    keep = False
                    break
            elif "StageCompleted" in head:
                i = json.loads(line)["Stage Info"]
                stages[i["Stage ID"]] = (i["Stage Name"], (i["Completion Time"] - i["Submission Time"]) / 1000)
            elif "TaskEnd" in head:
                e = json.loads(line)
                m, t = e.get("Task Metrics") or {}, e["Task Info"]
                r = m.get("Shuffle Read Metrics", {})
                tasks[e["Stage ID"]].append(
                    {
                        "s": (t["Finish Time"] - t["Launch Time"]) / 1000,
                        "rows": r.get("Total Records Read", 0) or m.get("Input Metrics", {}).get("Records Read", 0),
                        "mb": (
                            r.get("Remote Bytes Read", 0)
                            + r.get("Local Bytes Read", 0)
                            + m.get("Input Metrics", {}).get("Bytes Read", 0)
                        )
                        / 1e6,
                        "spill": m.get("Disk Bytes Spilled", 0) / 1e6,
                        "gc": m.get("JVM GC Time", 0) / 1000,
                    }
                )
        if not keep:
            break
    if not keep or not stages:
        continue
    print(f"## {name} {d.rsplit('-', 1)[1]}")
    total = 0
    for sid, (what, wall) in sorted(stages.items()):
        ts = sorted(tasks[sid], key=lambda x: x["s"])
        if not ts or ts[-1]["s"] < 3:
            continue
        med, top, work = st.median(t["s"] for t in ts), ts[-1], sum(t["s"] for t in ts)
        lost = max(0, wall - work / 4)
        total += lost
        print(
            f"  stage {sid:3} {wall:5.0f}s tasks {len(ts):3} typical {med:5.1f}s longest {top['s']:5.1f}s "
            f"({top['s'] / max(med, 0.1):4.1f}x) lost {lost:4.0f}s "
            f"rows typical {st.median(t['rows'] for t in ts):9,.0f} in longest {top['rows']:9,} "
            f"most {max(t['rows'] for t in ts):9,} spill {sum(t['spill'] for t in ts):.0f}MB "
            f"gc {sum(t['gc'] for t in ts):.0f}s  {what[:38]}"
        )
        if len(ts) <= 16:
            print("        tasks, s/MB:", " ".join(f"{t['s']:.0f}/{t['mb']:.0f}" for t in ts))
    print(f"  lost to uneven work, all stages above: {total:.0f}s")
    found += 1
    if found == last:
        break
