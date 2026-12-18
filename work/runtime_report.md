# Runtime report

*In progress. Part 1 (the Pandas baseline) is complete. Spark, tuning, file
layout and the two runtime targets are added as they are measured.*

## Target

- Full rebuild of the curated history in under 20 minutes. *First build: 63 min, not met (see below).*
- One month reprocessed in under 3 minutes, without touching other months. *First measurements: 222-268 s, not met (see below).*
- Pandas baseline: find where and why it fails, its peak memory, and the largest
  scale it survives.

## Method

- **Hardware / container spec:** pinned limits from the supplied
  `docker-compose.yml`, unchanged. Pandas: 2 CPUs, 2 GB, no swap.
- **What was timed:** container start to container exit, for
  `analyst_promo_report.py` exactly as supplied.
- **Peak memory:** the container's anonymous memory (what the program holds,
  excluding file cache), sampled about every 0.2 s. For a killed run this is the
  last reading before the kill, not the amount the script needed.
- **Runs:** stated per row. File cache was not cleared, so runs are warm.
- **How to reproduce:** generate a copy with
  `generate_history.py --cohort cohort_1 --out /home/jovyan/data/<name> --scale <s>`,
  then run `work/experiments/run_baseline.sh <name>`. Raw results are in
  `work/experiments/results/baseline_runs.csv`.

## Results

### Pandas baseline

Seconds are for the whole run. With three runs or fewer, p95 is not meaningful,
so the worst run is shown.

| Scenario | Runs | Median (s) | p95 | Worst (s) | Peak memory (MB) | Outcome |
|---|---|---|---|---|---|---|
| 2% | 3 | 114 | n/a | 118 | 1,415-1,464 | Survived, 3 of 3 |
| **2.5%** | 3 | 130 | n/a | 206 | 1,735-1,754 | **Survived, 3 of 3** |
| **3%** | 3 | 128 to kill | n/a | 242 | 1,984-2,022 | **Killed, 3 of 3** |
| 3.5% | 1 | 126 to kill | n/a | n/a | 2,027 | Killed |
| 4% | 1 | 119 to kill | n/a | n/a | 1,955 | Killed |
| 100% (107.5 million events) | 1 | 92 to kill | n/a | n/a | 2,024 | Killed |

Every killed run ended with exit code 137 and Docker's `OOMKilled = true`.

**Largest scale it survives: 2.5% of the history. It fails at 3%.**

### Spark: first full build, before any tuning

Spark at its defaults (spark-defaults.conf untouched; only the session time zone
set). `jobs/build_history.py --all` on the full history, run `2dbf0768e4b2`.

| Scenario | Runs | Median | p95 | Worst | Target met? |
|---|---|---|---|---|---|
| Full rebuild, 24 months | 1 | 3,792 s (63.2 min) | n/a | n/a | **No** (20 min) |
| One month, within the full build | 24 | 151 s | 186 s | 228 s (2026-08) | 19 of 24 months under 3 min; measured inside a full run, not on its own |

One month on its own, before tuning except where stated. Time is from the first to the last entry in
the run log, so it excludes Spark's start-up.

| Month | Run | Runs | Seconds | Target met? |
|---|---|---|---|---|
| 2026-02 | `b6ed6cb463fa` | 1 | 268 | **No** (180 s) |
| 2026-04 | `979305e19f31` | 1 | 222 | **No** |
| 2026-05 | `0300920c7f0a` | 1 | 267 | **No** |
| 2026-03, with the even write, 32 partitions and Finance's corrections | `f0ad6890f019` | 1 | 241 | **No** |

The February re-run gave identical rows in all three tables, and no other month's
files changed (`tests/test_month_rerun.sh 2026-02`).

Every month reconciled (raw = curated + rejected), and so did the whole history.
Fastest month 106 s (2025-03), slowest 228 s (2026-08). Where the time goes has not
been measured yet: Milestone 5 reads it from the event logs.

### Pandas baseline: where and why it fails

It dies while preparing the events, before it reads a single order or looks at a
single promotion. On the full history, the same loading loop was killed at file
6,662 of 9,229 with 9.3 million events held, under 9% of the total
(`pandas_load_until_killed.py`).

Memory after each step at 2% scale (`pandas_memory_profile.py`):

| Step | Memory now (MB) | Peak so far (MB) |
|---|---|---|
| Start | 106 | 106 |
| Every event file held in a list | 675 | 674 |
| `concat`, with the list still held | 1,291 | 1,340 |
| Timestamps converted | 954 | 1,340 |
| Merged with products | 1,100 | 1,532 |

Causes, all in how the script is written:

1. **It loads everything before filtering anything,** although each promotion
   only needs its own window.
2. **It reads every column.** 74% of the loaded table's memory is in columns
   the report never uses.
3. **It holds copies.** `concat` and `merge` each need the old and the new table
   at the same time.
4. **The data expands in memory.** 78 MB of event files became a 1,034 MB table,
   about 13 times larger.

## Before / after

| Query / stage | Before | After | Change |
|---|---|---|---|
| One month, May 2026: even write and 32 shuffle partitions | 320 s (246-358) | 203 s (194-215) | -36%; still above 180 s |
| The same, even write only | 320 s (246-358) | 225 s (220-248) | -30% |

Medians of three runs each, with the range in brackets, taking turns on 18 December
2026 in `lake.kloudkart_tune` (`experiments/tune_month.sh 2026-05 3`, raw results in
`results/tuning_runs.csv`). In round 1 every version gave May rows identical to the
real table.

- **Even write:** the events were written by one task (27-76 s) after a 428 MB
  shuffle (15-25 s). Now four tasks write them with no shuffle first (24-44 s). One
  99 MB file became four of about 23 MB; the effect on queries is not measured yet.
- **32 partitions instead of 200:** tasks per run fell from about 2,090 to 283.
- **Noise:** the unchanged version varied by 112 s, so small gains cannot be
  trusted from single runs.
- **Evidence:** `results/spark_ui/before_*.png` and the event logs.

## Caveats

- `tests/check_rules.py` ran out of Java memory once (18 December 2026, exit code
  52) after 7 of its 9 checks in one session. The last two passed in a fresh
  session with `--only F-08 Rejects`. The cause was not investigated.
- Full-scale memory need is an **estimate**, not a measurement: about 45-70 GB,
  extrapolated from 2% scale and from the point where the full run was killed.
- This shows that *this script* does not fit on the laptop. It does not show that
  the *job* needs a cluster. The full history is about 2.1 GB on disk, and a
  better single-machine version is tested separately.
- Run times near the memory limit varied widely (107-206 s at 2.5%), and the
  cause was not investigated.
- A first run at 2% (190 s) is excluded because the data generator was running at
  the same time. It is still in the CSV.
- Finishing is not the same as being correct: the script's logic has not been
  checked here.
