# Runtime report

*The Pandas baseline, the two runtime targets, file layout, the partition change and the
scale tests are measured.*

## Target

- Full rebuild of the curated history in under 20 minutes. **Not met: 51 min** after tuning, 63 min before.
- One month reprocessed in under 3 minutes, without touching other months. **Met in most runs,
  with little room.** Before the partition change: 133-165 s of processing in 8 runs over 5 months.
  After it: 126-202 s in 8 runs over 3 months, **3 of them over 180 s** (184 s April, 202 s
  March in a drill rehearsal, 185 s May). With Spark's start-up: 140-235 s.
- Pandas baseline: find where and why it fails, its peak memory, and the largest
  scale it survives.

## Method

- **Hardware / container spec:** pinned limits from the supplied
  `docker-compose.yml`, unchanged. Pandas: 2 CPUs, 2 GB, no swap.
  Spark: 4 CPUs, 6 GB. Both run under WSL2 on a laptop with an Intel i7-6820HQ
  (4 physical cores, 8 threads).
- **What was timed:** Pandas: container start to container exit, for
  `analyst_promo_report.py` exactly as supplied. Spark: the job's own time from
  its run log, without start-up, unless the row says otherwise.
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
Fastest month 106 s (2025-03), slowest 228 s (2026-08).

### Spark: after tuning

| Scenario | Runs | Result | Worst | Target met? |
|---|---|---|---|---|
| Full rebuild, 24 months (run `6395ecf519f4`) | 1 | 3,058 s (51.0 min) | n/a | **No** (20 min) |
| One month, 2026-05, processing only | 2 | 134 s and 145 s | 145 s | Yes (180 s) |
| The same runs, with Spark's start-up | 2 | 167 s and 181 s | 181 s | Borderline: one run 1 s over |
| Other single runs, processing only: 2025-07, 2025-11 (twice), 2026-02, 2026-03, 2026-05 | 6 | 133-165 s | 165 s (2026-02) | Yes |

The full rebuild was made in `lake.kloudkart_tune`. Its rows equal the real tables in
all 24 months of events, order lines and rejects, and it reconciles with a
difference of 0.

### Why the full rebuild misses 20 minutes

1. **It needs more computing than the limit allows.** The rebuild used 6,823
   CPU-seconds. Four CPUs supply at most 4,800 in 20 minutes, so on this machine
   better balancing alone cannot reach the target. The work itself must fall by at
   least 30%. (The first build used 8,637.)
2. **Most of it is two steps per month:** read, clean and hold the month in memory,
   then write it out (`experiments/stage_report.py build_history-all 1 45`).
3. **The laptop is part of it, but not the main reason.** Similar months ran at
   different speeds: November 2025 took 169 s in this run and 133 s on its own later.
   But on the same laptop, with the same limits, a single-machine engine did the same
   cleaning in 10.9 minutes (see Scale test). Even if every month had run at the speed of
   our five fastest recent ones, we estimate this rebuild at about 31 minutes.
4. **CPUs wait.** The run used 56% of the time its four CPUs offered.

**Not tried:** writing each month to an Iceberg branch, checking it there and then
publishing it. That would avoid holding the month in memory, the most promising
saving left. It changes the design in ADR-001, and its gain is unknown.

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
| One month, May 2026: all the changes below | 320 s (246-358) | 134 s and 145 s (2 runs) | about -56%; under 180 s |
| Full rebuild | 63.2 min (1 run) | 51.0 min (1 run) | -19%; still above 20 min |

The first two rows are medians of three runs each, with the range in brackets, taking turns on 18 December
2026 in `lake.kloudkart_tune` (`experiments/tune_month.sh 2026-05 3`, raw results in
`results/tuning_runs.csv`). In round 1 every version gave May rows identical to the
real table.

- **Even write:** the events were written by one task (27-76 s) after a 428 MB
  shuffle (15-25 s). Now four tasks write them with no shuffle first (24-44 s). One
  99 MB file became four of about 21 MB.
- **32 partitions instead of 200:** tasks per run fell from about 2,090 to 283.
- **Cached month left uncompressed:** that step took 37 s compressed and 6 s not.
- **Raw file check:** 20 s to 8.5 s, by opening each file once, in four processes.
- **Source file name:** taken by position, not by regular expression: about 20 s to 10 s.
- **File listing:** Spark no longer starts one task per file. July 2025 has 2,507
  files, and listing them took about 95 s before.
- **Fewer order exports read, cheaper duplicate check:** no clear gain in total time
  (medians 219 s before, 226 s and 218 s after). Shuffle fell from 488 MB to 59 MB.
- These step times are single measurements made apart from a full run, so they do not
  add up exactly.
- **Noise:** the unchanged version varied by 112 s, so small gains cannot be
  trusted from single runs.
- **Effect on queries of four files instead of one:** see File layout below.
- **Evidence:** the event logs, and these pages from the history server
  (`results/spark_ui/`). The May "after" run also has product groups.

| What it shows | Before | After |
|---|---|---|
| Full rebuild, slowest stages | `before_full_build_stages.png` | `after_full_build_stages.png` |
| May 2026, all stages | `before_may_stages.png` | `after_may_stages.png` |
| May 2026, reading and cleaning | `before_may_stage7_clean.png`: 200 small tasks after a shuffle | `after_may_stage10_clean.png`: 8 tasks, no shuffle, longest 43 s |
| May 2026, writing events | `before_may_stage38_write.png`: one task, 1.1 min | `after_may_stage46_write.png`: 16 tasks, longest 32 s with 1,890,552 rows (36%) |

### Adaptive execution on and off

Spark can change its plan while a job runs: merge small pieces of work, or split uneven ones.
It is on by default, and every other result here has it on. We built May 2026 three times each
way on 19 December 2026, in turns, changing only `spark.sql.adaptive.enabled`
(`experiments/tune_month.sh 2026-05 3 aqe`). All six runs gave the same rows as the real table.

| One month, May 2026 | Processing, median (range) | With start-up, median | Stages | Tasks | Shuffled | Spilled to disk | CPU-seconds |
|---|---|---|---|---|---|---|---|
| On (default, kept) | 168 s (166-185) | 213 s | 38 | 292 | 485 MB | 0 | 332-380 |
| Off | 149 s (132-179) | 182 s | 35 | 313 | 485 MB | 0 | 279-331 |

- **It does not speed up this job.** Off was quicker in all three rounds, but the ranges overlap
  and three rounds cannot prove it.
- **Why there is little for it to do:** we already set 32 pieces for a month, and it merged only
  21 tasks. It does not even out the events write: we fix that number of tasks ourselves, and
  its longest task was 30-32 s with it on and 25-27 s with it off.
- **We keep it on.** It is Spark's default and protects questions and larger data we have not
  tuned for. Turning it off for the monthly job is worth a longer test if the 3-minute target
  becomes a problem.

### Tasks, shuffle and spill, before and after

From Spark's event logs (`experiments/run_evidence.py <log id>`). The log ID is the end of the
application ID in the history server.

| Run | Log ID | Tasks | Shuffled | Spilled to disk | CPU-seconds |
|---|---|---|---|---|---|
| Full rebuild, before tuning | 1797551964910 | 61,064 | 18,969 MB | 0 | 8,637 |
| Full rebuild, after tuning | 1797596899889 | 6,990 | 1,641 MB | 0 | 6,823 |
| May 2026, before tuning | 1797579679198 | 2,088 | 948 MB | 0 | 443 |
| May 2026, after tuning | 1797596469563 | 268 | 74 MB | 0 | 317 |
| May 2026, after tuning and product groups | 1797662337439 | 292 | 485 MB | 0 | 335 |
| May 2026, 3x the rows | 1797610960311 | 273 | 222 MB | 0 | 1,478 |
| December 2025, 3x the rows | 1797610090772 | 273 | 278 MB | **269 MB** | 1,835 |

- **Nothing spills at today's volume.** At three times the volume, the largest month no longer
  fits in memory during one step and spills. That is the first sign of the limit.
- **Product groups brought some shuffle back,** because rows must be gathered by group.
- The 3x runs were made before product groups.
- Uneven tasks have their own section below.

## File layout

May 2026 events, 5,216,165 rows, written seven ways; every copy was checked to hold the
same rows. Seconds are the median of 3 timed rounds (range in brackets) after one warm-up.
Code: `experiments/layout_test.py`; raw results: `results/layout_month.csv`,
`layout_scan.csv`, `layout_full.csv`.

| Layout | Files | Size (MB) | 3-hour window (s) | 7 days (s) | Whole month (s) | Rows read for 3 hours | MB read: 3 hours / 7 days / month |
|---|---|---|---|---|---|---|---|
| One file, zstd | 1 | 99 | 3.18 (2.19-5.23) | 1.64 (1.50-1.70) | 3.41 (3.34-3.47) | 5,216,165 | 33.1 / 31.7 / 31.7 |
| **Four files, zstd (the first layout)** | 4 | 84 | 2.72 (2.66-4.17) | 1.75 (1.41-1.81) | 2.09 (1.79-2.73) | 5,216,165 | 28.2 / 27.1 / 27.1 |
| Four files, snappy | 4 | 114 | 2.59 (2.55-2.74) | 1.04 (1.03-1.43) | 1.79 (1.77-1.96) | 5,216,165 | 37.6 / 35.9 / 35.9 |
| Four files, gzip | 4 | 84 | 2.56 (1.78-3.15) | 1.31 (1.14-2.06) | 2.54 (1.93-2.68) | 5,216,165 | 29.0 / 27.9 / 27.9 |
| 200 small files | 200 | 109 | 5.69 (4.80-5.83) | 4.10 (3.77-4.23) | 5.29 (4.11-5.48) | 5,216,165 | 35.4 / 34.2 / 34.2 |
| Four files, sorted by time | 4 | 72 | 0.84 (0.71-1.44) | 1.32 (1.04-1.83) | 1.78 (1.77-1.90) | 1,307,709 | 4.4 / 8.2 / 16.5 |
| Daily partitions, sorted by time | 61 | 72 | 0.76 (0.48-1.12) | 1.03 (0.99-1.24) | 2.97 (2.48-3.36) | 138,487 | 0.5 / 4.2 / 18.2 |

- **MB read** is the compressed size of the columns a question needs, in the files it opens. It is
  worked out from Iceberg's record of each file, because Spark's "input size" stays near zero
  for these tables. The number of files agrees with the query plans in all 36 cases
  (`experiments/bytes_scanned.py`, `results/bytes_scanned.csv`).
- **The job no longer writes four files a month.** It writes 14, one per product group: see
  Partition change.
- **Order matters most.** Unsorted files each cover the whole month, so a 3-hour question
  opens all of them. Sorted, it opens one of four and is about 3 times faster. Sorted files
  are also 14% smaller.
- **Many small files are the worst choice:** about twice as slow or more on every query.
- **Four files instead of one:** faster for the whole month, no clear difference otherwise.
  On the 24-month tables there is also no clear difference: 3 hours 2.20 against 2.24 s,
  90 days 5.24 (4.93-5.92) against 5.94 s (5.12-6.80). Most real months are still one file.
- **Compression:** snappy is 36% larger than zstd and at best slightly faster. Gzip is the same
  size as zstd, with no clear difference in speed.
- **Daily partitions** read the fewest rows for short windows, but were slower than four
  sorted files for the whole month.
- **Cost of sorting:** one write each, 86 s sorted against 65-70 s unsorted (the
  snappy and gzip copies). Roughly 20 s more in a month that takes 133-165 s would leave
  little room under 180 s.
- **Limits:** three rounds on a noisy laptop, so differences under about a second are not
  reliable. Rows read come from the query plans.

## Partition change: 90-day questions by day and category

Events were regrouped from month only to month and blocks of 100 product IDs (ADR-004).
First, May 2026 was written in three candidate layouts. Question: one category
(Groceries), by day. Median of 3 rounds (range in brackets).
Code: `experiments/layout_test.py write_products`, then `category`; raw results:
`results/layout_category.csv`, `layout_scan_category.csv`.

| Layout | Files | Rows read, month | Month (s) | Rows read, 7 days | 7 days (s) | MB read: month / 7 days |
|---|---|---|---|---|---|---|
| Month only | 4 | 5,216,165 | 1.44 (1.41-1.56) | 5,216,165 | 1.79 (1.11-1.84) | 28.2 / 28.2 |
| Daily, sorted by time | 61 | 5,216,165 | 3.08 (2.53-3.23) | 1,212,453 | 0.83 (0.67-0.98) | 19.4 / 4.4 |
| Daily, sorted by product | 31 | 5,216,165 | 1.37 (1.32-1.95) | 1,212,453 | 0.73 (0.67-0.90) | 24.2 / 5.4 |
| **Month and product group** | 14 | 910,797 | 1.30 (1.03-1.57) | 910,797 | 1.25 (0.81-1.86) | 3.6 / 3.6 |

Then the test copy's existing table was changed and March to May 2026 were rebuilt. Old
and new are the same table, read before and after by time travel, taking turns. 90 days
(3 March to 31 May 2026), median of 5 rounds. Code: `experiments/partition_change.py`;
raw results: `results/partition_change.csv`.

| Question | Rows read, old | Rows read, new | MB read, old | MB read, new | Old (s) | New (s) |
|---|---|---|---|---|---|---|
| One category, by product IDs | 15,116,333 | 2,746,609 | 82.2 | 15.8 | 5.94 (3.32-7.79) | 2.86 (1.26-3.15) |
| One category, by its name | 15,116,333 | 2,746,609 | 82.2 | not worked out | 3.77 (2.92-6.21) | 2.51 (1.44-4.71) |
| Every category | 15,116,333 | 14,170,316 | 82.2 | 77.2 | 9.45 (6.63-12.73) | 8.05 (6.90-8.17) |

- **Only the first question shows a clear time gain.** In the other two the ranges overlap.
  The rows read do not depend on laptop speed.
- **Every category:** the 946,017 rows skipped are exactly the searches, which have no product.
- **History was not rewritten.** The change took 0.5 s on the test copy, with the same files
  and snapshot. After the rebuilds the other 21 months still had the same 76 files.
- **Nothing else changed:** events, order lines and rejects for the three rebuilt months
  match the real tables row for row, and both layouts gave the same answers.

Cost to the monthly build, run one after another on 18 December 2026, about 19:45-20:05 UTC:

| Month | Layout | Processing (s) | With start-up (s) | Writing events (s) | Shuffled for that write (MB) |
|---|---|---|---|---|---|
| March | old | 177.7 | 193.9 | 32 | 0 |
| March | new | 125.9 | 140.1 | 41 | 390 |
| April | new | **183.5** | 198.7 | not extracted | not extracted |
| May | new | 171.7 | 189.9 | 62 | 411 |
| May | old | 148.9 | 170.1 | 33 | 0 |

- **April missed the 3-minute target** on processing time. With start-up, three of the five
  runs took over 3 minutes: one in the old layout and two in the new.
- **The new write is slower** (9 and 29 s more here) because rows must first be gathered by
  product group. Whole-run times do not isolate this: the laptop's speed varied, and March
  was faster in the new layout. Write times are from Spark's event logs (`stage_report.py`).

## Uneven work across tasks

March 2026, 5.0 million events. Event logs of a full monthly build show one uneven stage that
matters, the events write: 49 s, 16 tasks, 9 of them empty, the busiest with 1,802,829 rows
(36%). Spread evenly it would end about 12 s sooner. Other stages lose 1-4 s each. Nothing
spilled. The cause is the data: one product group holds 19.8% of the month, the next 11.4%.

Four ways to share out the same write, 3 rounds each, median (fastest-slowest):

| Way | Time | Files | Biggest file | Lost to uneven tasks |
|---|---|---|---|---|
| **Hash of product group (kept)** | 22.4 s (21.2-32.7) | 14 | 18.9 MB | 3-4 s |
| Ranges of product group | 25.9 s (24.4-30.3) | 14 | 18.9 MB | 2-4 s |
| Ranges of product group and time | 28.8 s (24.3-48.9) | 21 | 11.2 MB | 1 s or less |
| No shuffle, 4 tasks | 22.2 s (18.8-27.9) | 56 | 4.7 MB | about 0 s |

The times overlap, so this shows no clear gain from balancing, not that hash is fastest.
All four wrote the same rows. The decision is in ADR-006.

The fix that paid off came earlier: Iceberg's default had one task write the whole month, and
sharing that between four took the May 2026 rebuild from 320 s to 225 s (Before / after).

The 12 s comes from a single build; the test above lost only 3-4 s, and the write in six May 2026
builds on 19 December lost 4-8 s. In those builds reading and cleaning was uneven too (longest
task 40-53 s, typical 14-22 s), but lost only 2-5 s. To repeat:
`experiments/uneven_write.py`, then `experiments/skew_report.py uneven-write`. Figures are in
`experiments/results/uneven_write.csv`.

## Maintenance

`jobs/maintain_tables.py`, run on the real tables on 18 December 2026: merge and sort,
forget versions older than 30 days (always keeping the last 5), delete leftover files
older than 72 hours. Checked with `tests/check_maintenance.py`: events, order lines and
rejects hold identical rows in every month, and the version tagged
`before_finance_corrections` is still readable.

| Real events table | Before | After |
|---|---|---|
| Files in the current version | 28 | 336 (14 a month) |
| Size of the current version | 2,026 MB | 1,628 MB |
| Size with all kept versions | 2,397 MB | 4,025 MB |
| 90 days, one category, median of 5 (range) | 2.26 s (1.95-3.41) | 1.39 s (0.82-2.48) |

- **The file count went up, on purpose:** one file per product group and month. The run log
  went from 59 files to 1. Order lines and rejects had nothing to merge.
- **Time:** 27 minutes for 24 months of events, 44-114 s a month, one commit each.
- **The two speeds overlap**, so the gain in seconds is likely but not certain.
- **Expiry and clean-up removed nothing here**, because nothing was old enough. Storage falls
  only when the old versions pass 30 days and the job is run again.
- **Their effect was shown on a two-month test copy**, keeping only the newest version: events
  went from 319 to 154 MB with all versions counted. The tagged order lines stayed
  readable. A planted 5-day-old leftover file was deleted; a new one was left alone.
- **Compaction settings**, one run each on different months of a test copy: default 90 s;
  sort in 8 pieces 66 s (used); 8 MB target files 69 s, but 26 files instead of 14.
- **Sorting by time helps less than in the old layout.** A 3-hour question on May 2026 reads all
  5,216,165 rows, sorted or not, because each file now covers the whole month: 0.80 s
  sorted, 1.15 s unsorted, 0.48 s for the old layout sorted by time. Files are 12% smaller.
  Cutting files into 2 MB blocks read only 198,617 rows but took 2.77 s, so it was dropped.
  Raw results: `results/layout_sorted.csv`, `layout_scan_sorted.csv`.
- **A rebuilt month stays unsorted.** The job looks for old layouts and extra files, not for
  missing sorting, so such a month is correct but slightly larger.

## Scale test: is distributed processing needed?

The same rebuild written for DuckDB 2.0.1, which runs inside one ordinary program:
same raw files, file check, cleaning rules, value checks and corrections
(`experiments/single_machine.py`). It writes plain Parquet, not Iceberg tables.

| Data | Engine and limits | 24 months | Peak memory | CPU-seconds |
|---|---|---|---|---|
| Today | Pandas script as supplied, 2 CPUs, 2 GB | Killed, out of memory | 2,024 MB | not measured |
| Today | Spark, 4 CPUs, 6 GB | 51.0 min | not measured | 6,823 |
| Today | DuckDB, 4 CPUs, 6 GB | **10.9 min** | 2,588 MB | 2,125 |
| Today | DuckDB, 2 CPUs, 2 GB | 20.3 min | 1,434 MB | 1,915 |
| 3x | Spark, 4 CPUs, 6 GB | **about 3.7 hours (estimate)** | not measured | not measured |
| 3x | DuckDB, 4 CPUs, 6 GB | **34.3 min** | 4,096 MB | 6,929 |

Time for one month at 3x:

| Month | Spark | DuckDB | DuckDB is faster by |
|---|---|---|---|
| 2025-07 | 565 s | 77 s | 7.4 times |
| 2025-12 (largest) | 760 s | 118 s | 6.4 times |
| 2026-05 | 655 s | 94 s | 7.0 times |

- **Rows:** at today's volume, DuckDB's 24 months equal the real tables in every event and
  order line, and in every reject except the raw text, which is not compared because the
  engines write JSON differently (`tests/check_single_machine.py`). At 3x every month's
  counts are exactly three times today's. Both volumes reconcile with a difference of 0.
  The 2 GB run gave the same rows as the 6 GB run.
- **How 3x was made:** the generator stops at 2, so each raw file holds its rows plus two
  copies with their own event, session and order ids (`experiments/make_3x.py`).
  339.7 million raw rows in the same 9,254 files. Customers and products were not
  multiplied, and Finance's corrections match the original lines only.
- **The Spark 3x total is an estimate:** 1,981 s for 50.0 million rows over three months,
  applied to all 339.7 million.
- **One run each,** on a laptop whose speed varies. The gaps here are far larger than that
  variation.
- **Not like for like:** Iceberg commits, snapshots and the run log are included for Spark
  only. The Spark job also holds each month in memory, which could be improved.
- **Spark here is one machine too** (local mode). This test shows the work fits on one
  machine. It does not measure a cluster.
- Raw results: `results/single_machine_runs.csv`.

## Caveats

- `tests/check_rules.py` ran out of Java memory once (18 December 2026, exit code
  52) after 7 of its 9 checks in one session. The last two passed in a fresh
  session with `--only F-08 Rejects`. The cause was not investigated.
- **The laptop's speed changes during the day.** March 2026 took 133 s of processing at
  about 13:45 and 295 s at about 17:40 UTC on 18 December 2026, with identical events.
  The event stages, whose code had not changed, read and shuffled the same amounts but
  used about twice the CPU-seconds (the whole run: 276 and 601). Nothing else heavy was
  running. A fixed counting loop run straight after also slowed, from 6.6 to 9.1 s over
  three tries. Heat is the likely cause, but was not measured. Compare only runs made
  close together.
- Full-scale memory need is an **estimate**, not a measurement: about 45-70 GB,
  extrapolated from 2% scale and from the point where the full run was killed.
- This shows that *this script* does not fit on the laptop. It does not show that
  the *job* needs a cluster. The full history is about 2.1 GB on disk, and a
  better single-machine version does it in 2 GB (see Scale test).
- Run times near the memory limit varied widely (107-206 s at 2.5%), and the
  cause was not investigated.
- A first run at 2% (190 s) is excluded because the data generator was running at
  the same time. It is still in the CSV.
- Finishing is not the same as being correct: the script's logic has not been
  checked here.
