# AGENTS.md: Kloud Kart promotion history (Module 5A, Spark + Iceberg)

Read this first. It says what we are building, the rules, and where we are.
Update **Status** whenever a step finishes.

## Status

| # | Milestone | State |
|---|---|---|
| 0 | Setup | Done |
| 1 | Baseline failure | Done |
| 2 | Data investigation | Done |
| 3 | Curated tables (+ first runbook) | Done, signed off 2026-12-18 |
| 4 | Corrections and promotion table | Done, signed off 2026-12-18 |
| 5 | Measure and tune | Measured: one month about 3 min (126-202 s since product groups, 3 of 8 runs missed); full rebuild 51 min, target missed and explained in `runtime_report.md`; layout in ADR-004. "After" Spark UI screenshots still wanted |
| 6 | Is distributed processing needed? | Done: no cluster, ADR-005 |
| 7 | Mid-project changes and maintenance | Done: correction reason, events by month and product group (now part of ADR-004), maintenance job run on the real tables. Signed off 2026-12-18 |
| 8 | Drills | Rehearsed on test copies, runbook version 2. Real drills still to come |
| 9 | Finish documents and improvement | Client memo drafted; improvement built (missing-data check). Uneven-work decision in ADR-006. Checked against the brief on 2026-12-19 and gaps fixed. Left: "after" screenshots, real drills, Finance's answer on five refund rows |

## The goal

Nana Adjei must set next quarter's promotion budget. Marketing says flash sales
pay for themselves; Finance says the discounts cost more than they bring in.
Adwoa's Pandas script runs out of memory on the two-year history.

We must:
1. Find out what the promotions did, compared with comparable ordinary days.
2. Prove, with measurements, whether distributed processing is needed at today's
   volume and at triple it, and what the cheaper alternative is.
3. Leave a curated history that can be corrected, queried with SQL and trusted.

The Module 5B live pipeline will read these tables, so their schemas are a contract.

## How we work

- Claude writes the code in small pieces. The user evaluates it.
- For each piece: say what and why first, run it, show the real result, explain
  new terms, then say what to check.
- Judgement calls belong to the user. Claude brings evidence, options and a
  recommendation; an ADR records the decision.
- Stop for the user's evaluation after each milestone.
- Fresh start: never read, reuse or delete anything from the earlier attempt
  (Docker projects `resources` and `kloudkart-history`).
- Find data problems by querying the data, not by reading the generator's
  internals. Never use its instructor-only `--emit-truth` option.
- Record measurements and findings as they happen.

## Hard rules (from the brief)

- Never change the container limits: Spark 4 CPUs / 6 GB, Pandas 2 CPUs / 2 GB.
  Numbers taken with raised limits do not count.
- Never modify, move or delete anything the generator wrote.
- Explicit schema on every source read. No inference, no schema merging.
- Built-in DataFrame / Spark SQL functions only over events and order lines.
  No Python UDFs, including pandas UDFs.
- Curated data lives in Iceberg tables in the `lake` catalog. Plain Parquet is
  for experiments only.
- raw rows = curated rows + rejected rows, with a reason for every rejected row.
- Performance claims need reproducible timings plus Spark UI or history-server
  evidence (stages, shuffle, spill, skew).
- Secrets live only in `resources/.env`, which is never committed.

## Targets

- Full rebuild in under 20 minutes, measured.
- One month reprocessed in under 3 minutes without touching other months, measured.

## Environment

- Run every `docker compose` command from `resources/`.
- `COMPOSE_PROJECT_NAME=kk5a` in `.env` keeps us apart from the old attempt's volumes.
- Spark 4.1.2 in local mode, Iceberg 1.11.0, Java 21.
- The cohort is `cohort_1`. It is the data seed, so the spelling must be exact.
- The `lake` catalog is file-system based: only one writer at a time.
- Supplied files in `resources/` stay unmodified.

| In the container | On this machine |
|---|---|
| `/home/jovyan/work` | `work/` |
| `/home/jovyan/data` | Docker volume `kk5a_kk-data` (raw exports, treat as read-only) |
| `/home/jovyan/lake` | Docker volume `kk5a_kk-lake` (warehouse and Spark event logs) |

`docker compose down` keeps the data. `docker compose down -v` deletes it all.

## Layout

```
AGENTS.md
resources/          supplied lab files, plus our .env (ignored by git)
work/
  jobs/             batch jobs, run with spark-submit
  lib/              schemas, session, checks
  notebooks/        exploration only, never timed
  experiments/      single-machine, layout and scale tests
  tests/
  decisions/        ADRs
  runbooks/         recovery.md
  postmortems/
```

## Milestones

**0. Setup.** Folders, `.gitignore`, `.env`, containers, 0.02-scale dev copy.
Done when Spark can create, read and drop a test table in `lake`.

**1. Baseline failure.** Read Adwoa's script and predict where memory goes.
Generate the full history, run the script, and find the largest scale it survives.
Done when the cause, peak memory and exit code are measured.

**2. Data investigation.** Files and schemas in both platform eras, keys,
duplicates, nulls, ranges, timestamps, gaps, events against orders.
For each oddity: notice, count, investigate, decide, document, test.
Done when `data_findings.md` has ranked findings and a list of decoys.

**3. Curated tables.** Events, order lines, rejects and a run log. Start with
simple month partitions. Check incoming files and stop loudly on surprises.
Replace a month in one atomic commit. Write the first `runbooks/recovery.md`,
because the drills are unannounced.
Done when rows reconcile and a one-month re-run equals the full rebuild.

**4. Corrections and promotion table.** Examine the awkward rows, tag the
"before" snapshot, then merge. A month re-run must re-apply corrections.
Done when before and after figures can both be shown by time travel.

**5. Measure and tune.** Change one thing at a time: partitions, shuffle,
adaptive execution, skew, file count, size and compression.

**6. Is distributed processing needed?** Same job on a single-machine engine,
at 1x and 3x. The generator stops at 2.0, so 3x is built from copies with
distinct IDs in our own experiments folder, and we say so in the report.

**7. Mid-project changes and maintenance.** On the existing tables, add a
correction reason and change partitioning for 90-day, by-day, by-category
queries, without rewriting history. Then compaction, snapshot expiry and orphan
clean-up, with the effect of each shown and the audit tag kept.

**8. Drills.** Killed write; changed column. Rehearse both. Blameless
post-mortem within a day of each real drill, then update the runbook.

**9. Finish.** See the deliverables below.

## Deliverables (in `work/`)

Use the exact headings in `resources/templates.md`.

- [x] `data_findings.md`: ranked findings, reconciliation, "looked wrong, is not wrong"
- [x] Pipeline: full rebuild, one-month reprocess, promotion table, maintenance job
- [x] `decisions/`: 4-6 ADRs, at least: distributed or not; table layout;
      duplicates and corrections; uneven work across tasks
- [ ] `runtime_report.md` ("after" screenshots wanted)
- [ ] `client_memo.md`: one page, no tool names (user to review)
- [x] `improvement.md`, plus the improvement itself
- [ ] `runbooks/recovery.md` (written; update after the real drills)
- [ ] `postmortems/`: one per drill

Seven rubric criteria share the marks equally: diagnosis, pipeline, Iceberg
operations, file layout, reasoning, client work, incident drills.
