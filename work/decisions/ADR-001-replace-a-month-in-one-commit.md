# ADR-001: Build the curated history one month at a time, replacing each month in a single commit

- **Status:** Accepted
- **Date:** 2026-12-17
- **Decision owner:** Grant Sarfo Darkwah

## Context

Nana wants a full rebuild in under 20 minutes and any one month reprocessed in
under 3 minutes "without touching the others". Finance's corrections and late
data will keep arriving, and Nana has been burned by work redone from scratch.
Adwoa must never see a half-written month, and the instructor will kill a job
mid-write to test exactly that. Raw rows also arrive late: events land up to
7 days after they happened, and one order export repeats a whole month.

## Decision

Every table is partitioned by the month the row *happened* (not the folder it
arrived in). A run processes one month at a time and replaces that month in each
table with one overwrite commit, filtered to the month. A full rebuild is the
same code run for all 24 months; there is no separate rebuild path.

## Alternatives considered

### Alternative A: Append new data, deduplicate when reading

- **How it would work:** load each export as it arrives; queries or a view remove repeats.
- **Why it is attractive:** cheapest write; natural for a pipeline that only ever adds.
- **Why rejected:** re-running a month would double it, and every reader must repeat
  the deduplication correctly. Nana's "same numbers every time" depends on each reader.

### Alternative B: Delete the month, then insert it (two commits)

- **How it would work:** `DELETE ... WHERE month = M`, then `INSERT`.
- **Why it is attractive:** simple to read in SQL.
- **Why rejected:** a job killed between the two commits leaves the month empty, and
  Adwoa could see it. That is the failure the drill tests.

### Alternative C: Rebuild every table in one run with one commit per table

- **How it would work:** read all two years at once and overwrite each table whole.
- **Why it is attractive:** fewer commits, one consistent version of each table.
- **Why rejected:** gives no way to redo one month without rewriting all 24, so the
  3-minute target and "without touching the others" cannot be met. It would also
  need all 108 million events in one shuffle on a 6 GB machine.

### Alternative D: Spark's "dynamic partition overwrite"

- **How it would work:** overwrite whichever partitions the new data contains.
- **Why it is attractive:** no explicit filter to write.
- **Why rejected:** a month whose new data is empty (for example, every row
  rejected) would silently keep its old rows. After the planned change to daily
  partitions it would also replace days, not the month. An explicit month filter
  replaces exactly the month asked for.

## Consequences

- **What this buys:** a killed job leaves each table at its last complete version;
  re-running a month gives identical rows (tested: `tests/test_month_rerun.sh`);
  other months' files are not rewritten; reprocessing a month costs one month's
  reading, not two years'.
- **What this costs:** three tables means three commits per month, one after another.
  A job killed between them leaves one table on the new version of the month and
  another on the old one until the month is re-run (runbook, section 3). Rows are
  read by month, so files that hold late rows are read by two months' runs; a
  reconciliation against every file's row count guards against rows read by no run.
- **What it costs the client if I am wrong:** if the late-arrival window (7 days for
  events) is too short, some events are read by no month. The reconciliation stops
  the full rebuild loudly instead of quietly dropping them, but a single-month run
  does not check every file and could miss them.
- **What would make me revisit this:** events arriving more than 7 days late; a
  catalog that supports multi-table commits; or the 20-minute target being
  unreachable month by month (see the runtime report).

## What this survives

- A job killed at any point: each table stays at its last complete version.
- Running the same month twice, or a month and then a full rebuild.
- An export repeating a month (the November 2025 re-export): rows are judged by
  their key, not by which file they came in.
