# Drill rehearsal, 18 December 2026

*A rehearsal we planned ourselves, on test copies. Not one of the real drills, which each get
their own post-mortem. Times are UTC. No real table or raw export was changed.*

| Rehearsal | What we did | What happened | Recovery |
|---|---|---|---|
| Kill while writing | `kill -9` on a March 2026 build while it wrote events (full size), 21:42 | No commit to any table; one unused 6.6 MB file left | Month re-run: 202 s processing, 220 s with start-up. Rows identical to before |
| Kill between commits | `kill -9` just after events were committed (2% copy), 21:44 | Events carried the killed run's ID, order lines an older one | Month re-run: 52 s. All three tables on the same run ID |
| Changed column | Renamed `product_id` to `sku_id` in one file of a copy (2%) | Stopped before reading rows; message named the file and both columns | Correct file put back, month re-run: 59 s |
| Leftover files | Made the 6.6 MB file look 4 days old, ran maintenance | That file was deleted, no other | None needed |
| Roll back | Moved all three tables to an earlier run and back (2% copy) | Both moves worked | None needed |

## What went well

- A killed write never showed readers a half-written table.
- The status job pointed to the right runbook section in all three failures.

## What we found and fixed

| Problem | Fix |
|---|---|
| The runbook's clean-up step could not work: Iceberg refuses files under 24 hours old, and a time before the run's start would miss its files | Leave them; maintenance deletes them after 72 hours |
| Runbook commands left out `lake.` in table names, which fills the log with "catalog not found" errors | Full names, and how to run a query |
| A missing or damaged file gave a raw Python or Parquet error | Clear messages, tested for 13 kinds of bad input (`tests/check_bad_files.py`) |
| The status job showed an old, unrelated failure under the current run | It shows only failures among the listed runs |
| After a rollback the status job would have shown the newest version, not the one in use | It shows the version in use |

## Still open

- **The three tables are not switched together.** Between commits, a month's events and order
  lines can come from different runs until the month is re-run. We accept this in ADR-001.
- **The month re-run took over the 3-minute target** (202 s), as in `runtime_report.md`.
- **Not rehearsed at full size:** the kill between commits, the changed column and the rollback.

To repeat the kills: `tests/drill_kill.sh <test namespace> <YYYY-MM> writing|between <raw data folder>`.
