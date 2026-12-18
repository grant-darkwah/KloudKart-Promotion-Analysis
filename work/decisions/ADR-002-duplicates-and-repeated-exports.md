# ADR-002: Keep one copy of each event and order line, and keep every discarded copy in a rejects table

- **Status:** Accepted *(corrections section to be completed in Milestone 4)*
- **Date:** 2026-12-17
- **Decision owner:** Grant Sarfo Darkwah

## Context

Two kinds of repeat are in the exports (data_findings F-04, F-06):

- November 2025 orders were exported twice. All 220,811 lines match except
  `status`, which moved from `pending` to a final status on 31,012 lines.
- 429,495 February 2026 events were delivered twice, identical in every column.

The brief also requires every raw row to be accounted for, with a reason for each
row that does not reach the curated tables.

## Decision

- **Order lines:** one row per `(order_id, line_no)`, taken from the **latest export**
  that holds it.
- **Events:** one row per `event_id`, taken from the **earliest folder** it arrived in.
  A later copy identical in every column is rejected as `repeat_delivery`; a later
  copy that differs is rejected as `conflicting_repeat`, which shows up in the run
  output and reconciliation instead of passing silently.
- Every discarded copy goes to the `rejects` table with its reason, the file it came
  from and the whole raw row, so raw = curated + rejected for every run.

## Alternatives considered

### Alternative A: Remove exact duplicate rows only (`DISTINCT`)

- **How it would work:** drop rows that are identical in every column.
- **Why it is attractive:** needs no judgement about which copy is right.
- **Why rejected:** the two November copies differ in `status`, so all 220,811 lines
  would survive twice and November would still be doubled.

### Alternative B: Keep the first November export

- **How it would work:** treat the earlier file as the record of that month.
- **Why it is attractive:** November would be as up to date as other months, whose
  statuses were also captured two days after month end.
- **Why rejected (user decision):** 31,012 lines would stay `pending` when their real
  outcome is known.

### Alternative C: Filter repeats out without keeping them

- **How it would work:** drop them in the job.
- **Why it is attractive:** smaller storage, simpler job.
- **Why rejected:** rows would disappear without trace, breaking the brief's
  reconciliation requirement and leaving an auditor nothing to check.

## Consequences

- **What this buys:** November counted once; February traffic back to normal;
  February purchase events equal February order lines (209,204); every row traceable.
- **What this costs:** a window over every event id each month (a shuffle), and a
  rejects table holding about 650,000 rows.
- **What it costs the client if I am wrong:** November's statuses are more final than
  other months', so November cancellations and returns look higher than elsewhere.
  Any comparison of cancellation rates across months must allow for that.
- **What would make me revisit this:** a repeat with a new event id (not caught); a
  third export of a month with conflicting values in columns other than `status`.

## What this survives

- Another whole month re-exported: the latest export wins, the rest are rejected.
- Repeats arriving in any later folder within the 7-day late window.
- Re-running a month: the same copy is kept every time, because the choice depends
  only on export date and file name.

## Corrections

*To be decided in Milestone 4: how Finance's correction list is merged, including the
two lines listed twice and the five rows naming orders that do not exist.*
