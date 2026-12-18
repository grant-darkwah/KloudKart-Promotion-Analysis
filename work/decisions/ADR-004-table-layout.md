# ADR-004: Keep monthly partitions and four zstd files a month; sort by time in maintenance

- **Status:** Accepted. Partitioning of events changed by ADR-006, which also
  reduces what sorting by time saves (`runtime_report.md`, Maintenance)
- **Date:** 2026-12-18
- **Decision owner:** Grant Sarfo Darkwah

## Context

The curated events hold 107.5 million rows over 24 months, about 1.7-2.0 GB on disk.
Most questions ask about a few hours (a flash sale and its comparison days) or a few
weeks. The same tables must let one month be rebuilt in under 3 minutes, which takes
133-165 s today. We measured seven layouts of one month and two of the full history
(`runtime_report.md`, File layout).

## Decision

Keep one partition per month and zstd compression. The monthly build writes four
event files, one per CPU, unsorted. Sorting by event time is done later by the
maintenance job (Milestone 7), not in the monthly build.

## Alternatives considered

### Alternative A: Sort by time during the monthly build

- **How it would work:** spread the month over four time ranges, then sort each before writing.
- **Why it is attractive:** a 3-hour question ran about 3 times faster (0.84 s against
  2.72 s) and read 1.3 million rows instead of 5.2 million. Files were 14% smaller.
- **Why rejected:** one test write took 86 s against 65-70 s unsorted. Adding roughly 20 s
  leaves little room under the 3-minute target. Maintenance gives the same files later.

### Alternative B: Daily partitions

- **How it would work:** one partition per day instead of per month.
- **Why it is attractive:** the fewest rows read for short windows (138,487 for 3 hours).
- **Why rejected (for now):** no clear gain over sorted monthly files for 3 hours or 7 days,
  and slower for the whole month (2.97 s against 1.78 s). Our test made 61 files for one
  month, and small files were the worst layout tested. Milestone 7 looks at this again for
  90-day questions.

### Alternative C: Snappy or gzip instead of zstd

- **How it would work:** change one table property.
- **Why it is attractive:** snappy is cheap to unpack; gzip is widely supported.
- **Why rejected:** snappy files were 36% larger for at best a slight gain. Gzip was the
  same size with no clear difference in speed.

### Alternative D: One file a month

- **How it would work:** Iceberg's default here: one task writes the whole month.
- **Why it is attractive:** fewest files.
- **Why rejected:** one CPU writes while three wait, which made the month slower to
  build. Four files showed no clear loss on the 24-month tables.

## Consequences

- **What this buys:** the monthly build stays under 3 minutes of processing, and file
  counts stay low (tens of files, not thousands).
- **What this costs:** until maintenance runs, a short-window question reads the whole
  month. A rebuilt month goes back to unsorted and needs maintenance again.
- **What it costs the client if I am wrong:** slower questions, by a few seconds. No
  figure changes: every layout held exactly the same rows.
- **What would make me revisit this:** many more short-window questions, three times the
  data, or a monthly build with enough time to spare for the sort.

## What this survives

- Changing partitions or order later: Iceberg applies new settings to new files and
  still reads the old ones.
- Differences under about a second are not reliable (three rounds on a noisy laptop).
  The rows-read counts do not depend on speed, and they support the sorting result.
