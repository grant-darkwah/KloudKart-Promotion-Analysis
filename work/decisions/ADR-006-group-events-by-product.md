# ADR-006: Group events by month and by blocks of 100 product IDs

- **Status:** Accepted. Changes the partitioning part of ADR-004; compression and sorting stand
- **Date:** 2026-12-18
- **Decision owner:** Grant Sarfo Darkwah

## Context

The client now asks 90-day questions, by day and by category. Events were partitioned by
month only, so a question about one category read every category. Events hold no category
column, but each category is its own unbroken range of product IDs. History must not be
rewritten to make the change, and a month must still rebuild in under 3 minutes
(`runtime_report.md`, Partition change).

## Decision

Partition events by month and by `truncate(100, product_id)`, named `product_group`. The
monthly build sends each group to one task, so a month is 14 files. Existing files keep
the old layout until their month is rebuilt or compacted.

## Alternatives considered

### Alternative A: Keep monthly partitions

- **How it would work:** change nothing.
- **Why it is attractive:** four files a month and the cheapest write.
- **Why rejected:** a 90-day question about one category reads 15.1 million rows, not 2.7 million.

### Alternative B: Daily partitions

- **How it would work:** one partition a day, sorted by product.
- **Why it is attractive:** fastest for one category over 7 days (0.73 s against 1.25 s).
- **Why rejected:** a 90-day question covers whole days, so it still opens every file: for
  one month it read all 5.2 million rows. It also makes 31 files a month or more.

### Alternative C: Add a category column and partition by it

- **How it would work:** copy the category from the product list into every event.
- **Why it is attractive:** four groups a month, and the plainest to explain.
- **Why rejected:** it changes the schema Module 5B relies on, and old rows would need
  rewriting to fill it. Not measured.

## Consequences

- **What this buys:** 82% fewer rows read for one category over 90 days, also when the
  question only names the category and joins to the product list.
- **What this costs:** writing a month of events took 41 s against 32 s (March) and 62 s
  against 33 s (May). April took 184 s of processing, over the 3-minute target.
  Files per month go from 4 to 14, the smallest about 0.1 MB.
- **Short windows lose out:** each file now covers a whole month, so a 3-hour question reads
  the whole month even when sorted: 0.80 s against 0.48 s for monthly files sorted by time.
- **What it costs the client if I am wrong:** slower month rebuilds and slightly more files.
  No figure changes: every row was checked to be the same.
- **What would make me revisit this:** month rebuilds that regularly pass 3 minutes, mostly
  single-week questions, or product IDs that stop following categories.

## What this survives

- New products: a new ID falls into a block by itself. If categories start sharing a block,
  answers stay right and only the saving shrinks.
- Being reversed: the grouping can be dropped the same way, again without rewriting files.
