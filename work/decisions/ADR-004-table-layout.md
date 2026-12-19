# ADR-004: Partition events by month and blocks of 100 product IDs, in zstd files; sort in maintenance

- **Status:** Accepted. First version 2026-12-18 (months only); product blocks added the same
  day, when the client's questions changed
- **Date:** 2026-12-18
- **Decision owner:** Grant Sarfo Darkwah

## Context

The curated events hold 107.5 million rows over 24 months, about 1.7-2.0 GB on disk. One
month must rebuild in under 3 minutes. Our first layout was one partition a month in four
files, chosen when most questions were about a few hours or weeks. Part-way through, the
client's questions moved to the last 90 days, by day and by category. Monthly files made a
question about one category read every category. Events have no category column, but each
category is its own unbroken range of product IDs. History must not be rewritten to make
the change. All figures are in `runtime_report.md` (File layout, Partition change).

## Decision

Partition events by month and by `truncate(100, product_id)`, named `product_group`, with zstd
compression. The monthly build sends each group to one task, so a month is 14 files, unsorted.
The maintenance job sorts by time later. Files already written keep the old layout until their
month is rebuilt or compacted. Order lines stay partitioned by month only.

## Alternatives considered

### Alternative A: Keep monthly partitions (our first layout)

- **How it would work:** change nothing: four files a month.
- **Why it is attractive:** the cheapest write and the fewest files.
- **Why rejected:** a 90-day question about one category reads 82 MB and 15.1 million rows,
  against 16 MB and 2.7 million.

### Alternative B: Daily partitions

- **How it would work:** one partition a day, sorted by time or by product.
- **Why it is attractive:** reads least for short windows (0.5 MB for 3 hours), and was fastest
  for one category over 7 days (0.73 s against 1.25 s).
- **Why rejected:** a 90-day question covers whole days, so it still opens every file. For one
  category over a month it read 24 MB, against 3.6 MB. It also makes 31 files a month or more.

### Alternative C: Add a category column and partition by it

- **How it would work:** copy the category from the product list into every event.
- **Why it is attractive:** four groups a month, and the plainest to explain.
- **Why rejected:** it changes the schema Module 5B relies on, and old rows would need
  rewriting to fill it. Not measured.

### Alternative D: Sort by time during the monthly build

- **How it would work:** spread the month over four time ranges and sort each before writing.
- **Why it is attractive:** in monthly files a 3-hour question ran about 3 times faster.
- **Why rejected:** roughly 20 s more per month, with little room under 3 minutes. Maintenance
  sorts instead. In the new layout sorting saves only size, about 12%.

### Alternative E: Snappy or gzip instead of zstd

- **How it would work:** change one table property.
- **Why it is attractive:** snappy is cheap to unpack; gzip is widely supported.
- **Why rejected:** snappy files were 36% larger for at best a slight gain. Gzip was the same
  size with no clear difference in speed.

### Alternative F: One file a month, or many small ones

- **How it would work:** one task writes the month (Iceberg's default here), or 200 tasks do.
- **Why it is attractive:** one file is the simplest to manage; many are the easiest to write.
- **Why rejected:** one CPU writes while three wait, which made builds slower. 200 small files
  were about twice as slow or more on every question.

## Consequences

- **What this buys:** about 80% fewer bytes and rows read for one category over 90 days, also
  when the question only names the category and joins to the product list.
- **What this costs:** writing a month of events took 41 s against 32 s (March) and 62 s against
  33 s (May). April took 184 s of processing, over the 3-minute target. Files per month go
  from 4 to 14, the smallest about 0.1 MB.
- **Short windows lose out:** each file covers a whole month, so a 3-hour question reads the
  whole month even when sorted: 0.80 s against 0.48 s for monthly files sorted by time.
- **What it costs the client if I am wrong:** slower questions and month rebuilds, by seconds.
  No figure changes: every layout held exactly the same rows.
- **What would make me revisit this:** month rebuilds that regularly pass 3 minutes, mostly
  single-week questions, product IDs that stop following categories, or three times the data.

## What this survives

- Another change of layout: Iceberg applies new settings to new files and still reads old ones.
  The same is true of undoing this one.
- New products: a new ID falls into a block by itself. If categories start sharing a block,
  answers stay right and only the saving shrinks.
- Slow laptops: differences under about a second are not reliable, but bytes and rows read do
  not depend on speed, and they are what the decision rests on.
