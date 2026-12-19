# ADR-005: No cluster; keep Spark and Iceberg on one machine

- **Status:** Accepted
- **Date:** 2026-12-18
- **Decision owner:** Grant Sarfo Darkwah

## Context

Adwoa's script runs out of memory on the two-year history, and Kloud Kart needs to know
whether that means paying for distributed processing, today and at three times the volume.
The raw history is 113 million rows in 2.1 GB of files. We ran the same rebuild, with the
same rules, on Spark and on a single-machine engine (DuckDB), both on one laptop
(`runtime_report.md`, Scale test).

| 24-month rebuild, 4 CPUs and 6 GB | Today | 3x |
|---|---|---|
| Spark, one machine | 51.0 min | about 3.7 hours (estimate from 3 months) |
| DuckDB, one machine | 10.9 min | 34.3 min |

DuckDB also rebuilt today's history in 2 GB, the size at which the script was killed, in
20.3 minutes. At today's volume its rows equal the curated tables.

## Decision

Do not pay for a cluster, now or at three times the volume. Keep the pipeline we built,
Spark writing Iceberg tables, on one machine.

## Alternatives considered

### Alternative A: A cluster

- **How it would work:** the same Spark code on several rented machines.
- **Why it is attractive:** room for far more data; would shorten full rebuilds.
- **Why rejected:** one machine handles three times the data. A cluster adds rent and
  upkeep for a small team. We did not measure one, so its speed and price are unknown.

### Alternative B: Single-machine engine with plain Parquet files

- **How it would work:** `experiments/single_machine.py` becomes the pipeline.
- **Why it is attractive:** about 5 times faster today, 6 to 7 times at 3x on the three
  months compared, and simple to run.
- **Why rejected:** plain files have no time travel, tags or single-commit replacement.
  Finance needs the before and after of corrections, the Module 5B pipeline will read these
  tables, and the brief requires Iceberg.

### Alternative C: Single-machine engine cleans, Iceberg stores

- **How it would work:** DuckDB cleans each month; the result is committed to Iceberg.
- **Why it is attractive:** could combine most of the speed with the history features.
- **Why rejected (for now):** not built or tested, and it means two engines to look after.
  It is the next step if the volume grows.

## Consequences

- **What this buys:** no new running costs; corrections, time travel and tags keep working;
  one month is usually rebuilt in 2 to 3 minutes of processing.
- **What this costs:** a full rebuild takes 51 minutes and misses the 20-minute target, which
  the single-machine engine meets on the same laptop. We accept this because full rebuilds
  are rare and monthly runs are routine.
- **What it costs the client if I am wrong:** slow rebuilds, not wrong figures. At 3x one
  month took 10 to 13 minutes in Spark, far over the 3-minute target.
- **What would make me revisit this:** monthly data approaching the size where a month
  takes over 3 minutes; full rebuilds becoming routine; or data too large for one machine.
  The first answer should be Alternative C, not a cluster.

## What this survives

- Three times today's volume on one machine, with the single-machine engine (measured).
- A challenge to the comparison: DuckDB wrote plain files while Spark also did the Iceberg
  work, and our Spark job could still be improved. Each figure is one run, but the gaps are
  far larger than the laptop's variation.
