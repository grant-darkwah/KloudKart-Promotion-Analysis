# ADR-006: Accept uneven tasks when writing events, and keep one task per product group

- **Status:** Accepted
- **Date:** 2026-12-19
- **Decision owner:** Grant Sarfo Darkwah

## Context

Iceberg's default gave a whole month of events to one task while three CPUs waited. Sharing
the write between four tasks cut the May 2026 rebuild from 320 s to 225 s. ADR-004 then sent
each product group to one task, and the groups are not equal: in March 2026 the biggest is
19.8% of events and the busiest task wrote 36% of them (`runtime_report.md`, Uneven work).

## Decision

Keep sharing out events by a hash of the product group, and accept the imbalance. Fairer
splits balanced the tasks but showed no clear gain in time.

## Alternatives considered

### Alternative A: Split by ranges of product groups

- **How it would work:** Spark samples the month, then gives each task a run of groups.
- **Why it is attractive:** the busiest task is smaller and a month is still 14 files.
- **Why rejected:** 25.9 s against 22.4 s. The sampling pass uses up what balance saves.

### Alternative B: Split by ranges of product group and time

- **How it would work:** as A, but a big group can be cut between tasks by time.
- **Why it is attractive:** nearly even tasks, whatever the size of a group.
- **Why rejected:** 28.8 s, and 21 files a month instead of 14.

### Alternative C: Do not move rows before writing

- **How it would work:** four tasks each write whatever rows they already hold.
- **Why it is attractive:** perfectly even, and no shuffle.
- **Why rejected:** 22.2 s is no real gain, and it makes 56 files a month instead of 14.

## Consequences

- **What this buys:** joint fewest files, and no tested way was clearly faster.
- **What this costs:** CPUs wait near the end of the write: 3-4 s in the test, about 12 s in
  one full monthly build.
- **What it costs the client if I am wrong:** a few seconds a month. No figure changes:
  all four ways wrote the same rows.
- **What would make me revisit this:** one product group passing a quarter of a month's
  events, data volume tripling, or the write stage spilling to disk.

## What this survives

- New product groups: the hash places them without any change to the code.
- Being reversed: it is one line in `lib/tables.py`, and existing files can stay as they are.
