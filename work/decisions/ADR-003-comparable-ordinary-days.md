# ADR-003: Compare each promotion with the same weekday and hours, up to 4 weeks either side

- **Status:** Accepted
- **Date:** 2026-12-18
- **Decision owner:** Grant Sarfo Darkwah

## Context

Nana needs to know what promotions did compared with comparable ordinary days. The
existing report compares them with nothing. The definition of "ordinary" changes the
answer: Black Friday 2024 is 2.0 or 2.5 times normal orders depending on the choice.

## Decision

Ordinary sales are the average of the same hours on the same weekday, up to 4 weeks
either side, leaving out every day with a promotion and the 12-13 July 2025 closure.
December days are compared only with December days. Results are shown for the sale's
category and for the whole shop, with the wholesale customer in separate columns.

## Alternatives considered

Each was tested on 604 days with no promotion, where a good definition should predict
actual sales (`experiments/compare_baselines.py`). Errors are for two-hour order counts.

| Definition | Typical miss | December bias |
|---|---|---|
| A. Same weekday, week before only | 9.2% | -2% |
| B. 4 weeks either side, promotion days left in | 9.1% | +16% |
| C. As B, promotion days removed | 7.9% | +25% |
| **D. As C, December only with December (chosen)** | **7.1%** | **0%** |
| E. As D, 2 weeks either side | 7.3% | -3% |
| F. Any weekday within 2 weeks, otherwise as D | 8.7% | -2% |

- **A** has no usable day 11% of the time and rests on one day.
- **E** is nearly as good but halves the days behind each comparison.
- **Sale category only** was rejected: other categories fall to about 10% of normal
  revenue during a flash sale, so it would hide sales that lost money overall.

## Consequences

- **What this buys:** the smallest error tested, and a visible number of days per row.
- **What this costs:** some comparisons are thin: 2 days for Black Friday 2025, at
  least 3 for every flash sale.
- **What it costs the client if I am wrong:** a typical two-hour revenue estimate is
  about 11% out. Small next to most flash sales, but FS2609B (Fashion) comes out 1%
  below ordinary and should be read as break-even.
- **What would make me revisit this:** longer promotions, or promotions on most weeks,
  which would leave too few ordinary days.

## Which orders count

Cancelled and returned lines are left out, because the shop did not keep that money;
returned revenue has its own column. Pending lines count, with their value shown: 73%
of Black Friday 2024's retail revenue is still marked pending, and none of 2025's.
