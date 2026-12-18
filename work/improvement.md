# Improvement beyond the brief: stop before missing data replaces good data

## The problem it solves

The monthly job stopped on damaged or changed files, but not on files that never arrived.
We tested it on a small copy: with one day's shopper events removed, it reported success and
replaced a complete month with one missing 2,850 of 104,270 events. Nobody would have
known until a promotion on that day looked weak.

## What I built

Two checks in the monthly job. Both run before anything is replaced:

| Check | What it catches | Test result (2% copy) |
|---|---|---|
| Has everything arrived? | A missing day or month of events, or a missing orders export | Stopped, and named the missing day |
| Would the month lose rows? | Anything smaller: a lost part of a day | Stopped for 43 of 83,750 events, one of that day's 96 files |

- Complete data still goes through: all 24 months of the real file list pass the first check,
  and a full-size month (March 2026, test copy) rebuilt normally.
- If less data is right, the job needs a written reason, which is kept in the run log.
- What to do when it stops is in `runbooks/recovery.md`, section 7.

Code: `lib/contract.py` (`missing_deliveries`), `lib/checks.py` (`check_not_fewer`).
Tests: `tests/check_missing_data.py`, `tests/drill_missing_data.sh`.

## What it is worth to Nana

Promotion results rest on two-hour windows, so one lost file can hide part of a sale and
make a good promotion look poor. Now the good figures stay in place until the missing
file is found.

## What it cost

- **Run time:** at most about 3 seconds in a month that took 169 s to process.
- **Upkeep:** if the delivery schedule changes, the first check must be updated.
- **What it still misses:** part of a day missing the first time a month is built, because
  there is no stored month to compare with.
