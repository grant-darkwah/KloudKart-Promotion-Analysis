# Recovery runbook: Kloud Kart curated history

*Version 1, written before any drill. Steps marked **(to rehearse)** have not yet
been tried for real; Milestone 8 rehearses them and fixes this page.*

Who this is for: anyone on call, including someone who did not write the code.
Everything runs from the `resources/` folder on the lab machine.

## Rules that keep you safe

1. **One writer at a time.** The catalog lives on a plain disk and cannot referee
   two jobs writing at once. Before starting any job, check nothing else runs:
   `docker compose exec spark pgrep -af build_history` must print nothing.
2. **Never edit or delete anything under `/home/jovyan/data`.** The raw exports are
   evidence. Every fix happens in the tables.
3. **Re-running is safe.** A month is *replaced*, never added to, so running it
   twice gives the same result as running it once.

## Words used here

| Word | Meaning |
|---|---|
| Run | One execution of `build_history.py`, with a `run_id` |
| Snapshot | A saved version of a table. Every successful write creates one; readers only ever see a complete snapshot |
| Commit | The single step that makes a new snapshot the current one |
| Orphan files | Data files a killed job wrote but never committed. Invisible to readers; they only waste disk |

## 1. Did the last run finish?

```bash
docker compose exec spark spark-submit /home/jovyan/work/jobs/run_status.py
```

| `outcome` says | Meaning | Do |
|---|---|---|
| `SUCCEEDED` | Every month in its scope was written and checked | Nothing |
| `FAILED` | It stopped and recorded why. Months listed in `months_finished` are complete | Read the message. Go to section 2 |
| `NO END RECORDED` | Killed outright, or still running | Check for a process (rule 1). If none, it was killed: section 3 |

## 2. Recover from a failed run

1. Read the failure message printed by `run_status.py`.
2. **If it starts with `STOPPED`**, the raw data changed in a way the pipeline does
   not handle (a column renamed or retyped, an unexpected file, values in the wrong
   unit). Nothing was written for the month it stopped on. **Do not re-run until
   the cause is understood:** the message names each file and column. Tell the
   data owner; if the change is genuine and understood, update `lib/schemas.py` or
   `lib/rules.py`, then re-run.
3. **Any other error** (out of memory, disk full, a bug): fix the cause, then
   re-run the months *not* in `months_finished` (section 4). Finished months are
   already correct and need nothing.

## 3. Recover from a killed run

1. Confirm no process is running (rule 1).
2. See what each table looks like. Its newest snapshot is what Adwoa sees:
   ```sql
   SELECT committed_at, snapshot_id, operation, summary['run-id'] AS run_id
   FROM lake.kloudkart.events.snapshots ORDER BY committed_at DESC LIMIT 5
   ```
   Repeat for `order_lines` and `rejects`. A killed write leaves **no** snapshot,
   so the month being written still shows its previous, complete version.
3. **Known gap:** the three tables are committed one after another. If the kill
   came *between* commits, one table may hold the new version of a month and
   another the old one. Re-running the month (section 4) puts all three in step.
4. Re-run every month in the run's scope that is not in `months_finished`.
5. Clean up the orphan files the killed job left **(to rehearse)**:
   ```sql
   CALL lake.system.remove_orphan_files(table => 'kloudkart.events', dry_run => true)
   ```
   Check the list, then run again without `dry_run`. By default Iceberg only
   removes files older than 3 days, to protect jobs still writing; on the lab
   machine, with rule 1 checked, an `older_than` timestamp just before the killed
   run's start can be given.

## 4. Re-run one month safely

```bash
docker compose exec spark spark-submit /home/jovyan/work/jobs/build_history.py --month 2026-03
```

- Only that month changes, in each table. Other months are not read or rewritten.
- It ends with `run ... succeeded`. Confirm with section 1.
- It re-checks every raw file first, so a changed file anywhere stops it (section 2).

- Finance's corrections are applied again as part of the month, from the raw list.

**If Finance sends a new correction list,** apply it without rebuilding:

```bash
docker compose exec spark spark-submit /home/jovyan/work/jobs/apply_corrections.py
```

The tag `before_finance_corrections` is the order table as it was before any correction.
Do not roll back to it unless you mean to undo the corrections.

## 5. Roll a table back to a known-good version

Use this when a run *succeeded* but produced wrong numbers.

1. Find the last good run in `run_status.py`, and its snapshot in each table:
   ```sql
   SELECT snapshot_id, committed_at, summary['run-id'] AS run_id
   FROM lake.kloudkart.events.snapshots ORDER BY committed_at
   ```
2. Roll back **all three tables** to the snapshots from that same run, so they
   stay in step **(to rehearse)**:
   ```sql
   CALL lake.system.rollback_to_snapshot('kloudkart.events', <snapshot_id>)
   ```
3. Check the numbers, then record what you did in `postmortems/`.

Rolling back does not delete anything: the bad version stays in the table's
history until snapshot expiry removes it.

**How far back you can go:** maintenance forgets versions older than 30 days, but always
keeps the last 5 and any tagged version. Before relying on an older version, tag it:

```sql
ALTER TABLE lake.kloudkart.events CREATE TAG `keep_this` AS OF VERSION <snapshot_id>
```

## 6. Run maintenance

Run it when no other job is writing. Look first (changes no data), then run:

```bash
docker compose exec spark spark-submit /home/jovyan/work/jobs/maintain_tables.py --namespace kloudkart --steps look
docker compose exec spark spark-submit /home/jovyan/work/jobs/maintain_tables.py --namespace kloudkart --steps compact,expire,orphans
```

- No row changes. The job stops if a step changes the row count or the tags.
- **If it is killed during `compact`,** finished months stay finished and the others are
  untouched. Run it again: it continues with the months still to do.
- Files left by a killed write are deleted by `orphans` once they are 72 hours old.
  Never go below 24 hours: a younger file may belong to a write still running.
- To check every row, run `tests/check_maintenance.py --namespace kloudkart save` before
  and the same with `check` after (about 8 minutes).
