# Recovery runbook: Kloud Kart curated history

*Version 2. Every step was rehearsed on test copies on 18 December 2026
(`postmortems/rehearsal-2026-12-18.md`). The real drills have not happened yet.*

Who this is for: anyone on call, including someone who did not write the code.
Everything runs from the `resources/` folder on the lab machine.

## Rules that keep you safe

1. **One writer at a time.** The catalog lives on a plain disk and cannot referee
   two jobs writing at once. Before starting any job, check nothing else runs:
   `docker compose exec spark pgrep -af jobs/` must print nothing.
2. **Never edit or delete anything under `/home/jovyan/data`.** The raw exports are
   evidence. Every fix happens in the tables.
3. **Re-running is safe.** A month is *replaced*, never added to, so running it
   twice gives the same result as running it once.

**To run a query from this page:** `docker compose exec spark spark-sql -e "<the query>"`.
It starts with a lot of log lines; the answer is at the end. Always write table names in
full, starting with `lake.`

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
   unit), or a file is missing or damaged. Nothing was written for the month it stopped on. **Do not re-run until
   the cause is understood:** the message names each file and column. Tell the
   data owner; if the change is genuine and understood, update `lib/schemas.py` or
   `lib/rules.py`, then re-run.
   **If a new export arrives in a folder of its own,** no job reads it until you ask. Check it
   by adding `--data <that folder>` to the command in section 4, with `--namespace kloudkart_check`.
   It stops and names any changed column.
   **If it says raw data is missing, or a month would lose rows,** go to section 7.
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
3. **Compare the run IDs in the last part of `run_status.py`.** The three tables are
   committed one after another, so a kill *between* commits leaves the killed run's ID on
   `events` and an older one on `order_lines`. If so, tell Adwoa not to use that month
   yet. Step 4 puts all three back in step.
4. Re-run every month in the run's scope that is not in `months_finished` (section 4).
   Afterwards `run_status.py` must show the new run's ID on all three tables.
5. **List what the killed run left behind,** before re-running anything. Use the run's start
   time from `run_status.py`:
   ```bash
   docker compose exec spark find /home/jovyan/lake/warehouse/kloudkart -path '*/data/*' -name '*.parquet' -newermt '<start time, UTC>' -size +0 -printf '%s bytes  %p\n'
   ```
   For a table with no new snapshot, all its files listed here are leftovers. Keep the list.
6. **Delete them after 24 hours.** Readers never see them, and Iceberg refuses to delete
   younger files. The next day, with no job running:
   ```bash
   docker compose exec spark spark-submit /home/jovyan/work/jobs/maintain_tables.py --namespace kloudkart --steps look,orphans --orphan-hours 24
   ```
   Compare what it deleted with your list, and add the result to the post-mortem. If nobody
   does this, normal maintenance deletes them after 72 hours (section 6).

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
   stay in step:
   ```sql
   CALL lake.system.rollback_to_snapshot('lake.kloudkart.events', <snapshot_id>)
   ```
   `run_status.py` then shows that run's ID on all three. To undo a rollback, use
   `CALL lake.system.set_current_snapshot('lake.kloudkart.events', <snapshot_id>)`.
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

## 7. Missing data

The job stops before changing a month if a delivery has not arrived, or if the rebuilt
month would hold fewer rows than the stored one. The stored month is still complete and
safe to use.

1. The message names the missing folder or export, or the table and how many rows it would
   lose. In the second case look for a day with fewer files or much smaller files than its
   neighbours.
2. **Ask the data owner to send it again,** then re-run the month (section 4).
3. **Only if it will never come,** or fewer rows is right (a new reject rule, for example),
   and the person who owns the figures agrees:
   ```bash
   docker compose exec spark spark-submit /home/jovyan/work/jobs/build_history.py --month 2026-03 --accept-less-data "who agreed, and why"
   ```
   The reason is kept in the run log and shown by `run_status.py`. The month before can
   still be restored with section 5.

**What it cannot catch:** a month built for the first time with part of a day missing. There
is nothing stored to compare it with, and a day's number of files varies.
