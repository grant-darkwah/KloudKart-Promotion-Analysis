# Kloud Kart promotion history: how to run it

Run every command from `resources/`. Set up `.env`, the containers and the raw exports first,
as in `resources/README.md`. Run one job at a time: the tables allow one writer.

## Build everything, in this order

| Step | Command (after `docker compose exec spark spark-submit /home/jovyan/work/`) | Takes about |
|---|---|---|
| 1. Curated tables, all 24 months | `jobs/build_history.py --all` | 51 min |
| 2. Finance's corrections, keeping the version before them | `jobs/apply_corrections.py` | 1½ min |
| 3. Promotion results before the corrections, kept as a tagged version | `jobs/build_promotions.py --orders-tag before_finance_corrections` | 3-4 min |
| 4. Promotion results with the corrections, the figures to use | `jobs/build_promotions.py` | 3-4 min |
| 5. Did it all finish? | `jobs/run_status.py` | under 1 min |

On empty tables, step 1 leaves the corrections out on purpose and says so at the end. Step 2
saves that version, then corrects it. After that, step 1 and single months always include the
corrections. `tests/check_fresh_build.sh` checks this on the small copy.

## Day to day

| Task | Command |
|---|---|
| Redo one month | `jobs/build_history.py --month 2026-03` |
| See what maintenance would do | `jobs/maintain_tables.py --namespace kloudkart --steps look` |
| Run maintenance | `jobs/maintain_tables.py --namespace kloudkart --steps compact,expire,orphans` |
| Something failed | `runbooks/recovery.md` |

## Where things are

| Folder or file | What it holds |
|---|---|
| `jobs/`, `lib/` | The jobs, and the code they share |
| `tests/` | Checks and drill rehearsals |
| `experiments/` | Measurements and their raw results |
| `decisions/` | Why it is built this way |
| `data_findings.md` | What was wrong with the exports |
| `runtime_report.md` | Every timing, and how to repeat it |
| `client_memo.md` | The answer for Nana |
| `improvement.md` | The check for missing data |
