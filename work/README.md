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

## Tests

Run one at a time. Each prints PASS or FAIL for every check.

| Test | What it proves |
|---|---|
| `tests/check_rules.py` | Every cleaning decision in `data_findings.md` holds in the tables |
| `tests/check_promotions.py` | Promotion figures equal a separate calculation (run `experiments/hourly_sales.py` first) |
| `tests/test_month_rerun.sh` | Redoing a month gives the same rows and leaves other months alone |
| `tests/check_fresh_build.sh` | A build from empty tables keeps the figures from before the corrections |
| `tests/check_bad_files.py` | 13 kinds of bad raw file are stopped with a clear message |
| `tests/check_missing_data.py`, `tests/drill_missing_data.sh` | Missing raw data is stopped |
| `tests/check_correction_reason.py` | Adding the reason column changed nothing else |
| `tests/check_maintenance.py`, `tests/check_months_to_compact.py` | Maintenance changes no row and picks the right months |
| `tests/check_single_machine.py` | The single-machine rebuild gives the same rows |
| `tests/compare_with_real.sh` | Months built by the current code equal the real tables |
| `tests/drill_kill.sh` | Rehearses a killed job on a test copy |

Formatting and lint rules are in `pyproject.toml`: `ruff format .` and `ruff check .`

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
