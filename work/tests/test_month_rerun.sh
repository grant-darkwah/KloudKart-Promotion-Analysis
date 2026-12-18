#!/usr/bin/env bash
# Re-running one month must (1) give exactly the same rows as before and
# (2) leave every other month's files untouched. Run on the host, after a
# full build:   work/tests/test_month_rerun.sh 2026-02 [dev]
set -euo pipefail
month=${1:?usage: test_month_rerun.sh YYYY-MM [dataset]}
dataset=${2:-history}
ns=$([ "$dataset" = history ] && echo kloudkart || echo "kloudkart_$dataset")
cd "$(dirname "$0")/../../resources"
out=/home/jovyan/work/tests/output; docker compose exec -T spark mkdir -p "$out"
run() { docker compose exec -T spark spark-submit "$@" 2>/dev/null; }

run /home/jovyan/work/jobs/fingerprint.py --namespace "$ns" --out "$out/before.json"
run /home/jovyan/work/jobs/build_history.py --month "$month" --data "/home/jovyan/data/$dataset" | tail -2
run /home/jovyan/work/jobs/fingerprint.py --namespace "$ns" --out "$out/after.json"

python3 - "$month" ../work/tests/output/before.json ../work/tests/output/after.json <<'PY'
import json, sys
month, before, after = sys.argv[1], *(json.load(open(p)) for p in sys.argv[2:])
fails = []
for table in before:
    for m in sorted(set(before[table]) | set(after[table])):
        b, a = before[table].get(m), after[table].get(m)
        if m == month:
            if (b or {}).get("content") != (a or {}).get("content") or (b or {}).get("rows") != (a or {}).get("rows"):
                fails.append(f"{table} {m}: rows/content changed {b} -> {a}")
            elif b["files"] == a["files"]:
                fails.append(f"{table} {m}: was not rewritten")
        elif b != a:
            fails.append(f"{table} {m}: touched although only {month} was re-run")
    print(f"{table}: {len(before[table])} months compared")
print("\nFAIL:\n  " + "\n  ".join(fails) if fails else f"\nPASS: {month} re-run gives identical rows; no other month touched")
sys.exit(1 if fails else 0)
PY
