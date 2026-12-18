#!/usr/bin/env bash
# Build months in lake.kloudkart_tune with the current code and check that every
# row equals the real table.   work/tests/compare_with_real.sh 2025-11 2026-02
set -euo pipefail
cd "$(dirname "$0")/../../resources"
W=/home/jovyan/work; out=$W/tests/output
run() { docker compose exec -T spark spark-submit "$@" 2>/dev/null; }
for m in "$@"; do run $W/jobs/build_history.py --month "$m" --namespace kloudkart_tune | tail -1; done
run $W/jobs/fingerprint.py --namespace kloudkart_tune --out $out/tune_now.json
run $W/jobs/fingerprint.py --namespace kloudkart --out $out/real_now.json
python3 - "$@" <<'PY'
import json, sys
t, r = (json.load(open(f"../work/tests/output/{n}_now.json")) for n in ("tune", "real"))
bad = 0
for m in sys.argv[1:]:
    for table in r:
        a, b = ((x[table].get(m) or {}) for x in (t, r))
        same = (a.get("rows"), a.get("content")) == (b.get("rows"), b.get("content"))
        bad += not same
        print(f"{'SAME' if same else 'DIFFERENT'}  {m} {table}: {a.get('rows')} rows, real {b.get('rows')}")
sys.exit(1 if bad else 0)
PY
