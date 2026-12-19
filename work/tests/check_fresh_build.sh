#!/usr/bin/env bash
# From empty tables: does the "before corrections" version really hold the uncorrected figures,
# and does a month re-run keep the corrections? Uses March 2026 of the 2% copy, in a namespace
# of its own, which it removes at the end. About 6 minutes.
#   work/tests/check_fresh_build.sh
set -euo pipefail
docker exec -i kk5a-spark-1 bash -s <<'IN'
set -euo pipefail
W=/home/jovyan/work ns=kloudkart_freshcheck; DATA=/home/jovyan/data/dev
[ ! -e /home/jovyan/lake/warehouse/$ns ] || { echo "lake.$ns already exists; look at it first"; exit 1; }
! pgrep -f jobs/ >/dev/null || { echo "Another job is running"; exit 1; }
job() { spark-submit $W/jobs/$1 --namespace $ns --data $DATA "${@:2}" 2>/dev/null </dev/null | grep -E '^run|NEXT|before|after' || true; }
echo "1. build";          job build_history.py --month 2026-03
echo "2. corrections";    job apply_corrections.py
echo "3. month again";    job build_history.py --month 2026-03
cat > /tmp/fresh_check.py <<'PY'
import sys
sys.path.insert(0, "/home/jovyan/work")
from lib.corrections import TAG
from lib.session import get_spark
s, t = get_spark("check-fresh-build"), "lake.kloudkart_freshcheck"
q = f"SELECT count(*) n, sum(discount_ghs) d, count(correction_reason) r FROM {t}.order_lines {{}} WHERE promo_code = 'FS2603A' AND channel = 'app'"
before, after = s.sql(q.format(f"VERSION AS OF '{TAG}'")).first(), s.sql(q.format("")).first()
want = s.sql(f"SELECT sum(correct_discount_ghs) d, count(*) n FROM {t}.finance_corrections WHERE outcome = 'applied'").first()
print("before:", before, " after:", after, " Finance's list:", want)
checks = {"the tagged version has no discount on these lines": before.n > 0 and before.d == 0 and before.r == 0,
          "after a re-run the lines carry Finance's discounts and reasons": after.d == want.d and after.r == want.n > 0,
          "no line was gained or lost": before.n == after.n}
for name, ok in checks.items():
    print("PASS" if ok else "FAIL", name)
for (x,) in s.sql(f"SHOW TABLES IN {t}").select("tableName").collect():
    s.sql(f"DROP TABLE {t}.{x} PURGE")
s.sql(f"DROP NAMESPACE {t}")
s.stop()
sys.exit(0 if all(checks.values()) else 1)
PY
spark-submit /tmp/fresh_check.py 2>/dev/null; code=$?; rm /tmp/fresh_check.py; exit $code
IN
