#!/usr/bin/env bash
# Missing raw data, through the whole job. Uses copies of the 2% data and a scratch
# namespace, which it makes and drops.   work/tests/drill_missing_data.sh
set -euo pipefail
C=kk5a-spark-1 W=/home/jovyan/work NS=kloudkart_missing_check R=/home/jovyan/lake/experiments/missing_check
docker exec $C sh -c "test ! -e $R && test ! -e /home/jovyan/lake/warehouse/$NS" || { echo "Left over from an earlier run: $R or $NS"; exit 1; }
trap 'docker exec $C rm -rf $R /home/jovyan/lake/warehouse/$NS' EXIT
docker exec $C sh -c "mkdir $R && cp -r /home/jovyan/data/dev $R/part && cp -r $R/part $R/day \
  && rm \$(ls $R/part/clickstream/ingest_date=2025-08-07/*.parquet | sed -n 40p) && rm -r $R/day/clickstream/ingest_date=2025-08-14"
bad=0
expect() { # <name> <words the output must hold> <job options...>
  local name=$1 words=$2 out; shift 2
  out=$(docker exec $C spark-submit $W/jobs/build_history.py --month 2025-08 --namespace $NS "$@" 2>&1 | grep -vE ' (INFO|WARN) ' || true)
  if grep -q "$words" <<<"$out"; then echo "PASS  $name"; else echo "FAIL  $name"; bad=1; fi
  grep -E "read |rows now|missing:|STOPPED|succeeded" <<<"$out" | cut -c1-170 | sed 's/^/      /'
}
expect "complete data is built" "succeeded" --data /home/jovyan/data/dev
expect "one of a day's 96 files missing: stopped" "would lose rows" --data $R/part
expect "a whole day missing: stopped" "ingest_date=2025-08-14" --data $R/day
expect "building the same complete month again is fine" "succeeded" --data /home/jovyan/data/dev
expect "fewer rows accepted with a reason" "succeeded" --data $R/part --accept-less-data "drill: file lost for good"
exit $bad
