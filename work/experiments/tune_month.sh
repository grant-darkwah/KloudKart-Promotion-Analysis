#!/usr/bin/env bash
# Time one month's build with each tuning setting, in lake.kloudkart_tune only.
#   work/experiments/tune_month.sh 2026-05 3
# Variants take turns, so a slow spell on the machine affects all of them.
# A fingerprint per variant (first round) shows whether the rows are the same.
set -euo pipefail
month=${1:?month}; rounds=${2:-3}
cd "$(dirname "$0")/../../resources"
W=/home/jovyan/work; res=../work/experiments/results; csv=$res/tuning_runs.csv
[ -f "$csv" ] || echo "started,month,variant,round,run_id,job_seconds,wall_seconds" > "$csv"
ex() { docker compose exec -T "$@"; }
build() { # variant even_write shuffle_partitions round; EXTRA holds further switches
  local t0 out; t0=$(date +%s); local at; at=$(date -u +%FT%TZ)
  out=$(ex -e KK_EVEN_WRITE="$2" -e KK_SHUFFLE_PARTITIONS="$3" ${EXTRA:-} spark spark-submit \
        $W/jobs/build_history.py --month "$month" --namespace kloudkart_tune 2>/dev/null)
  local line; line=$(grep 'succeeded in' <<<"$out")
  echo "$at,$month,$1,$4,$(awk '{print $2}' <<<"$line"),$(awk '{print $5}' <<<"$line" | tr -d s),$(( $(date +%s) - t0 ))" | tee -a "$csv"
}
case "${3:-write}" in
  write) VARIANTS=("before 0 200 -e KK_ALL_EXPORTS=1 -e KK_FULL_DEDUPE=1" "even_write 1 200 -e KK_ALL_EXPORTS=1 -e KK_FULL_DEDUPE=1"
                   "even_write_32 1 32 -e KK_ALL_EXPORTS=1 -e KK_FULL_DEDUPE=1") ;;
  clean) VARIANTS=("step2_start 1 32 -e KK_ALL_EXPORTS=1 -e KK_FULL_DEDUPE=1" "fewer_exports 1 32 -e KK_FULL_DEDUPE=1"
                   "fewer_exports_fast_dedupe 1 32") ;;
  now)   VARIANTS=("now 1 32") ;;  # the code as it stands
esac
for r in $(seq "$rounds"); do
  for v in "${VARIANTS[@]}"; do
    read -r name even parts EXTRA <<<"$v"; build "$name" "$even" "$parts" "$r"
    if [ "$r" = 1 ]; then ex spark spark-submit $W/jobs/fingerprint.py --namespace kloudkart_tune \
      --out "$W/tests/output/tune_$name.json" >/dev/null 2>&1; fi
  done
done
