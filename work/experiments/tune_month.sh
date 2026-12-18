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
build() { # variant even_write shuffle_partitions round
  local t0 out; t0=$(date +%s); local at; at=$(date -u +%FT%TZ)
  out=$(ex -e KK_EVEN_WRITE="$2" -e KK_SHUFFLE_PARTITIONS="$3" spark spark-submit \
        $W/jobs/build_history.py --month "$month" --namespace kloudkart_tune 2>/dev/null)
  local line; line=$(grep 'succeeded in' <<<"$out")
  echo "$at,$month,$1,$4,$(awk '{print $2}' <<<"$line"),$(awk '{print $5}' <<<"$line" | tr -d s),$(( $(date +%s) - t0 ))" | tee -a "$csv"
}
for r in $(seq "$rounds"); do
  for v in "before 0 200" "even_write 1 200" "even_write_32 1 32"; do
    set -- $v; build "$1" "$2" "$3" "$r"
    if [ "$r" = 1 ]; then ex spark spark-submit $W/jobs/fingerprint.py --namespace kloudkart_tune \
      --out "$W/tests/output/tune_$1.json" >/dev/null 2>&1; fi
  done
done
