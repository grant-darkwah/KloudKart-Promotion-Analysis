#!/usr/bin/env bash
# Rehearse a killed write on a TEST copy: start a month build, then kill -9 it.
#   work/tests/drill_kill.sh <namespace> <YYYY-MM> writing|between <raw data folder>
# writing: killed while events files are being written, before any commit.
# between: killed after events are committed, before order_lines are.
set -euo pipefail
[ "$1" != kloudkart ] || { echo "Refusing: this is the real namespace"; exit 1; }
docker exec -i kk5a-spark-1 bash -s "$@" <<'IN'
ns=$1 month=$2 when=$3 data=$4
T=/home/jovyan/lake/warehouse/$ns; mark=$(mktemp)
pgrep -f jobs/ >/dev/null && { echo "Another job is running"; exit 1; }
job="build_history.py --month $month --namespace $ns --data $data"
[ "$when" = writing ] && look="$T/events/data *.parquet" || look="$T/events/metadata *.metadata.json"
set -f; set -- $look
spark-submit /home/jovyan/work/jobs/$job >/tmp/drill_$when.log 2>&1 &
until [ -n "$(find $1 -name "$2" -newer $mark | head -1)" ]; do
  kill -0 $! 2>/dev/null || { echo "The job ended before the kill"; exit 1; }; sleep 0.02
done
[ "$when" = writing ] && sleep 3
pkill -9 -f -- "$job"
echo "killed at $(date -u +%T) UTC, $when"; wait $! 2>/dev/null; echo "exit code $?"; sleep 1
echo "job processes left: $(pgrep -f -- "$job" | wc -l)"
echo "events files written since the start: $(find $T/events/data -name '*.parquet' -newer $mark | wc -l), $(find $T/events/data -name '*.parquet' -newer $mark -printf '%s\n' | awk '{s+=$1} END {printf "%.1f", s/1e6}') MB"
for t in events order_lines rejects; do echo "$t commits since the start: $(find $T/$t/metadata -name '*.metadata.json' -newer $mark | wc -l)"; done
rm $mark
IN
