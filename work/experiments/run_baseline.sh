#!/usr/bin/env bash
# Run Adwoa's unmodified script under the pinned 2 GB / 2 CPU limit and record
# what happened. Run on the host, from anywhere:
#     work/experiments/run_baseline.sh dev
#
# Appends one row to work/experiments/results/baseline_runs.csv
set -euo pipefail
dataset=${1:?usage: run_baseline.sh <dataset folder name>}
root=$(cd "$(dirname "$0")/../.." && pwd)
results="$root/work/experiments/results"; mkdir -p "$results"
csv="$results/baseline_runs.csv"
[ -f "$csv" ] || echo "run_at,dataset,exit_code,oom_killed,seconds,peak_process_mb,last_line" > "$csv"

cd "$root/resources"
name="kk5a-baseline-$dataset-$$"
BASELINE_DATASET=$dataset docker compose --profile baseline run -d --name "$name" pandas >/dev/null 2>&1
trap 'docker rm -f "$name" >/dev/null 2>&1 || true' EXIT

# Anonymous memory is what the program itself holds; file cache is excluded
# because the kernel can drop it whenever it needs room.
id=$(docker inspect -f '{{.Id}}' "$name")
stat=$(find /sys/fs/cgroup -type d -name "*$id*" 2>/dev/null | head -1)/memory.stat
peak=0
while [ "$(docker inspect -f '{{.State.Running}}' "$name")" = true ]; do
    now=$(awk '$1=="anon"{print int($2/1048576)}' "$stat" 2>/dev/null || true)
    if [ "${now:-0}" -gt "$peak" ]; then peak=$now; fi
    sleep 0.2
done

read -r code oom start end < <(docker inspect -f '{{.State.ExitCode}} {{.State.OOMKilled}} {{.State.StartedAt}} {{.State.FinishedAt}}' "$name")
secs=$(( $(date -d "$end" +%s) - $(date -d "$start" +%s) ))
last=$(docker logs "$name" 2>&1 | tail -1 | tr -d ',"')
row="$(date -Is),$dataset,$code,$oom,$secs,$peak,\"$last\""
echo "$row" >> "$csv"
docker logs "$name" 2>&1 | tail -5
echo "exit=$code oom_killed=$oom seconds=$secs peak_process_mb=$peak"
