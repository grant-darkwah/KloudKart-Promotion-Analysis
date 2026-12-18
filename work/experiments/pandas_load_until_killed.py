"""How far into the event files does Pandas get before the kernel kills it?

Loads files the way Adwoa's load_folder() does and reports progress.

Run from resources/:
    docker compose --profile baseline run --rm pandas \
        /home/jovyan/work/experiments/pandas_load_until_killed.py /home/jovyan/data/history
"""

import glob
import os
import sys

import pandas as pd

files = sorted(glob.glob(os.path.join(sys.argv[1], "clickstream", "**", "*.parquet"), recursive=True))
frames, rows = [], 0
for n, path in enumerate(files, 1):
    frames.append(pd.read_parquet(path))
    rows += len(frames[-1])
    print(f"file {n:,} of {len(files):,}, {rows:,} events held, last: {path}", flush=True)
print("loaded everything")
