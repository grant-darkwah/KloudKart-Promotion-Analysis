"""Where does Adwoa's script use its memory?

Repeats the loading steps of analyst_promo_report.py, unchanged in logic, and
prints memory after each one. Her script itself is not modified.

Run from resources/ (same 2 GB / 2 CPU limits as the baseline):
    docker compose --profile baseline run --rm pandas \
        /home/jovyan/work/experiments/pandas_memory_profile.py /home/jovyan/data/dev
"""

import glob
import os
import resource
import sys

import pandas as pd

data = sys.argv[1]


def now_mb():
    with open("/proc/self/status") as f:
        return next(int(line.split()[1]) for line in f if line.startswith("VmRSS")) / 1024


def report(step):
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024
    print(f"{step:<34} now {now_mb():7.0f} MB   peak {peak:7.0f} MB", flush=True)


report("start (pandas imported)")
products = pd.read_parquet(os.path.join(data, "reference", "products.parquet"))
files = sorted(glob.glob(os.path.join(data, "clickstream", "**", "*.parquet"), recursive=True))
disk_mb = sum(os.path.getsize(f) for f in files) / 2**20
frames = [pd.read_parquet(f) for f in files]
report("1. every event file in a list")
events = pd.concat(frames, ignore_index=True)
report("2. concat (list still held)")
del frames  # in her script this happens when load_folder() returns
report("3. list released")
events["event_ts"] = pd.to_datetime(events["event_ts"], utc=True).dt.tz_localize(None)
report("4. timestamps converted")
events = events.merge(products[["product_id", "category"]], on="product_id", how="left")
report("5. merged with products")

sizes = events.memory_usage(deep=True).drop("Index").sort_values(ascending=False) / 2**20
print(f"\n{len(files):,} files, {len(events):,} events, {disk_mb:.0f} MB on disk, "
      f"{sizes.sum():.0f} MB as a DataFrame")
used = {"event_ts", "product_id", "category", "event_type"}
print("\ncolumn                     MB   used by the report?")
for name, mb in sizes.items():
    print(f"{name:<22} {mb:6.1f}   {'yes' if name in used else 'NO'}")
print(f"\nShare of memory in unused columns: {sizes[[c not in used for c in sizes.index]].sum() / sizes.sum():.0%}")
