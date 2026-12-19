"""Make a raw history with three times the rows, for the scale test. Never writes under data/.

    python /home/jovyan/work/experiments/make_3x.py

The generator stops at scale 2, so every raw file is rewritten with its rows plus two
copies. Copies get their own event, session and order ids ("-2", "-3" at the end), so they
are new activity, not repeats. Files, folders and columns stay the same: each daily
export simply holds three times as much. Customers, products, promotions and Finance's
list are unchanged, so corrections touch the original order lines only.
"""

import shutil
import sys
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

SOURCE, TARGET = Path("/home/jovyan/data/history"), Path("/home/jovyan/lake/experiments/raw_3x")
IDS = ("event_id", "session_id", "order_id")


def triple(path):
    rows = pq.ParquetFile(path).read()
    parts = [rows]
    for suffix in ("-2", "-3"):
        copy = rows
        for name in set(IDS) & set(rows.column_names):
            i = copy.schema.get_field_index(name)
            copy = copy.set_column(
                i, copy.schema.field(i), pc.binary_join_element_wise(copy[name], pa.scalar(suffix), "")
            )
        parts.append(copy)
    target = TARGET / path.relative_to(SOURCE)
    target.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.concat_tables(parts), target)
    return rows.num_rows


if __name__ == "__main__":
    if TARGET.exists():
        sys.exit(f"{TARGET} already exists; remove it first")
    t0 = time.time()
    files = [p for folder in ("clickstream", "orders") for p in sorted((SOURCE / folder).rglob("*.parquet"))]
    with ProcessPoolExecutor(4) as pool:
        rows = sum(pool.map(triple, files, chunksize=50))
    for folder in ("reference", "corrections"):
        shutil.copytree(SOURCE / folder, TARGET / folder)
    print(f"{len(files):,} files: {rows:,} rows became {3 * rows:,} in {time.time() - t0:.0f}s")
