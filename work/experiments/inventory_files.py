"""List the raw files and group them by the schema written in their footers.

Reads only Parquet footers (columns, types, row counts), never the rows.

Run from resources/:
    docker compose exec spark python /home/jovyan/work/experiments/inventory_files.py /home/jovyan/data/history
"""

import os
import sys
from collections import defaultdict
from pathlib import Path

import pyarrow.parquet as pq

root = Path(sys.argv[1])

print("=== Non-Parquet files, and anything that is not a plain data file")
for p in sorted(root.rglob("*")):
    if p.is_file() and p.suffix != ".parquet":
        print(f"  {p.relative_to(root)}  {p.stat().st_size:,} bytes")

for source in ("clickstream", "orders"):
    groups = defaultdict(list)
    for p in sorted((root / source).rglob("*.parquet")):
        f = pq.ParquetFile(p)
        schema = tuple((c.name, str(c.type)) for c in f.schema_arrow)
        codec = f.metadata.row_group(0).column(0).compression if f.metadata.num_row_groups else "none"
        groups[(schema, codec)].append((str(p.relative_to(root)), p.stat().st_size, f.metadata.num_rows))

    total = sum(r for g in groups.values() for *_, r in g)
    print(f"\n=== {source}: {sum(map(len, groups.values())):,} files, {total:,} rows, "
          f"{len(groups)} distinct schema(s)")
    for i, ((schema, codec), files) in enumerate(sorted(groups.items(), key=lambda kv: kv[1][0][0]), 1):
        sizes = sorted(s for _, s, _ in files)
        print(f"\n--- schema {i}: {len(files):,} files, {sum(r for *_, r in files):,} rows, "
              f"{sum(sizes) / 2**20:,.0f} MB, codec {codec}")
        print(f"    file size min/median/max: {sizes[0]:,} / {sizes[len(sizes) // 2]:,} / {sizes[-1]:,} bytes")
        print(f"    first: {files[0][0]}\n    last:  {files[-1][0]}")
        for name, typ in schema:
            print(f"      {name:<20} {typ}")

print("\n=== every order file")
for p in sorted((root / "orders").rglob("*.parquet")):
    print(f"  {p.relative_to(root)}  {p.stat().st_size:>10,} bytes  {pq.ParquetFile(p).metadata.num_rows:>8,} rows")
