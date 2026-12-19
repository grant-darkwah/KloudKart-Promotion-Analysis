"""Which step inside the slow cleaning stage costs the time? Writes nothing to lake tables.

    spark-submit /home/jovyan/work/experiments/profile_month_steps.py
May 2026 events, one step added at a time. 'noop' computes every row and discards it.
"""

import shutil
import sys
import time
from concurrent.futures import ProcessPoolExecutor
from datetime import date
from multiprocessing import get_context

sys.path.insert(0, "/home/jovyan/work")


def footer_rows(paths):
    import pyarrow.parquet as pq

    return sum(len(f.schema_arrow) and f.metadata.num_rows for f in map(pq.ParquetFile, paths))


if __name__ == "__main__":
    from pyspark import StorageLevel
    from pyspark.sql import functions as F

    from lib import clean, contract, raw
    from lib import rules as R
    from lib import schemas as S
    from lib.session import get_spark

    root, month = "/home/jovyan/data/history", date(2026, 5, 1)
    t = time.time()
    files = contract.check_raw_files(root)
    print(f"footer check, as the pipeline does it: {time.time() - t:.1f}s", flush=True)
    t = time.time()
    p = [f.path for f in files]
    with ProcessPoolExecutor(4, mp_context=get_context("spawn")) as pool:
        n = sum(pool.map(footer_rows, [p[i::16] for i in range(16)]))
    print(f"footer read, 4 processes: {time.time() - t:.1f}s ({n:,} rows)", flush=True)

    spark = get_spark("profile-steps")
    spark.conf.set("spark.sql.shuffle.partitions", "32")
    paths = raw.files_for_month(files, "events", month, R.FIRST_MONTH, R.LAST_MONTH)
    plain = spark.read.schema(S.CLICKSTREAM_NEW).parquet(*paths)
    withfile = raw.read_files(spark, S.CLICKSTREAM_NEW, paths)
    unified = clean.unify_events(raw.read_files(spark, S.CLICKSTREAM_OLD, []), withfile).where(
        F.col("batch_month") == F.lit(month)
    )
    noop = lambda d: d.write.format("noop").mode("overwrite").save()  # noqa: E731

    def timed(label, action):
        t = time.time()
        action()
        print(f"{label}: {time.time() - t:.1f}s", flush=True)

    timed("warm-up (read, discard)", lambda: noop(plain))
    timed("1. read only", lambda: noop(plain))
    timed("2. + source_file", lambda: noop(withfile))
    timed("3. + clean columns (unify)", lambda: noop(unified))
    cached = unified.persist(StorageLevel.MEMORY_AND_DISK)
    timed("4. + cache", cached.count)
    cached.unpersist(blocking=True)
    spark.conf.set("spark.sql.inMemoryColumnarStorage.compressed", "false")
    cached = unified.persist(StorageLevel.MEMORY_AND_DISK)
    timed("4b. + cache, not compressed", cached.count)
    timed("5. read back from cache", lambda: noop(cached))
    tmp = "/tmp/profile_month_steps"
    timed(
        "6. cache -> parquet zstd, 4 files",
        lambda: cached.coalesce(4).write.mode("overwrite").option("compression", "zstd").parquet(tmp),
    )
    cached.unpersist()
    timed(
        "7. no cache: raw -> clean -> parquet, 4 files",
        lambda: unified.coalesce(4).write.mode("overwrite").option("compression", "zstd").parquet(tmp),
    )
    shutil.rmtree(tmp, ignore_errors=True)
    spark.stop()
