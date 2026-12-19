"""Are the repeated February 2026 events exact copies? Compares every column,
treating two blanks as equal (a plain `=` or count(distinct) ignores blanks).

Run from resources/:
    docker compose exec spark spark-submit /home/jovyan/work/experiments/check_repeat_copies.py
    /home/jovyan/data/history
"""

import sys
from pathlib import Path

sys.path.insert(0, "/home/jovyan/work")
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F

from lib import schemas as S  # noqa: E402

spark = SparkSession.builder.appName("check-repeat-copies").config("spark.sql.session.timeZone", "UTC").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
folders = sorted(str(p) for p in Path(sys.argv[1], "clickstream").glob("ingest_date=2026-02-*"))
e = (
    spark.read.schema(S.CLICKSTREAM_NEW)
    .parquet(*folders)
    .withColumn("folder", F.regexp_extract(F.input_file_name(), r"ingest_date=([\d-]+)", 1))
)
a, b = e.alias("a"), e.alias("b")
pairs = a.join(b, (F.col("a.event_id") == F.col("b.event_id")) & (F.col("a.folder") < F.col("b.folder")))
cols = [c for c in S.CLICKSTREAM_NEW.fieldNames() if c != "event_id"]
pairs.agg(
    F.count("*").alias("pairs"),
    *[F.count_if(~F.col(f"a.{c}").eqNullSafe(F.col(f"b.{c}"))).alias(f"diff_{c}") for c in cols],
).show(truncate=False)
spark.stop()
