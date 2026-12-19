"""Does maintenance find exactly the months that need compacting? Works on a scratch table it makes and drops.

spark-submit /home/jovyan/work/tests/check_months_to_compact.py
"""

import sys
from datetime import date

sys.path.insert(0, "/home/jovyan/work")
from lib import maintenance as M  # noqa: E402
from lib import tables as T
from lib.session import get_spark  # noqa: E402

spark = get_spark("check-months-to-compact")
NS = "kloudkart_compact_check"
E, bad = f"lake.{NS}.events", 0
JAN, FEB, MAR = date(2026, 1, 1), date(2026, 2, 1), date(2026, 3, 1)


def ok(name, got, want):
    global bad
    bad += got != want
    print(f"{'PASS' if got == want else 'FAIL'}  {name}: {got}", flush=True)


def add(month):
    spark.sql(f"""INSERT INTO {E} SELECT /*+ COALESCE(1) */ event_id, 10000 + cast(event_id AS int) * 100,
                  timestamp_ntz'{month} 10:00:00' FROM VALUES ('0'), ('1'), ('2') v(event_id)""")


spark.sql(f"CREATE NAMESPACE lake.{NS}")  # fails if it exists, so nothing of anyone's is dropped
try:
    spark.sql(
        f"CREATE TABLE {E} (event_id STRING, product_id INT, event_ts TIMESTAMP_NTZ) "
        "USING iceberg PARTITIONED BY (months(event_ts))"
    )
    add(JAN), add(FEB)
    ok("layout never changed: nothing to do", M.months_to_compact(spark, E), [])
    T.group_events_by_product(spark, NS)
    ok("layout just changed, one old file a month: every month", M.months_to_compact(spark, E), [JAN, FEB])
    add(MAR)
    ok("a month written in the new layout is left alone", M.months_to_compact(spark, E), [JAN, FEB])
    M.compact_events(spark, E, JAN)
    ok("a compacted month is left alone", M.months_to_compact(spark, E), [FEB])
    add(MAR)
    ok("a month with extra files is found", M.months_to_compact(spark, E), [FEB, MAR])
    ok("rows", spark.table(E).count(), 12)
finally:
    spark.sql(f"DROP TABLE IF EXISTS {E} PURGE")
    spark.sql(f"DROP NAMESPACE lake.{NS}")
    spark.stop()
sys.exit(1 if bad else 0)
