"""Check that Spark, Iceberg and the `lake` catalog work together.

Run from resources/:
    docker compose exec spark spark-submit /home/jovyan/work/jobs/smoke_test.py

It creates a tiny table, changes it, reads the old version back, then drops it.
"""

from pyspark.sql import SparkSession

TABLE = "lake.smoke.hello"

spark = SparkSession.builder.appName("smoke-test").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

print("Spark version :", spark.version)
print("Master        :", spark.sparkContext.master)

spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.smoke")
spark.sql(f"DROP TABLE IF EXISTS {TABLE} PURGE")
spark.sql(f"CREATE TABLE {TABLE} (id INT, note STRING) USING iceberg")

# Each write is one commit, and each commit creates one snapshot.
spark.sql(f"INSERT INTO {TABLE} VALUES (1, 'first'), (2, 'second')")
spark.sql(f"UPDATE {TABLE} SET note = 'corrected' WHERE id = 2")

snapshots = spark.sql(f"SELECT snapshot_id, operation FROM {TABLE}.snapshots ORDER BY committed_at").collect()
print("Snapshots     :", [s.operation for s in snapshots])


def note_for_2(version=""):
    """The note on row 2, now or at an earlier version."""
    return spark.sql(f"SELECT note FROM {TABLE} {version} WHERE id = 2").first().note


now = note_for_2()
before = note_for_2(f"VERSION AS OF {snapshots[0].snapshot_id}")
print("Value now     :", now)
print("Value before  :", before)

assert len(snapshots) == 2, "expected one snapshot per write"
assert (before, now) == ("second", "corrected"), "time travel returned the wrong value"

spark.sql(f"DROP TABLE {TABLE} PURGE")
spark.sql("DROP NAMESPACE lake.smoke")
print("SMOKE TEST PASSED")
spark.stop()
