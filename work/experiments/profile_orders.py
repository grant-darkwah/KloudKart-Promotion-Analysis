"""Look for problems in the raw order exports. Changes nothing.

Run from resources/:
    docker compose exec spark spark-submit /home/jovyan/work/experiments/profile_orders.py /home/jovyan/data/history
"""

import sys
from pathlib import Path

sys.path.insert(0, "/home/jovyan/work")
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F

from lib import schemas as S  # noqa: E402

root = sys.argv[1]
spark = SparkSession.builder.appName("profile-orders").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")


def show(title, df, n=40):
    print(f"\n=== {title}")
    df.show(n, truncate=False)


folders = sorted(p for p in Path(root, "orders").iterdir() if p.is_dir())
old = [str(p) for p in folders if p.name.split("=")[1] < S.ORDERS_NEW_FROM]
new = [str(p) for p in folders if p.name.split("=")[1] >= S.ORDERS_NEW_FROM]


def read(schema, paths):
    return (
        spark.read.schema(schema)
        .parquet(*paths)
        .withColumn("export", F.regexp_extract(F.input_file_name(), r"export_date=([\d-]+)", 1))
        .withColumn("customer_raw", F.col("customer_id").cast("string"))
        .drop("customer_id")
    )


o = read(S.ORDERS_OLD, old).unionByName(read(S.ORDERS_NEW, new)).cache()
key = ["order_id", "line_no"]
line = [c for c in o.columns if c not in ("export", "exported_at")]

show(
    "What each export covers",
    o.groupBy("export")
    .agg(
        F.count("*").alias("rows"),
        F.countDistinct("order_id").alias("orders"),
        F.min("order_ts").alias("first_order"),
        F.max("order_ts").alias("last_order"),
        F.min("exported_at").alias("exported_from"),
        F.max("exported_at").alias("exported_to"),
    )
    .orderBy("export"),
)

per_key = o.groupBy(key).agg(F.count("*").alias("copies"), F.countDistinct("export").alias("exports"))
show("How often each (order_id, line_no) appears", per_key.groupBy("copies", "exports").count().orderBy("copies"))
show(
    "Which exports share keys",
    o.join(per_key.where("copies > 1"), key)
    .groupBy(*key)
    .agg(F.array_sort(F.collect_list("export")).alias("exports"))
    .groupBy("exports")
    .count()
    .orderBy(F.desc("count")),
)

a = o.where("export = '2025-12-02'").alias("a")
b = o.where("export = '2026-01-05'").alias("b")
both = a.join(b, key, "full")
cols = [c for c in line if c not in key]
show(
    "November 2025: 2 December export compared with 5 January export",
    both.agg(
        F.count_if(F.col("a.product_id").isNull()).alias("only_in_jan"),
        F.count_if(F.col("b.product_id").isNull()).alias("only_in_dec"),
        *[F.count_if(~F.col(f"a.{c}").eqNullSafe(F.col(f"b.{c}"))).alias(f"diff_{c}") for c in cols],
    ),
)

show("Missing values", o.select(*[F.count_if(F.col(c).isNull()).alias(c) for c in line]))
show(
    "Number ranges",
    o.select("quantity", "unit_price_ghs", "discount_ghs", "line_no", "product_id").summary(
        "min", "1%", "50%", "99%", "max"
    ),
)
for c in ("status", "channel", "city"):
    show(
        f"Values of {c}",
        o.groupBy(c)
        .agg(F.count("*").alias("rows"), F.min("export").alias("first_export"), F.max("export").alias("last_export"))
        .orderBy(F.desc("rows")),
    )
show(
    "Shape of customer_id (9 = any digit)",
    o.groupBy(
        F.regexp_replace("customer_raw", r"\d+", "9").alias("shape"),
        (F.col("export") >= S.ORDERS_NEW_FROM).alias("new_platform"),
    ).agg(F.count("*").alias("rows"), F.min("customer_raw").alias("example")),
)
show("Shape of order_id", o.groupBy(F.regexp_replace("order_id", r"\d", "9").alias("shape")).count())
show(
    "Suspicious money",
    o.agg(
        F.count_if(F.expr("quantity <= 0")).alias("qty_not_positive"),
        F.count_if(F.expr("unit_price_ghs <= 0")).alias("price_not_positive"),
        F.count_if(F.expr("discount_ghs < 0")).alias("negative_discount"),
        F.count_if(F.expr("discount_ghs > quantity * unit_price_ghs")).alias("discount_above_gross"),
        F.count_if(F.expr("promo_code is not null and discount_ghs = 0")).alias("promo_without_discount"),
        F.count_if(F.expr("promo_code is null and discount_ghs > 0")).alias("discount_without_promo"),
    ),
)
spark.stop()
