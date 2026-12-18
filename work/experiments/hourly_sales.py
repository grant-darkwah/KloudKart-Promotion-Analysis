"""Hourly sales by category, small enough to explore quickly. Read-only on lake.

    spark-submit /home/jovyan/work/experiments/hourly_sales.py
Writes tests/output/hourly_sales.csv. Cancelled and returned lines are left
out; delivered and pending count. The wholesale customer is kept in separate columns.
"""
import sys

sys.path.insert(0, "/home/jovyan/work")
from lib import raw  # noqa: E402
from lib.session import get_spark  # noqa: E402

spark = get_spark("hourly-sales")
spark.conf.set("spark.sql.shuffle.partitions", "8")

raw.read_products(spark, "/home/jovyan/data/history").createOrReplaceTempView("p")
df = spark.sql("""
    SELECT date_format(order_ts, 'yyyy-MM-dd') AS day, hour(order_ts) AS hour, p.category,
           count(DISTINCT order_id) FILTER (WHERE NOT is_wholesale) AS retail_orders,
           sum(quantity) FILTER (WHERE NOT is_wholesale) AS retail_units,
           sum(quantity * unit_price_ghs - discount_ghs) FILTER (WHERE NOT is_wholesale) AS retail_net,
           sum(quantity * unit_price_ghs) FILTER (WHERE NOT is_wholesale) AS retail_gross,
           sum(quantity * unit_price_ghs - discount_ghs) FILTER (WHERE is_wholesale) AS wholesale_net
    FROM lake.kloudkart.order_lines o JOIN p USING (product_id)
    WHERE status NOT IN ('cancelled', 'returned') GROUP BY 1, 2, 3 ORDER BY 1, 2, 3""").na.fill(0)
pdf = df.toPandas()
pdf.to_csv("/home/jovyan/work/tests/output/hourly_sales.csv", index=False)
print(len(pdf), "rows"); print(pdf.groupby("category")[["retail_orders"]].sum()); print(pdf.head(3))
spark.stop()
