"""Do Finance's corrections fit the order lines they name? Read-only.

spark-submit /home/jovyan/work/experiments/check_corrections.py
"""

import sys

sys.path.insert(0, "/home/jovyan/work")
from lib import raw  # noqa: E402
from lib.session import get_spark  # noqa: E402

spark = get_spark("check-corrections")
spark.conf.set("spark.sql.shuffle.partitions", "8")
raw.read_corrections(spark, "/home/jovyan/data/history").createOrReplaceTempView("c")
spark.sql("""CREATE OR REPLACE TEMP VIEW j AS
    SELECT c.*, cast(c.correct_discount_ghs AS decimal(12,2)) AS new_discount, o.order_id IS NOT NULL AS found,
           o.channel, o.promo_code, o.status, o.is_wholesale, o.discount_ghs, o.order_ts,
               o.quantity * o.unit_price_ghs AS gross
    FROM (SELECT DISTINCT * FROM c) c LEFT JOIN lake.kloudkart.order_lines o
      ON o.order_id = c.order_id AND o.line_no = cast(c.line_no AS int)""")
print("\nMatched lines, by what the order says now:")
spark.sql("""SELECT reason, found, channel, promo_code, is_wholesale, count(*) n, sum(gross) gross,
    sum(discount_ghs) discount_now,
             sum(new_discount) discount_correct, min(order_ts) first_order, max(order_ts) last_order
             FROM j GROUP BY ALL""").show(20, False, True)
print("Correct discount against 25% of the line:")
spark.sql("""SELECT count(*) n, count_if(new_discount IS NULL) unreadable,
    count_if(new_discount = round(gross * 0.25, 2)) exact,
             max(abs(new_discount - gross * 0.25)) biggest_gap, min(new_discount / gross) min_rate,
                 max(new_discount / gross) max_rate
             FROM j WHERE found""").show(truncate=False)
spark.sql("""SELECT round(new_discount / gross, 3) rate, count(*) n, min(gross), max(gross) FROM j WHERE found
             GROUP BY 1 ORDER BY 2 DESC LIMIT 8""").show(truncate=False)
print("Lines in the sale with no discount that Finance did NOT list, and how web/WhatsApp lines were discounted:")
spark.sql("""SELECT o.channel, count(*) n, count_if(o.discount_ghs = 0) no_discount, count(j.order_id) listed,
             count_if(o.discount_ghs = 0 AND j.order_id IS NULL) missed,
             count_if(o.discount_ghs = round(o.quantity * o.unit_price_ghs * 0.25, 2)) exact_25,
             max(abs(o.discount_ghs - o.quantity * o.unit_price_ghs * 0.25))
                 FILTER (WHERE o.discount_ghs > 0) biggest_gap
             FROM lake.kloudkart.order_lines o LEFT JOIN j ON o.order_id = j.order_id
                 AND o.line_no = cast(j.line_no AS int)
             WHERE o.promo_code = 'FS2603A' GROUP BY 1""").show(truncate=False)
spark.stop()
