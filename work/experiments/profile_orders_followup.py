"""Follow up the leads from profile_orders.py and profile_order_times.py.

Run from resources/:
    docker compose exec spark spark-submit /home/jovyan/work/experiments/profile_orders_followup.py
    /home/jovyan/data/history
"""

import sys

sys.path.insert(0, "/home/jovyan/work")
from pyspark.sql import SparkSession  # noqa: E402

from lib import raw  # noqa: E402

root = sys.argv[1]
spark = SparkSession.builder.appName("profile-orders-followup").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")


def show(title, sql, n=40):
    print(f"\n=== {title}")
    spark.sql(sql).show(n, truncate=False)


raw.read_orders(spark, root).cache().createOrReplaceTempView("raw_lines")
raw.read_promotions(spark, root).createOrReplaceTempView("promos")
raw.read_corrections(spark, root).createOrReplaceTempView("fixes")

show(
    "November 2025: how statuses changed between the two exports",
    """
    select a.status as in_2_december, b.status as in_5_january, count(*) as lines
    from raw_lines a join raw_lines b using (order_id, line_no)
    where a.export = '2025-12-02' and b.export = '2026-01-05' group by all order by 1, 2""",
)

# One copy per line from here on, keeping the later export.
spark.sql("""
    select *, order_ts - case when channel = 'app' and order_ts >= '2025-03-01 01:00'
                               and order_ts < '2026-05-01 01:00' then interval 1 hour
                                   else interval 0 hour end as true_ts
    from raw_lines where export <> '2025-12-02'""").cache().createOrReplaceTempView("lines")

show(
    "Pending lines by month (latest five months)",
    """
    select date_format(order_ts, 'yyyy-MM') as month, count(*) as lines, count_if(status = 'pending') as pending,
           round(100 * avg(int(status = 'pending')), 1) as pct
    from lines group by 1 order by 1 desc""",
    24,
)

show(
    "Zero-price lines",
    """
    select min(order_ts) as first, max(order_ts) as last, count(*) as lines, count(distinct product_id) as products,
           count(distinct order_id) as orders, min(quantity) as min_qty, max(quantity) as max_qty,
           count(promo_code) as with_promo, sum(discount_ghs) as discount, min(line_no) as min_line
    from lines where unit_price_ghs = 0""",
)
show(
    "Zero-price lines by month, channel",
    """
    select date_format(order_ts, 'yyyy-MM') as month, channel, count(*) as lines from lines
    where unit_price_ghs = 0 group by all order by 1, 2""",
    80,
)
show(
    "Are zero-price lines always extras in a paid order?",
    """
    select has_paid_line, count(*) as orders from (
      select order_id, bool_or(unit_price_ghs > 0) as has_paid_line from lines group by 1
      having bool_or(unit_price_ghs = 0)) group by 1""",
)

show(
    "Quantity",
    """
    select case when quantity <= 10 then lpad(quantity, 3) when quantity < 50 then ' 11-49' else ' 50+' end as qty,
           count(*) as lines, count(distinct order_id) as orders, count(distinct customer_raw) as customers,
           min(channel) as ch_min, max(channel) as ch_max,
               round(sum(quantity * unit_price_ghs - discount_ghs)) as net_ghs
    from lines group by 1 order by 1""",
)

show(
    "Promo lines with no discount recorded",
    """
    select date_format(true_ts, 'yyyy-MM') as month, promo_code, channel, count(*) as promo_lines,
           count_if(discount_ghs = 0) as no_discount, count_if(discount_ghs = 0 and unit_price_ghs = 0) as of_which_free
    from lines where promo_code is not null group by all having no_discount > 0 order by 1, 2, 3""",
    60,
)

show(
    "Promo orders: is the recorded time inside the promotion window?",
    """
    select channel, count(*) as promo_lines,
           count_if(order_ts >= starts_at_local and order_ts < ends_at_local) as inside_as_recorded,
           count_if(true_ts >= starts_at_local and true_ts < ends_at_local) as inside_after_fix
    from lines join promos using (promo_code) group by 1 order by 1""",
)
show(
    "Promo codes on lines that are not in the calendar",
    """
    select promo_code, count(*) as lines from lines left anti join promos using (promo_code)
    where promo_code is not null group by 1""",
)
show(
    "Orders inside each 2025-26 promotion window: recorded time compared with fixed time",
    """
    select *, round(100.0 * (as_recorded - fixed) / fixed) as pct_error from (
      select p.promo_code, p.category, p.starts_at_local as starts, p.ends_at_local as ends,
             count(distinct if(order_ts >= starts_at_local and order_ts < ends_at_local, order_id,
                 null)) as as_recorded,
             count(distinct if(true_ts >= starts_at_local and true_ts < ends_at_local, order_id, null)) as fixed
      from promos p join lines l
        on l.order_ts >= p.starts_at_local and l.order_ts < p.ends_at_local + interval 1 hour
      where p.starts_at_local >= '2025-02-15' and p.starts_at_local < '2026-05-15'
      group by p.promo_code, p.category, p.starts_at_local, p.ends_at_local)
    order by starts""",
    60,
)
show(
    "Customers who buy more than 10 of an item",
    """
    select customer, count(*) as lines, count(distinct order_id) as orders, count(distinct product_id) as products,
           max(quantity) as max_qty, round(100.0 * sum(quantity * unit_price_ghs - discount_ghs) / any_value(total),
               1) as pct_of_revenue,
           count(promo_code) as promo_lines, round(avg(int(status = 'cancelled')) * 100, 1) as pct_cancelled,
           min(order_ts) as first, max(order_ts) as last, collect_set(channel) as channels
    from (select *, cast(regexp_replace(customer_raw, 'C', '') as bigint) as customer,
                 sum(quantity * unit_price_ghs - discount_ghs) over () as total from lines)
    where customer in (select cast(regexp_replace(customer_raw, 'C', '') as bigint) from lines where quantity > 10)
    group by 1 order by pct_of_revenue desc""",
    25,
)
show(
    "Biggest customers by net revenue inside promotion windows",
    """
    select cast(regexp_replace(customer_raw, 'C', '') as bigint) as customer, count(*) as lines,
           round(sum(quantity * unit_price_ghs - discount_ghs)) as net_ghs
    from lines join promos p on true_ts >= starts_at_local and true_ts < ends_at_local
    group by 1 order by 3 desc""",
    6,
)
show(
    "Promotion windows by length",
    """
    select timestampdiff(MINUTE, starts_at_local, ends_at_local) as minutes, count(*) as promos,
           min(starts_at_local) as first, max(starts_at_local) as last, collect_set(category) as categories
    from promos group by 1""",
)

show(
    "Corrections: overall",
    """
    select count(*) as rows, count(distinct order_id, line_no) as distinct_lines,
           count_if(try_cast(correct_discount_ghs as decimal(12,2)) is null) as bad_amount,
           count_if(try_cast(line_no as int) is null) as bad_line_no, min(raised_on) as first, max(raised_on) as last
               from fixes""",
)
show("Corrections: reasons", "select reason, count(*) as rows from fixes group by 1 order by 2 desc")
show(
    "Corrections: do they match an order line?",
    """
    select l.order_id is not null as line_exists, l.channel, l.status, count(*) as rows,
           count_if(l.discount_ghs = 0) as currently_zero,
           count_if(try_cast(correct_discount_ghs as decimal(12,2)) > quantity * unit_price_ghs) as above_gross,
           count_if(try_cast(correct_discount_ghs as decimal(12,2)) < 0) as negative
    from fixes f left join lines l on f.order_id = l.order_id and try_cast(f.line_no as int) = l.line_no
    group by all order by 1, 2, 3""",
)
show(
    "Corrections: lines listed more than once",
    """
    select order_id, line_no, collect_list(struct(correct_discount_ghs, raised_on)) as entries from fixes
    group by 1, 2 having count(*) > 1""",
    12,
)
spark.stop()
