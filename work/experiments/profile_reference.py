"""Check the product catalogue and promotion calendar, and how they join to
orders and events.

Run from resources/:
    docker compose exec spark spark-submit /home/jovyan/work/experiments/profile_reference.py /home/jovyan/data/history
"""

import sys

sys.path.insert(0, "/home/jovyan/work")
from pyspark.sql import SparkSession  # noqa: E402

from lib import raw  # noqa: E402

root = sys.argv[1]
spark = SparkSession.builder.appName("profile-reference").config("spark.sql.session.timeZone", "UTC").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
raw.read_products(spark, root).createOrReplaceTempView("products")
raw.read_promotions(spark, root).createOrReplaceTempView("promos")
raw.read_orders(spark, root).where("export <> '2025-12-02'").createOrReplaceTempView("lines")
raw.read_events(spark, root).createOrReplaceTempView("events")


def show(title, sql, n=80):
    print(f"\n=== {title}")
    spark.sql(sql).show(n, truncate=False)


show(
    "Products: keys and gaps",
    """
    select count(*) as rows, count(distinct product_id) as ids, min(product_id) as min_id, max(product_id) as max_id,
           count_if(category is null) as no_category, count_if(list_price_ghs is null
               or list_price_ghs <= 0) as bad_price,
           min(launched_on) as first_launch, max(launched_on) as last_launch from products""",
)
show(
    "Products: categories",
    """
    select category, count(*) as products, count(distinct subcategory) as subcategories,
        min(list_price_ghs) as min_price,
           max(list_price_ghs) as max_price from products group by 1 order by 1""",
)
show(
    "Products: duplicate names within a category",
    """
    select category, product_name, count(*) as copies, collect_list(product_id) as ids from products
    group by 1, 2 having count(*) > 1 order by 3 desc""",
    10,
)
show(
    "Promotions: overview",
    """
    select count(*) as promos, count(distinct promo_code) as codes,
        count_if(ends_at_local <= starts_at_local) as bad_window,
           count_if(category not in (select category from products) and category <> 'ALL') as unknown_category,
           count_if(hero_product_id not in (select product_id from products)) as unknown_hero,
           min(discount_pct) as min_pct, max(discount_pct) as max_pct from promos""",
)
show(
    "Promotions: hero product's category",
    """
    select p.category = pr.category as same_category, count(*) as promos, collect_list(p.promo_code) as codes
    from promos p left join products pr on p.hero_product_id = pr.product_id group by 1""",
)
show(
    "Promotions: overlapping windows",
    """
    select a.promo_code, b.promo_code as overlaps_with, a.starts_at_local, b.starts_at_local as other_start
    from promos a join promos b on a.promo_code < b.promo_code
     and a.starts_at_local < b.ends_at_local and b.starts_at_local < a.ends_at_local""",
)
show(
    "Promotions per month",
    """
    select date_format(starts_at_local, 'yyyy-MM') as month, count(*) as promos, concat_ws(' ',
        collect_list(promo_code)) as codes
    from promos group by 1 order by 1""",
    30,
)
show(
    "Promotions: do discounts on promo lines match the advertised percent?",
    """
    select l.promo_code, any_value(p.discount_pct) as advertised_pct, count(*) as lines,
           round(100 * sum(discount_ghs) / sum(quantity * unit_price_ghs), 1) as actual_pct,
           count_if(discount_ghs = 0) as zero_discount, count_if(pr.category <> p.category) as other_category_lines
    from lines l join promos p using (promo_code) left join products pr using (product_id)
    group by 1 having abs(actual_pct - advertised_pct) > 1 or zero_discount > 0 or other_category_lines > 0
        order by 1""",
)
show(
    "Order lines and events whose product is not in the catalogue",
    """
    select 'order lines' as source, count(*) as rows, count(distinct product_id) as products from lines
    where product_id not in (select product_id from products)
    union all
    select 'events', count(*), count(distinct product_id) from events
    where product_id is not null and product_id not in (select product_id from products)""",
)
show(
    "Order price compared with the catalogue list price",
    """
    select round(unit_price_ghs / list_price_ghs, 1) as ratio, count(*) as lines from lines
        join products using (product_id)
    where unit_price_ghs > 0 group by 1 order by 2 desc""",
    12,
)
show(
    "Event price compared with the catalogue list price",
    """
    select platform, round(coalesce(price_ghs, price_pesewas / 100.0) / list_price_ghs, 2) as ratio, count(*) as events
    from events join products using (product_id) where event_type in ('purchase') group by all order by 3 desc""",
    12,
)
show(
    "Customer ids: does the order customer match the purchase event's customer?",
    """
    with o as (select order_id, any_value(customer_raw) as cust_raw, any_value(export >= '2025-08-02') as new_export
        from lines group by 1),
         e as (select order_id, any_value(customer_id) as cust from events where event_type = 'purchase' group by 1)
    select new_export, cast(regexp_replace(cust_raw, '^C0*', '') as bigint) = cust as same_customer, count(*) as orders
    from o join e using (order_id) group by all order by 1, 2""",
)
spark.stop()
