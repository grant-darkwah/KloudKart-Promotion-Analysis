"""Look for problems in the raw clickstream. Changes nothing.

Run from resources/:
    docker compose exec spark spark-submit /home/jovyan/work/experiments/profile_events.py /home/jovyan/data/history
"""

import sys
import time

sys.path.insert(0, "/home/jovyan/work")
from pyspark.sql import SparkSession  # noqa: E402

from lib import raw  # noqa: E402

spark = SparkSession.builder.appName("profile-events").config("spark.sql.session.timeZone", "UTC").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")


def show(title, sql, n=40):
    start = time.time()
    print(f"\n=== {title}")
    spark.sql(sql).show(n, truncate=False)
    print(f"({time.time() - start:.0f}s)", flush=True)


raw.read_events(spark, sys.argv[1]).createOrReplaceTempView("events")

show(
    "Coverage and missing values by platform",
    """
    select platform, count(*) as rows, min(event_ts) as first, max(event_ts) as last,
           count_if(event_id is null) as no_id, count_if(session_id is null) as no_session,
           count_if(customer_id is null) as no_customer, count_if(product_id is null) as no_product,
           count_if(event_ts is null) as no_time, count_if(coalesce(price_ghs, price_pesewas) is null) as no_price,
           count_if(order_id is null) as no_order, count_if(city is null) as no_city
    from events group by 1""",
)
show(
    "Event types, and what is filled in",
    """
    select platform, event_type, count(*) as rows, count(product_id) as with_product,
           count(price_ghs) as with_ghs, count(price_pesewas) as with_pesewas, count(order_id) as with_order,
           count(customer_id) as with_customer from events group by all order by 1, 3 desc""",
)
show(
    "Prices",
    """
    select platform, min(price_ghs) as min_ghs, percentile_approx(price_ghs, 0.5) as median_ghs,
        max(price_ghs) as max_ghs,
           min(price_pesewas) as min_p, percentile_approx(price_pesewas, 0.5) as median_p, max(price_pesewas) as max_p
    from events group by 1""",
)
show(
    "Events by month and platform",
    """
    select date_format(event_ts, 'yyyy-MM') as month, platform, count(*) as rows,
        count(distinct date(event_ts)) as days,
           count_if(event_type = 'page_view') as views, count_if(event_type = 'purchase') as purchases
    from events group by all order by 1, 2""",
    60,
)
show(
    "The handover between platforms, July 2025",
    """
    select date(event_ts) as day, count_if(platform = 'old') as old, count_if(platform = 'new') as new
    from events where event_ts between '2025-07-10' and '2025-07-17' group by 1 order by 1""",
)
show(
    "New platform: days between the event and the folder it landed in",
    """
    select datediff(to_date(split_part(folder, '=', 2)), date(event_ts)) as days_late, count(*) as rows
    from events where platform = 'new' group by 1 order by 1""",
)
show(
    "Old platform: events outside their folder's month",
    """
    select folder, count(*) as rows, min(event_ts) as first, max(event_ts) as last from events
    where platform = 'old' and replace(replace(folder, 'year=', ''), '/month=', '-') <> date_format(event_ts, 'yyyy-MM')
    group by 1 order by 1""",
)
for c in ("device", "city", "referrer", "app_version"):
    show(
        f"Values of {c}",
        f"select {c}, count_if(platform = 'old') as old, count_if(platform = 'new') as new "
        "from events group by 1 order by 3 desc",
        25,
    )
show(
    "Busiest customers",
    """
    select customer_id, count(*) as events, count(distinct session_id) as sessions,
        count_if(event_type = 'page_view') as views,
           count_if(event_type = 'purchase') as purchases, min(event_ts) as first, max(event_ts) as last
    from events where customer_id is not null group by 1 order by 2 desc""",
    10,
)
show(
    "Busiest sessions",
    """
    select session_id, count(*) as events, count(distinct customer_id) as customers,
        count_if(event_type = 'page_view') as views,
           count_if(event_type = 'purchase') as purchases, min(event_ts) as first, max(event_ts) as last,
               any_value(device) as device,
           any_value(referrer) as referrer, any_value(city) as city from events group by 1 order by 2 desc""",
    15,
)
show(
    "Unusually quiet or busy days (against the median of the same weekday within 4 weeks)",
    """
    with d as (select date(event_ts) as day, count(*) as n from events group by 1)
    select a.day, any_value(a.n) as events, percentile_approx(b.n, 0.5) as usual,
        round(any_value(a.n) / percentile_approx(b.n, 0.5), 2) as ratio
    from d a join d b on abs(datediff(a.day, b.day)) in (7, 14, 21, 28) group by 1
    having ratio < 0.7 or ratio > 1.6 order by 1""",
    80,
)
show(
    "Repeated event ids",
    """
    select copies, platforms, folders, distinct_times, count(*) as ids from (
      select event_id, count(*) as copies, count(distinct platform) as platforms, count(distinct folder) as folders,
             count(distinct event_ts) as distinct_times from events group by 1 having count(*) > 1)
    group by all order by ids desc""",
)
spark.stop()
