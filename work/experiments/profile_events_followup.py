"""Follow up the leads from profile_events.py.

Run from resources/:
    docker compose exec spark spark-submit /home/jovyan/work/experiments/profile_events_followup.py
    /home/jovyan/data/history
"""

import sys
import time

sys.path.insert(0, "/home/jovyan/work")
from pyspark.sql import SparkSession  # noqa: E402

from lib import raw  # noqa: E402

root = sys.argv[1]
spark = (
    SparkSession.builder.appName("profile-events-followup").config("spark.sql.session.timeZone", "UTC").getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")


def show(title, sql, n=40):
    start = time.time()
    print(f"\n=== {title}")
    spark.sql(sql).show(n, truncate=False)
    print(f"({time.time() - start:.0f}s)", flush=True)


raw.read_events(spark, root).createOrReplaceTempView("events")
raw.read_orders(spark, root).where("export <> '2025-12-02'").createOrReplaceTempView("lines")
raw.read_promotions(spark, root).createOrReplaceTempView("promos")

# Finding repeats by grouping 108 million text ids took 35 minutes. Grouping a
# 64-bit hash of the id is far cheaper; exact ids are then checked on the few
# candidates, so a hash collision cannot create a false duplicate.
start = time.time()
spark.sql("""
    with candidates as (select xxhash64(event_id) as h from events group by 1 having count(*) > 1)
    select e.* from events e
    left semi join candidates c on xxhash64(e.event_id) = c.h""").cache().createOrReplaceTempView("cand")
spark.sql("""select c.*, count(*) over (partition by event_id) as copies,
                    row_number() over (partition by event_id order by folder) as copy_no from cand c""").where(
    "copies > 1"
).cache().createOrReplaceTempView("dups")
print(f"\nrepeat candidates found in {time.time() - start:.0f}s: {spark.table('dups').count():,} rows")

show(
    "Repeated events: are the copies identical apart from the folder?",
    """
    select count(distinct event_id) as ids,
           count(distinct event_id, session_id, customer_id, product_id, event_type, event_ts, price_pesewas,
                 device, city, referrer, order_id, app_version) as distinct_contents from dups""",
)
show(
    "Repeated events by month of the event and type",
    """
    select date_format(event_ts, 'yyyy-MM') as month, event_type, count(distinct event_id) as ids
    from dups group by all order by 1, 3 desc""",
    60,
)
show(
    "Repeated events: which folders hold the second copy",
    """
    select a.folder as first_folder, b.folder as second_folder, count(*) as ids
    from dups a join dups b on a.event_id = b.event_id and a.copy_no = 1 and b.copy_no = 2
    group by all order by 3 desc""",
    20,
)
show(
    "February 2026 purchase events against order lines, after removing repeats",
    """
    select (select count(*) from events where event_type = 'purchase' and event_ts >= '2026-02-01'
        and event_ts < '2026-03-01') as purchase_events,
           (select count(*) from dups where copy_no = 2 and event_type = 'purchase' and event_ts >= '2026-02-01'
               and event_ts < '2026-03-01') as repeats,
           (select count(*) from lines where order_ts >= '2026-02-01' and order_ts < '2026-03-01') as order_lines""",
)

show(
    "10-12 February 2026: what the busy sessions did",
    """
    with s as (select session_id, count(*) as n from events where event_ts >= '2026-02-06'
        and event_ts < '2026-02-14' group by 1)
    select date(event_ts) as day, n >= 60 as long_session, event_type, count(*) as events,
           count(distinct session_id) as sessions, count_if(customer_id = 0) as anonymous,
               count(distinct product_id) as products
    from events join s using (session_id) where event_ts >= '2026-02-06' and event_ts < '2026-02-14'
    group by all order by 1, 2, 4 desc""",
    80,
)
show(
    "Sessions with 60+ events, by month",
    """
    select date_format(first, 'yyyy-MM') as month, count(*) as sessions, sum(n) as events, sum(buys) as purchases from (
      select session_id, min(event_ts) as first, count(*) as n, count_if(event_type = 'purchase') as buys from events
          group by 1)
    where n >= 60 group by 1 order by 1""",
    40,
)
show(
    "Busy sessions on 10-12 Feb: gap between events",
    """
    with s as (select session_id from events where event_ts >= '2026-02-10' and event_ts < '2026-02-13'
               group by 1 having count(*) >= 60),
         e as (select session_id, event_ts, lag(event_ts) over (partition by session_id order by event_ts) as prev
               from events join s using (session_id) where event_ts >= '2026-02-09' and event_ts < '2026-02-14')
    select percentile_approx(timestampdiff(SECOND, prev, event_ts), array(0.1, 0.5, 0.9)) as seconds_p10_p50_p90,
           count(*) as events from e where prev is not null""",
)
show(
    "Who ordered on 10-12 Feb compared with the week before",
    """
    select date(order_ts) as day, count(distinct order_id) as orders,
        round(sum(quantity * unit_price_ghs - discount_ghs)) as net_ghs
    from lines where order_ts >= '2026-02-03' and order_ts < '2026-02-15' group by 1 order by 1""",
)

show(
    "Orders around the platform switch",
    """
    select date(order_ts) as day, count(distinct order_id) as orders from lines
    where order_ts >= '2025-07-09' and order_ts < '2025-07-17' group by 1 order by 1""",
)
show(
    "Promotions on the days that are unusually busy or quiet",
    """
    with d as (select date(event_ts) as day, count(*) as n from events group by 1),
         r as (select a.day, any_value(a.n) / percentile_approx(b.n, 0.5) as ratio from d a join d b
               on abs(datediff(a.day, b.day)) in (7, 14, 21, 28) group by 1 having ratio < 0.7 or ratio > 1.6)
    select r.day, round(r.ratio, 2) as ratio, date_format(r.day, 'E') as weekday,
           concat_ws(', ', collect_list(p.promo_code)) as promotions
    from r left join promos p on date(p.starts_at_local) = r.day group by r.day, r.ratio
    having promotions = '' or ratio < 1 order by 1""",
    60,
)
show(
    "Anonymous shoppers: who has no customer id",
    """
    select platform, event_type, count_if(customer_id is null) as null_id, count_if(customer_id = 0) as zero_id,
           count(*) as rows from events group by all order by 1, 2""",
)
show(
    "Events outside the history period (1 Oct 2024 to 30 Sep 2026)",
    """
    select platform, event_type, count(*) as rows, min(event_ts) as first, max(event_ts) as last from events
    where event_ts < '2024-10-01' or event_ts >= '2026-10-01' group by all""",
)
spark.stop()
