"""Who are the long sessions that never buy? Uses June 2026, an ordinary month.

Run from resources/:
    docker compose exec spark spark-submit /home/jovyan/work/experiments/profile_long_sessions.py
    /home/jovyan/data/history
"""

import sys
from pathlib import Path

sys.path.insert(0, "/home/jovyan/work")
from pyspark.sql import SparkSession  # noqa: E402

from lib import schemas as S  # noqa: E402

spark = SparkSession.builder.appName("profile-long-sessions").config("spark.sql.session.timeZone", "UTC").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
folders = sorted(str(p) for p in Path(sys.argv[1], "clickstream").glob("ingest_date=2026-0[67]-*"))
(
    spark.read.schema(S.CLICKSTREAM_NEW)
    .parquet(*folders)
    .where("event_ts >= '2026-06-01' and event_ts < '2026-07-01'")
    .createOrReplaceTempView("e")
)
spark.sql("""select *, count(*) over (partition by session_id) as n,
                    timestampdiff(SECOND, lag(event_ts) over (partition by session_id order by event_ts),
                        event_ts) as gap
             from e""").cache().createOrReplaceTempView("x")


def show(title, sql, n=30):
    print(f"\n=== {title}")
    spark.sql(sql).show(n, truncate=False)


show(
    "Session length bands",
    """
    select case when n >= 60 then '60+' when n >= 30 then '30-59' when n >= 15 then '15-29' else 'under 15' end as band,
           count(distinct session_id) as sessions, count(*) as events, round(100 * count(*) / sum(count(*)) over (),
               2) as pct_events,
           count_if(event_type = 'purchase') as purchases,
           round(100 * count_if(customer_id = 0) / count(*), 1) as pct_anonymous,
           percentile_approx(gap, 0.5) as median_gap_s,
               round(count(distinct product_id) / count(distinct session_id), 1) as products_per_session
    from x group by 1 order by 1""",
)
show(
    "Event types in each band, percent",
    """
    select n >= 60 as long_session, event_type, round(100 * count(*) / sum(count(*)) over (partition by n >= 60),
        1) as pct
    from x group by all order by 1, 3 desc""",
)
show(
    "Long sessions: device, referrer, city spread compared with the rest",
    """
    select n >= 60 as long_session, device, round(100 * count(*) / sum(count(*)) over (partition by n >= 60), 1) as pct
    from x group by all order by 2, 1""",
)
show(
    "Long sessions: hour of day",
    """
    select hour(event_ts) as hour, round(100 * count_if(n >= 60) / sum(count_if(n >= 60)) over (), 1) as pct_long,
           round(100 * count_if(n < 60) / sum(count_if(n < 60)) over (), 1) as pct_rest from x group by 1 order by 1""",
    24,
)
show(
    "Long sessions: one customer or many?",
    """
    select count(distinct session_id) as sessions, count(distinct customer_id) as customers,
           count_if(customer_id = 0) as anonymous_events, max(n) as longest from x where n >= 60""",
)
show(
    "Long sessions: example",
    """
    select session_id, event_ts, event_type, product_id, gap from x
    where session_id = (select max_by(session_id, n) from x where n >= 60) order by event_ts""",
    25,
)
spark.stop()
