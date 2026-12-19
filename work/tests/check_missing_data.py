"""Is missing raw data noticed, and complete data let through? No Spark; works on file lists, changes nothing.

docker compose exec spark python /home/jovyan/work/tests/check_missing_data.py
"""

import glob
import sys
from dataclasses import dataclass
from datetime import date, timedelta

sys.path[:0] = ["/home/jovyan/work", "/usr/local/spark/python", *glob.glob("/usr/local/spark/python/lib/py4j-*.zip")]
from pathlib import Path  # noqa: E402

from lib import rules as R  # noqa: E402
from lib.contract import _classify, missing_deliveries  # noqa: E402


@dataclass(frozen=True)
class File:
    source: str
    platform: str
    folder_date: date


def listing(root):
    kinds = {
        _classify(p.relative_to(root).as_posix()) for p in Path(root).rglob("*.parquet") if "reference" not in p.parts
    }
    return {File(*k) for k in kinds}


months, m = [], R.FIRST_MONTH
while m <= R.LAST_MONTH:
    months.append(m)
    m = (m + timedelta(days=32)).replace(day=1)
bad = 0


def ok(name, got, want):
    global bad
    bad += got != want
    print(f"{'PASS' if got == want else 'FAIL'}  {name}: {got}", flush=True)


def affected(files):
    return [f"{m:%Y-%m}" for m in months if missing_deliveries(files, m)]


for root in ("history", "dev"):
    files = listing(f"/home/jovyan/data/{root}")
    ok(f"{root}: complete, so none of {len(months)} months is stopped", affected(files), [])
drop = lambda *what: {f for f in files if (f.source, f.platform, f.folder_date) not in what}  # noqa: E731
ok("a day in mid-May 2026", affected(drop(("events", "new", date(2026, 5, 14)))), ["2026-05"])
ok(
    "3 May 2026: also holds late April events",
    affected(drop(("events", "new", date(2026, 5, 3)))),
    ["2026-04", "2026-05"],
)
ok("the old platform's March 2025", affected(drop(("events", "old", date(2025, 3, 1)))), ["2025-02", "2025-03"])
ok("the June 2026 orders export", affected(drop(("orders", "new", date(2026, 6, 2)))), ["2026-05"])
ok("the first day after the platform change", affected(drop(("events", "new", date(2025, 7, 14)))), ["2025-07"])
ok(
    "everything after 20 September 2026",
    affected({f for f in files if f.folder_date <= date(2026, 9, 20)}),
    ["2026-09"],
)
sys.exit(1 if bad else 0)
