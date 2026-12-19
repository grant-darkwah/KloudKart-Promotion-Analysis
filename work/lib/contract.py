"""Check every raw file BEFORE reading any rows, and stop loudly on a surprise.

Reads only Parquet footers and CSV headers, so it is quick. It answers:
  - Is every file one we expect, in a folder we recognise?
  - Does every file have exactly the columns and types its platform should have?
It also returns each file's row count, used to reconcile raw rows with the tables.
"""

import csv
import re
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from multiprocessing import get_context
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from lib import schemas as S


class ContractError(Exception):
    """The raw exports are not what this pipeline was built for."""


@dataclass(frozen=True)
class RawFile:
    path: str
    source: str  # events | orders
    platform: str  # old | new
    folder_date: date
    rows: int
    first_ts: datetime | None = None  # orders only: earliest and latest order_ts in the file,
    last_ts: datetime | None = None  # from its footer. None = not recorded, so never skip it


PATTERNS = [
    (re.compile(r"clickstream/year=(\d{4})/month=(\d{2})/[^/]+\.parquet$"), "events", "old"),
    (re.compile(r"clickstream/ingest_date=(\d{4})-(\d{2})-(\d{2})/[^/]+\.parquet$"), "events", "new"),
    (re.compile(r"orders/export_date=(\d{4})-(\d{2})-(\d{2})/[^/]+\.parquet$"), "orders", None),
]
EXPECTED = {
    ("events", "old"): S.CLICKSTREAM_OLD,
    ("events", "new"): S.CLICKSTREAM_NEW,
    ("orders", "old"): S.ORDERS_OLD,
    ("orders", "new"): S.ORDERS_NEW,
}
REFERENCE = {"reference/products.parquet", "reference/promotions.csv", "corrections/finance_corrections.csv"}


def _classify(relative):
    for pattern, source, platform in PATTERNS:
        m = pattern.search(relative)
        if m:
            parts = [int(x) for x in m.groups()] + [1]
            folder_date = date(parts[0], parts[1], parts[2])
            if platform is None:
                platform = "old" if folder_date.isoformat() < S.ORDERS_NEW_FROM else "new"
            return source, platform, folder_date
    return None


def _schema_problem(schema, expected):
    found = [(f.name, str(f.type)) for f in schema]
    wanted = [(f.name, S.arrow_type(f.dataType)) for f in expected.fields]
    if found == wanted:
        return None
    lines = []
    for name in sorted({n for n, _ in found} | {n for n, _ in wanted}):
        have, want = dict(found).get(name), dict(wanted).get(name)
        if have != want:
            lines.append(f"    column {name!r}: expected {want or 'nothing'}, found {have or 'nothing'}")
    if not lines:
        lines.append("    same columns, different order")
    return "\n".join(lines)


def _time_range(metadata):
    """Earliest and latest order_ts in a file, or (None, None) if any part does not say."""
    lows, highs = [], []
    for g in range(metadata.num_row_groups):
        group = metadata.row_group(g)
        column = next(group.column(i) for i in range(group.num_columns) if group.column(i).path_in_schema == "order_ts")
        stats = column.statistics
        if stats is None or not stats.has_min_max or stats.null_count:
            return None, None
        lows.append(stats.min.replace(tzinfo=None))
        highs.append(stats.max.replace(tzinfo=None))
    return (min(lows), max(highs)) if lows else (None, None)


def _inspect(item):
    path, source, platform, _ = item
    try:
        return item, *_read_footer(path, source, platform)
    except (pa.ArrowInvalid, OSError) as e:
        return (
            item,
            f"    cannot be read as Parquet, so it is damaged or incomplete: {str(e).splitlines()[0][:150]}",
            0,
            (None, None),
        )


def _read_footer(path, source, platform):
    with pq.ParquetFile(path) as f:  # one open per file: schema, row count and time range
        problem = _schema_problem(f.schema_arrow, EXPECTED[(source, platform)])
        rows = f.metadata.num_rows if problem is None else 0
        span = _time_range(f.metadata) if problem is None and source == "orders" else (None, None)
    return problem, rows, span


def _find_files(root):
    """Every data file with what it is, and a problem for each file that is not recognised."""
    found, problems = [], []
    for p in sorted(root.rglob("*")):
        rel = p.relative_to(root).as_posix()
        hidden = any(part.startswith((".", "_")) for part in p.relative_to(root).parts)
        if p.is_dir() or hidden or rel in REFERENCE:
            continue
        kind = _classify(rel)
        if kind is None:
            problems.append(f"  {rel}: not a file or folder this pipeline knows")
        else:
            found.append((str(p), *kind))
    return found, problems


def _check_contents(root, found):
    """Open every data file once: the good ones, and a problem for each bad one."""
    files, problems = [], []
    # Processes, not threads: reading footers is Python work, which threads cannot share out.
    with ProcessPoolExecutor(4, mp_context=get_context("spawn")) as pool:
        for (path, source, platform, folder_date), problem, rows, span in pool.map(_inspect, found, chunksize=200):
            rel = Path(path).relative_to(root).as_posix()
            if problem:
                problems.append(f"  {rel} ({platform} platform {source}):\n{problem}")
            else:
                files.append(RawFile(path, source, platform, folder_date, rows, *span))
    return files, problems


def _check_reference(root):
    """A problem for each reference file that is missing, unreadable or has other columns."""
    problems = []
    for rel, header in (
        ("reference/promotions.csv", S.PROMOTIONS_HEADER),
        ("corrections/finance_corrections.csv", S.CORRECTIONS_HEADER),
    ):
        if not (root / rel).is_file():
            problems.append(f"  {rel}: missing")
            continue
        with open(root / rel, newline="") as f:
            got = next(csv.reader(f), [])
        if got != header:
            problems.append(f"  {rel}: header is {got}, expected {header}")
    try:
        products = [(f.name, str(f.type)) for f in pq.read_schema(root / "reference/products.parquet")]
        if products != [(f.name, S.arrow_type(f.dataType)) for f in S.PRODUCTS.fields]:
            problems.append(f"  reference/products.parquet: columns are {products}")
    except FileNotFoundError:
        problems.append("  reference/products.parquet: missing")
    except (pa.ArrowInvalid, OSError) as e:
        problems.append(f"  reference/products.parquet: cannot be read as Parquet: {str(e).splitlines()[0][:150]}")
    return problems


def check_raw_files(root):
    """Return every raw data file, or raise ContractError listing every problem."""
    root = Path(root)
    if not root.is_dir():
        raise ContractError(
            f"STOPPED: the raw data folder {root} does not exist.\nNothing was read or written. Check --data."
        )
    found, problems = _find_files(root)
    files, bad_contents = _check_contents(root, found)
    problems += bad_contents + _check_reference(root)
    for source in ("events", "orders"):
        if not any(kind == source for _, kind, _, _ in found):
            problems.append(f"  no {source} files at all")
    if problems:
        raise ContractError(
            f"STOPPED: {len(problems)} problem(s) with the raw files under {root}.\n"
            "Nothing was read or written. Get correct files from the data owner, or update lib/schemas.py\n"
            "after checking what changed:\n" + "\n".join(problems)
        )
    return files


def missing_deliveries(files, month):
    """What should have arrived for `month` but is not there, in plain words.

    The old platform sends one events folder a month. The new one sends one a day, and
    events can arrive up to 7 days late, so later folders count once any newer one exists.
    Orders are exported early in the following month.
    """
    nxt = (month + timedelta(days=32)).replace(day=1)
    after = (nxt + timedelta(days=32)).replace(day=1)
    have = {(f.source, f.platform, f.folder_date) for f in files}
    missing = []
    for m in (month, nxt):  # the next monthly folder holds the end of this month
        if m <= S.CLICKSTREAM_NEW_FROM.replace(day=1) and ("events", "old", m) not in have:
            missing.append(f"events folder year={m:%Y}/month={m:%m}")
    newest = max((d for s, p, d in have if (s, p) == ("events", "new")), default=date.min)
    day, last = max(month, S.CLICKSTREAM_NEW_FROM), max(nxt - timedelta(days=1), min(nxt + timedelta(days=7), newest))
    while day <= last:
        if ("events", "new", day) not in have:
            missing.append(f"events folder ingest_date={day}")
        day += timedelta(days=1)
    if not any(s == "orders" and nxt <= d < after for s, _, d in have):
        missing.append(f"orders export from {nxt:%B %Y}, which holds {month:%B %Y}")
    return missing


def check_deliveries(files, months):
    """Stop if anything that should have arrived for these months has not."""
    missing = {f"{m:%Y-%m}": missing_deliveries(files, m) for m in months}
    missing = {m: x for m, x in missing.items() if x}
    if missing:
        raise ContractError(
            "STOPPED: raw data is missing. Nothing was read or written.\n"
            + "\n".join(
                f"  {m}: {len(x)} missing: {', '.join(x[:5])}{' ...' if len(x) > 5 else ''}" for m, x in missing.items()
            )
            + "\nGet the missing files. If they will never come, see 'Missing data' in runbooks/recovery.md."
        )
