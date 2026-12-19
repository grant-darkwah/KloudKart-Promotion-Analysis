"""Does each kind of bad raw file stop the job with a message that names it? No Spark; a few seconds.

    docker compose exec spark python /home/jovyan/work/tests/check_bad_files.py

Works on a small copy in a temporary folder; the raw exports are only read.
"""

import glob
import shutil
import sys
import tempfile
from pathlib import Path

sys.path[:0] = ["/home/jovyan/work", "/usr/local/spark/python", *glob.glob("/usr/local/spark/python/lib/py4j-*.zip")]
import pyarrow.parquet as pq  # noqa: E402

from lib.contract import ContractError, check_raw_files  # noqa: E402

SOURCE = Path("/home/jovyan/data/dev")


def small_copy(to):
    """The reference files and one data file of each kind."""
    orders = sorted((SOURCE / "orders").glob("*/*.parquet"))
    picks = [
        next((SOURCE / "clickstream").glob("year=*/month=*/*.parquet")),
        next((SOURCE / "clickstream").glob("ingest_date=*/*.parquet")),
        orders[0],
        orders[-1],
        *(SOURCE / "reference").iterdir(),
        *(SOURCE / "corrections").iterdir(),
    ]
    for p in picks:
        target = to / p.relative_to(SOURCE)
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(p, target)


def change(root, pattern, how):
    path = sorted(root.glob(pattern))[-1]
    table = how(pq.read_table(path, partitioning=None))
    pq.write_table(table, path)


def rename(old, new):
    return lambda t: t.rename_columns([new if c == old else c for c in t.column_names])


NEW_EVENTS = "clickstream/ingest_date=*/*.parquet"
CASES = {  # what is done to the copy, and words the message must contain
    "column renamed": (
        lambda r: change(r, NEW_EVENTS, rename("product_id", "sku_id")),
        ["'product_id'", "'sku_id'", "ingest_date="],
    ),
    "column retyped": (
        lambda r: change(
            r,
            NEW_EVENTS,
            lambda t: t.set_column(t.column_names.index("product_id"), "product_id", t["product_id"].cast("string")),
        ),
        ["'product_id'", "found string"],
    ),
    "column missing": (
        lambda r: change(r, "orders/*/*.parquet", lambda t: t.drop_columns(["quantity"])),
        ["'quantity'", "found nothing"],
    ),
    "column added": (
        lambda r: change(r, "orders/*/*.parquet", lambda t: t.append_column("extra", t["quantity"])),
        ["'extra'", "expected nothing"],
    ),
    "file cut short": (
        lambda r: (lambda p: p.write_bytes(p.read_bytes()[:-100]))(next(r.glob(NEW_EVENTS))),
        ["damaged or incomplete", "ingest_date="],
    ),
    "empty file": (lambda r: next(r.glob(NEW_EVENTS)).write_bytes(b""), ["damaged or incomplete", "ingest_date="]),
    "unknown file": (lambda r: (r / "orders/notes.txt").write_text("hi"), ["orders/notes.txt"]),
    "corrections missing": (
        lambda r: (r / "corrections/finance_corrections.csv").unlink(),
        ["finance_corrections.csv: missing"],
    ),
    "promotions missing": (lambda r: (r / "reference/promotions.csv").unlink(), ["promotions.csv: missing"]),
    "products missing": (lambda r: (r / "reference/products.parquet").unlink(), ["products.parquet: missing"]),
    "corrections empty": (
        lambda r: (r / "corrections/finance_corrections.csv").write_text(""),
        ["finance_corrections.csv: header"],
    ),
    "no orders": (lambda r: shutil.rmtree(r / "orders"), ["no orders files"]),
    "wrong folder": (shutil.rmtree, ["does not exist"]),
}

if __name__ == "__main__":
    bad = 0
    with tempfile.TemporaryDirectory() as tmp:
        good = Path(tmp, "good")
        small_copy(good)
        print(f"{'PASS' if len(check_raw_files(good)) == 4 else 'FAIL'}  untouched copy is accepted", flush=True)
        for name, (damage, words) in CASES.items():
            copy = Path(tmp, name.replace(" ", "_"))
            shutil.copytree(good, copy)
            damage(copy)
            try:
                check_raw_files(copy)
                message = "accepted, but should have stopped"
            except ContractError as e:
                message = str(e)
            except Exception as e:  # any other error is the unclear kind we are testing for
                message = f"unclear error {type(e).__name__}: {e}"
            passed = message.startswith("STOPPED") and all(w in message for w in words)
            bad += not passed
            shown = " / ".join(x.strip() for x in message.splitlines()[3:])[:170] if passed else message
            print(f"{'PASS' if passed else 'FAIL'}  {name}: {shown}", flush=True)
    sys.exit(1 if bad else 0)
