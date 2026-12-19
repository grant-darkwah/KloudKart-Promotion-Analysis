"""What every job that writes tables does around its own work.

    with job.logged_run(spark, ns, JOB, "what this run is for") as run:
        ...                      # run.id names this run everywhere
        run.details = {...}      # saved with the 'succeeded' row

Writes 'started', then 'succeeded' or 'failed', in run_log. On an error it prints
the reason and exits with code 1. Spark is always stopped.
"""

import sys
import uuid
from contextlib import contextmanager
from dataclasses import dataclass, field

from lib import tables as T


@dataclass
class Run:
    id: str
    details: dict = field(default_factory=dict)


@contextmanager
def logged_run(spark, ns, name, message):
    """Log the start and end of a job's work; see the top of this file."""
    run = Run(uuid.uuid4().hex[:12])
    try:
        T.log(spark, ns, run.id, name, "started", message=message)
        try:
            yield run
            T.log(spark, ns, run.id, name, "succeeded", details=run.details)
        except Exception as e:
            T.log(spark, ns, run.id, name, "failed", message=f"{type(e).__name__}: {e}"[:4000])
            print(f"\nrun {run.id} FAILED: {e}", file=sys.stderr, flush=True)
            sys.exit(1)
    finally:
        spark.stop()
