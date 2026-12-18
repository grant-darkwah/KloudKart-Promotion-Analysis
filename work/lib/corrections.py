"""Finance's discount corrections (F-05): one set of rules, used in two places.

  - jobs/apply_corrections.py merges them into the existing table.
  - jobs/build_history.py applies them whenever a month is built, so a re-run
    can never bring the wrong discounts back.
"""

from pyspark.sql import Window, functions as F

from lib import raw
from lib.contract import ContractError


def read_listed(spark, root):
    """Every row of Finance's list, typed, with repeats numbered. Stops on anything unclear."""
    rows = raw.read_corrections(spark, root).select(
        "order_id", F.expr("try_cast(line_no AS int)").alias("line_no"),
        F.expr("try_cast(correct_discount_ghs AS decimal(12,2))").alias("correct_discount_ghs"),
        "reason", F.expr("try_cast(raised_on AS date)").alias("raised_on"))
    key = Window.partitionBy("order_id", "line_no")
    rows = (rows.withColumn("copy", F.row_number().over(key.orderBy("raised_on", "reason")))
            .withColumn("_lo", F.min("correct_discount_ghs").over(key))
            .withColumn("_hi", F.max("correct_discount_ghs").over(key)))
    bad = rows.where("order_id IS NULL OR line_no IS NULL OR correct_discount_ghs IS NULL OR raised_on IS NULL "
                     "OR correct_discount_ghs < 0 OR _lo <> _hi").collect()
    if bad:
        raise ContractError(f"STOPPED: {len(bad)} correction(s) are unreadable, negative, or give one order line two "
                            f"different discounts. Ask Finance. For example {[r.asDict() for r in bad[:3]]}")
    return rows.drop("_lo", "_hi")


def usable(spark, root):
    """At most one correction per order line."""
    return read_listed(spark, root).where("copy = 1").select("order_id", "line_no", "correct_discount_ghs")


def apply_to(lines, fixes):
    """Correct the discount on curated lines. Never adds or removes a row."""
    columns = lines.columns
    return (lines.join(F.broadcast(fixes), ["order_id", "line_no"], "left")
            .withColumn("discount_ghs", F.when(F.col("reject_reason").isNull() & F.col("correct_discount_ghs").isNotNull(),
                                               F.col("correct_discount_ghs")).otherwise(F.col("discount_ghs")))
            .select(*columns))
