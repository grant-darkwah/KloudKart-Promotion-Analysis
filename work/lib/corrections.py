"""Finance's discount corrections (F-05): one set of rules, used in two places.

- jobs/apply_corrections.py merges them into the existing table.
- jobs/build_history.py applies them whenever a month is built, so a re-run
  can never bring the wrong discounts back. It starts doing so once the first job
  has tagged the table, so a build from empty tables still has a "before" version.
"""

from pyspark.sql import Window
from pyspark.sql import functions as F

from lib import raw
from lib.contract import ContractError

TAG = "before_finance_corrections"  # the order table as it was before any correction


def read_listed(spark, root):
    """Every row of Finance's list, typed, with repeats numbered. Stops on anything unclear."""
    rows = raw.read_corrections(spark, root).select(
        "order_id",
        F.expr("try_cast(line_no AS int)").alias("line_no"),
        F.expr("try_cast(correct_discount_ghs AS decimal(12,2))").alias("correct_discount_ghs"),
        "reason",
        F.expr("try_cast(raised_on AS date)").alias("raised_on"),
    )
    key = Window.partitionBy("order_id", "line_no")
    rows = (
        rows.withColumn("copy", F.row_number().over(key.orderBy("raised_on", "reason")))
        .withColumn("_lo", F.min("correct_discount_ghs").over(key))
        .withColumn("_hi", F.max("correct_discount_ghs").over(key))
    )
    bad = rows.where(
        "order_id IS NULL OR line_no IS NULL OR correct_discount_ghs IS NULL OR raised_on IS NULL "
        "OR correct_discount_ghs < 0 OR _lo <> _hi"
    ).collect()
    if bad:
        raise ContractError(
            f"STOPPED: {len(bad)} correction(s) are unreadable, negative, or give one order line two "
            f"different discounts. Ask Finance. For example {[r.asDict() for r in bad[:3]]}"
        )
    return rows.drop("_lo", "_hi")


def usable(spark, root):
    """At most one correction per order line."""
    return (
        read_listed(spark, root)
        .where("copy = 1")
        .select("order_id", "line_no", "correct_discount_ghs", F.col("reason").alias("correction_reason"))
    )


def started(spark, orders):
    """Has jobs/apply_corrections.py tagged this table yet?"""
    return spark.sql(f"SELECT 1 FROM {orders}.refs WHERE name = '{TAG}'").count() > 0


def apply_to(lines, fixes):
    """Correct the discount on curated lines and say why. Never adds or removes a row."""
    columns = lines.columns
    return (
        lines.join(F.broadcast(fixes), ["order_id", "line_no"], "left")
        .withColumn(
            "discount_ghs",
            F.when(
                F.col("reject_reason").isNull() & F.col("correct_discount_ghs").isNotNull(),
                F.col("correct_discount_ghs"),
            ).otherwise(F.col("discount_ghs")),
        )
        .withColumn("correction_reason", F.when(F.col("reject_reason").isNull(), F.col("correction_reason")))
        .select(*columns, "correction_reason")
    )


# --- Merging into the existing table (jobs/apply_corrections.py) -------------


def judge(spark, orders, tag):
    """View `judged`: what happens to every listed row, against the table as it was at `tag`."""
    spark.sql(f"""
        SELECT l.order_id, l.line_no, l.correct_discount_ghs, l.reason, l.raised_on,
               CASE WHEN o.order_id IS NULL THEN 'not_applied_unknown_order'
                    WHEN l.copy > 1 THEN 'not_applied_repeat' ELSE 'applied' END AS outcome,
               o.discount_ghs AS discount_before_ghs, o.quantity * o.unit_price_ghs AS gross
        FROM listed l LEFT JOIN {orders} VERSION AS OF '{tag}' o
          ON o.order_id = l.order_id AND o.line_no = l.line_no""").cache().createOrReplaceTempView("judged")
    too_big = spark.sql("SELECT count(*) n FROM judged WHERE correct_discount_ghs > gross").first().n
    if too_big:
        raise ContractError(f"STOPPED: {too_big} corrected discount(s) are larger than the line itself. Ask Finance.")


def record(spark, listed):
    """Keep every listed row and its outcome, for Finance and the auditors."""
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {listed} (
        order_id STRING, line_no INT, correct_discount_ghs DECIMAL(12,2), reason STRING, raised_on DATE,
        outcome STRING COMMENT 'applied, not_applied_repeat or not_applied_unknown_order',
        discount_before_ghs DECIMAL(12,2) COMMENT 'Discount on the line before corrections') USING iceberg""")
    spark.sql(f"""INSERT OVERWRITE {listed} SELECT order_id, line_no, correct_discount_ghs, reason, raised_on,
                  outcome, discount_before_ghs FROM judged""")


def merge(spark, orders, tag):
    """Correct the discounts, and record why, in one commit, then check the result. Returns rows before and after."""
    rows_before = spark.table(orders).count()
    spark.sql(f"""MERGE INTO {orders} t
                  USING (SELECT order_id, line_no, correct_discount_ghs, reason FROM judged WHERE outcome = 'applied') c
                  ON t.order_id = c.order_id AND t.line_no = c.line_no
                  WHEN MATCHED AND NOT (t.discount_ghs <=> c.correct_discount_ghs AND t.correction_reason <=> c.reason)
                  THEN UPDATE SET discount_ghs = c.correct_discount_ghs, correction_reason = c.reason""")

    wrong = (
        spark.sql(f"""SELECT count(*) n FROM judged j LEFT JOIN {orders} o USING (order_id, line_no)
                          WHERE j.outcome = 'applied' AND NOT (o.discount_ghs <=> j.correct_discount_ghs
                                                             AND o.correction_reason <=> j.reason)""")
        .first()
        .n
    )
    rows_after = spark.table(orders).count()
    if wrong or rows_after != rows_before:
        raise RuntimeError(
            f"After the merge {wrong} line(s) are still wrong; rows {rows_before} -> {rows_after}. "
            f"Roll back with the tag '{tag}' (runbooks/recovery.md)."
        )
    return rows_before, rows_after


def show_before_and_after(spark, orders, tag):
    """Print the corrected sale as it was at `tag` and as it is now."""
    spark.sql(f"""
        SELECT 'before' AS version, count(*) lines, sum(quantity * unit_price_ghs) gross, sum(discount_ghs) discount,
               sum(quantity * unit_price_ghs - discount_ghs) net FROM {orders} VERSION AS OF '{tag}'
                   WHERE promo_code = 'FS2603A'
        UNION ALL
        SELECT 'after', count(*), sum(quantity * unit_price_ghs), sum(discount_ghs),
               sum(quantity * unit_price_ghs - discount_ghs) FROM {orders} WHERE promo_code = 'FS2603A'""").show(
        truncate=False
    )
