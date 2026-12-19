"""The exact columns and types we expect in every raw export.

Two platforms wrote the history, and their files differ:
  clickstream  old: price_ghs (double, cedis), no app_version, time without a zone
               new: price_pesewas (integer), app_version, time marked as UTC
  orders       old: customer_id is a number;  new: customer_id is text

Reading one platform with the other's schema would fail, or quietly fill a
renamed column with NULL. So each is read with its own schema.
"""

from datetime import date

from pyspark.sql.types import (
    DateType,
    DecimalType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampNTZType,
    TimestampType,
)

MONEY = DecimalType(12, 2)


def _struct(*columns):
    return StructType([StructField(name, kind) for name, kind in columns])


def _clickstream(time_type, price, *extra):
    return _struct(
        ("event_id", StringType()),
        ("session_id", StringType()),
        ("customer_id", LongType()),
        ("product_id", IntegerType()),
        ("event_type", StringType()),
        ("event_ts", time_type),
        price,
        ("device", StringType()),
        ("city", StringType()),
        ("referrer", StringType()),
        ("order_id", StringType()),
        *extra,
    )


def _orders(customer_type):
    return _struct(
        ("order_id", StringType()),
        ("line_no", IntegerType()),
        ("customer_id", customer_type),
        ("product_id", IntegerType()),
        ("quantity", IntegerType()),
        ("unit_price_ghs", MONEY),
        ("discount_ghs", MONEY),
        ("promo_code", StringType()),
        ("order_ts", TimestampNTZType()),
        ("channel", StringType()),
        ("city", StringType()),
        ("status", StringType()),
        ("exported_at", TimestampNTZType()),
    )


CLICKSTREAM_OLD = _clickstream(TimestampNTZType(), ("price_ghs", DoubleType()))
CLICKSTREAM_NEW = _clickstream(TimestampType(), ("price_pesewas", LongType()), ("app_version", StringType()))
ORDERS_OLD = _orders(LongType())
ORDERS_NEW = _orders(StringType())

# First order export written by the new platform.
CLICKSTREAM_NEW_FROM = date(2025, 7, 14)  # first full day; the shop was closed on 13 July
ORDERS_NEW_FROM = "2025-08-02"

PROMOTIONS = _struct(
    ("promo_code", StringType()),
    ("promo_name", StringType()),
    ("category", StringType()),
    ("hero_product_id", IntegerType()),
    ("discount_pct", IntegerType()),
    ("starts_at_local", TimestampNTZType()),
    ("ends_at_local", TimestampNTZType()),
)

# Amounts are read as text first: the list is typed by people, so a badly
# written value must be seen and reported, not silently turned into NULL.
CORRECTIONS = _struct(
    ("order_id", StringType()),
    ("line_no", StringType()),
    ("correct_discount_ghs", StringType()),
    ("reason", StringType()),
    ("raised_on", StringType()),
)

PRODUCTS = _struct(
    ("product_id", IntegerType()),
    ("product_name", StringType()),
    ("category", StringType()),
    ("subcategory", StringType()),
    ("brand", StringType()),
    ("list_price_ghs", MONEY),
    ("launched_on", DateType()),
)


def arrow_type(spark_type):
    """How a Spark type appears in a Parquet file's footer (pyarrow's names)."""
    names = {
        "StringType": "string",
        "LongType": "int64",
        "IntegerType": "int32",
        "DoubleType": "double",
        "TimestampNTZType": "timestamp[us]",
        "TimestampType": "timestamp[us, tz=UTC]",
        "DateType": "date32[day]",
    }
    if isinstance(spark_type, DecimalType):
        return f"decimal128({spark_type.precision}, {spark_type.scale})"
    return names[type(spark_type).__name__]


PROMOTIONS_HEADER = PROMOTIONS.fieldNames()
CORRECTIONS_HEADER = CORRECTIONS.fieldNames()
