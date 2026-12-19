"""One way to start Spark for every job."""

from pyspark.sql import SparkSession


def get_spark(app_name):
    """A Spark session that runs in Ghana time."""
    # UTC: Ghana is on UTC all year, so stored times read as Ghana local time.
    spark = SparkSession.builder.appName(app_name).config("spark.sql.session.timeZone", "UTC").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
