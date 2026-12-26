"""What the job's tasks share: the volume and the Spark session. `schema` is always `catalog.schema`."""
from __future__ import annotations

from pyspark.sql import SparkSession

VOLUME = "lake"  # raw TLC files, unchanged; it and the schema are declared in databricks.yml


def get_spark() -> SparkSession:
    spark = SparkSession.builder.getOrCreate()
    # Timestamps hold New York clock time stored as UTC: any other session zone could shift the hour.
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    return spark
