"""Declarative pipeline: trips_bronze (src/load_bronze.py) -> trips_checked -> dq_month -> Gold."""
from pyspark import pipelines as dp
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from rules import MONTH_RULES, ROW_RULES, broken

spark = SparkSession.active()


@dp.table(comment="Silver: the newest version of each month and type. Bad rows stay, with the rules they break.",
          replace_using=["year_month", "taxi_type"], sequence_by="landed_at",
          cluster_by=["year_month", "taxi_type"])
@dp.expect_all({f"no_{name}": rule for name, rule in ROW_RULES.items()})
def trips_checked():
    return spark.readStream.table("trips_bronze").withColumn("reject_reason", F.expr(broken(ROW_RULES)))


@dp.materialized_view(comment="One quality result per month and type. Only PASS reaches Gold.")
@dp.expect_all(MONTH_RULES)
def dq_month():
    good = F.col("reject_reason").isNull()
    breaks = {name: F.coalesce(F.col("reject_reason").contains(name), F.lit(False)) for name in ROW_RULES}
    counts = spark.read.table("trips_checked").groupBy("year_month", "taxi_type").agg(
        F.max("landed_at").alias("landed_at"),
        F.max("source_rows").alias("source_rows"),
        F.count(F.lit(1)).alias("read_rows"),
        F.count_if(good).alias("good_rows"),
        *[F.count_if(broke).alias(name) for name, broke in breaks.items()],
        F.count_if(F.col("pickup_location_id").isNull()).alias("empty_zones"))
    return (counts.withColumn("failed_rules", F.expr(broken(MONTH_RULES)))
            .withColumn("status", F.when(F.col("failed_rules").isNull(), "PASS").otherwise("FAIL")))


@dp.materialized_view(comment="Gold: good trips per pickup hour, type and zone, only from months that passed.",
                      cluster_by=["year_month", "taxi_type"])
def trips_hourly():
    # landed_at too: a check counts only for the version of the month that it looked at.
    passed = spark.read.table("dq_month").where("status = 'PASS'").select("year_month", "taxi_type", "landed_at")
    return (spark.read.table("trips_checked").where("reject_reason IS NULL")
            .join(passed, ["year_month", "taxi_type", "landed_at"])
            .groupBy("year_month", F.date_trunc("hour", "pickup_datetime").alias("pickup_hour"), "taxi_type",
                     "pickup_location_id")
            .agg(F.count(F.lit(1)).alias("trips"), F.count_if("is_shared").alias("shared_trips")))


@dp.materialized_view(comment="Gold: trips per month, borough, hour of day and type.")
def borough_hour():
    zones = spark.read.table("dim_zone").select(F.col("location_id").alias("pickup_location_id"), "borough")
    borough = F.expr("""CASE borough WHEN 'EWR' THEN 'Newark Airport' WHEN 'N/A' THEN 'Outside NYC'
                        ELSE coalesce(borough, 'Unknown') END""")
    return (spark.read.table("trips_hourly").join(zones, "pickup_location_id", "left")
            .groupBy("year_month", borough.alias("borough"), F.hour("pickup_hour").alias("hour_of_day"), "taxi_type")
            .agg(F.sum("trips").alias("trips")))


@dp.materialized_view(comment="Gold: trips per month, zone and type.")
def zone_month():
    return (spark.read.table("trips_hourly").groupBy("year_month", "pickup_location_id", "taxi_type")
            .agg(F.sum("trips").alias("trips"), F.sum("shared_trips").alias("shared_trips")))
