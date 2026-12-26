"""Quality rules on Spark."""
from datetime import datetime

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

from load_month import to_canonical  # noqa: E402
from rules import MONTH_RULES, ROW_RULES, broken  # noqa: E402

SCHEMA = T.StructType([
    T.StructField("taxi_type", T.StringType()),
    T.StructField("pickup_datetime", T.TimestampType()),
    T.StructField("dropoff_datetime", T.TimestampType()),
    T.StructField("pickup_location_id", T.IntegerType()),
    T.StructField("passenger_count", T.IntegerType()),
    T.StructField("trip_distance", T.DoubleType()),
    T.StructField("fare_amount", T.DoubleType()),
    T.StructField("total_amount", T.DoubleType()),
    T.StructField("base_passenger_fare", T.DoubleType()),
    T.StructField("is_shared", T.BooleanType()),
])
FEB = datetime(2024, 2, 10, 10, 0)
FEB_15 = datetime(2024, 2, 10, 10, 15)


def row(**overrides):
    base = {"taxi_type": "yellow", "pickup_datetime": FEB, "dropoff_datetime": FEB_15, "pickup_location_id": 5,
            "passenger_count": 1, "trip_distance": 2.0, "fare_amount": 10.0, "total_amount": 12.0,
            "base_passenger_fare": None, "is_shared": False}
    return {**base, **overrides}


def evaluate(spark, rows, year_month):
    """The rules that each row breaks."""
    df = spark.createDataFrame([(year_month, *(r[f.name] for f in SCHEMA)) for r in rows],
                               T.StructType([T.StructField("year_month", T.StringType()), *SCHEMA]))
    return [set((r[0] or "").split(", ")) - {""} for r in df.select(F.expr(broken(ROW_RULES))).collect()]


def test_reject_rules_per_case(spark):
    cases = {
        "clean": (row(), set()),
        "previous_month": (row(pickup_datetime=datetime(2024, 1, 31, 23, 59), dropoff_datetime=FEB),
                           {"out_of_month"}),
        "next_month_start": (row(pickup_datetime=datetime(2024, 3, 1), dropoff_datetime=datetime(2024, 3, 1, 0, 5)),
                             {"out_of_month"}),
        "last_second_of_month": (row(pickup_datetime=datetime(2024, 2, 29, 23, 59, 59),
                                     dropoff_datetime=datetime(2024, 3, 1, 0, 10)), set()),
        "null_pickup": (row(pickup_datetime=None), {"out_of_month"}),
        "zero_duration": (row(dropoff_datetime=FEB), {"dropoff_before_pickup"}),
        "dropoff_first": (row(dropoff_datetime=datetime(2024, 2, 10, 9, 0)), {"dropoff_before_pickup"}),
        "null_dropoff": (row(dropoff_datetime=None), set()),
        "flex_fare_negative_fare_positive_total": (row(fare_amount=-1.0, total_amount=3.0), set()),
        "negative_total": (row(total_amount=-0.5), {"negative_amount"}),
        "hvfhv_negative_fare": (row(taxi_type="hvfhv", base_passenger_fare=-1.0), {"negative_amount"}),
        "null_amounts": (row(fare_amount=None, total_amount=None), set()),
        "negative_distance": (row(trip_distance=-0.1), {"negative_distance"}),
        "null_distance": (row(trip_distance=None), set()),
    }
    results = evaluate(spark, [r for r, _ in cases.values()], "2024-02")
    for (name, (_, expected)), result in zip(cases.items(), results, strict=True):
        assert result == expected, name


def test_november_clock_change_trips_are_kept(spark):
    """Clocks went back 02:00 -> 01:00 on Sunday 2023-11-05."""
    def trip(day, pickup, dropoff):
        return row(pickup_datetime=datetime(2023, 11, day, *pickup), dropoff_datetime=datetime(2023, 11, day, *dropoff))

    rejected = {"dropoff_before_pickup"}
    cases = {
        "repeated_hour": (trip(5, (1, 50), (1, 10)), set()),
        "repeated_hour_edges": (trip(5, (1, 59, 59), (1, 0)), set()),
        "same_times_previous_night": (trip(4, (1, 50), (1, 10)), rejected),
        "same_times_next_sunday": (trip(12, (1, 50), (1, 10)), rejected),
        "dropoff_before_repeated_hour": (trip(5, (1, 30), (0, 59, 59)), rejected),
        "pickup_after_repeated_hour": (trip(5, (2, 0), (1, 30)), rejected),
        "placeholder_dropoff": (row(pickup_datetime=datetime(2023, 11, 5, 1, 50),
                                    dropoff_datetime=datetime(1989, 1, 1)), rejected),
        "null_dropoff": (row(pickup_datetime=datetime(2023, 11, 5, 1, 50), dropoff_datetime=None), set()),
    }
    results = evaluate(spark, [r for r, _ in cases.values()], "2023-11")
    for (name, (_, expected)), result in zip(cases.items(), results, strict=True):
        assert result == expected, name
    # Same clock times on the first Sunday of another month: rejected.
    march = row(pickup_datetime=datetime(2024, 3, 3, 1, 50), dropoff_datetime=datetime(2024, 3, 3, 1, 10))
    assert evaluate(spark, [march], "2024-03") == [rejected]


def test_pipeline_month_rules(spark):
    good = {"taxi_type": "yellow", "source_rows": 100, "read_rows": 100, "good_rows": 90, "empty_zones": 0}
    cases = [(good, None), ({**good, "read_rows": 99}, "no_rows_lost"), ({**good, "good_rows": 89}, "few_rejects"),
             ({**good, "good_rows": 0}, "few_rejects, not_empty"), ({**good, "empty_zones": 1}, "zones_present"),
             ({**good, "empty_zones": 80, "taxi_type": "fhv"}, None)]
    df = spark.createDataFrame([tuple(c.values()) for c, _ in cases], list(good))
    assert [r[0] for r in df.select(F.expr(broken(MONTH_RULES))).collect()] == [expected for _, expected in cases]


def test_early_fhv_placeholder_dropoff_becomes_null_and_is_kept(spark):
    """fhv up to 2017-05 has 1989-01-01 00:00:00 as dropoff; a real dropoff before the pickup is still rejected."""
    dropoffs = [datetime(1989, 1, 1), datetime(1989, 1, 1), datetime(2015, 1, 5, 10, 15), datetime(2015, 1, 5, 9, 0)]
    raw = spark.createDataFrame(
        [("B00001", datetime(2015, 1, 5, 10, 0), d, 5, 6, None) for d in dropoffs],
        "dispatching_base_num string, pickup_datetime timestamp, dropOff_datetime timestamp, PUlocationID int, "
        "DOlocationID int, SR_Flag int")
    canonical = to_canonical(raw, "fhv", "test")
    assert [r.dropoff_datetime for r in canonical.collect()] == [None, None, *dropoffs[2:]]
    reasons = canonical.withColumn("year_month", F.lit("2015-01")).select(F.expr(broken(ROW_RULES)))
    assert [r[0] for r in reasons.collect()] == [None, None, None, "dropoff_before_pickup"]
