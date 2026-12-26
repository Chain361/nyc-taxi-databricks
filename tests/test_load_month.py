"""Loads small TLC-like files into real Delta tables, and writes the dashboard's files from Gold.

On Databricks TEST_SCHEMA and TEST_FILES are set by run_on_databricks.py: serverless Spark cannot read local files.
"""
import hashlib
import os
from datetime import datetime

import pytest

pytest.importorskip("pyspark")

import pyarrow as pa  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402

import load_month  # noqa: E402
import publish  # noqa: E402
from taxi_types import COLUMN_MAP  # noqa: E402

TEST_SCHEMA = os.environ.get("TEST_SCHEMA", "spark_catalog.nyc_taxi_unit")
FEB = datetime(2024, 2, 10, 10, 0)
JAN = datetime(2024, 1, 31)


class Month:
    """Loads small TLC-like files for 2024-02 into a real table."""
    def __init__(self, spark, files, monkeypatch):
        self.spark, self.files, self.trips, self.without = spark, files, {}, ()
        monkeypatch.setattr(load_month, "fetch", self.write_file)

    def write_file(self, _url, folder):
        taxi_type = folder.split("taxi_type=")[1].split("/")[0]
        source = COLUMN_MAP[taxi_type]
        n = len(self.trips[taxi_type])
        table = {c: pa.array([1.0] * n) for c in [*source.values(), *(["SR_Flag"] if taxi_type == "fhv" else [])]}
        table[source["pickup_datetime"]] = pa.array(self.trips[taxi_type], pa.timestamp("us"))
        table[source["dropoff_datetime"]] = pa.array([datetime(2024, 3, 2)] * n, pa.timestamp("us"))
        os.makedirs(folder, exist_ok=True)
        path = f"{folder}/test.parquet"
        pq.write_table(pa.table({c: v for c, v in table.items() if c not in self.without}), path)
        return path

    def load(self, code="commit", **trips):
        self.trips = trips
        load_month.load(self.spark, TEST_SCHEMA, self.files, "2024-02", list(trips), code)

    def rows(self, query):
        return {tuple(r) for r in self.spark.sql(query.replace("FROM ", f"FROM {TEST_SCHEMA}.")).collect()}

    def bronze(self):
        """Rows and versions per type."""
        return self.rows("SELECT taxi_type, COUNT(*), COUNT(DISTINCT landed_at) FROM trips_bronze GROUP BY taxi_type")


@pytest.fixture(scope="session")
def files(spark, tmp_path_factory):
    """Folder for the TLC-like files. One schema for the session: a recreated volume is not visible to open()."""
    spark.sql(f"DROP SCHEMA IF EXISTS {TEST_SCHEMA} CASCADE")
    spark.sql(f"CREATE SCHEMA {TEST_SCHEMA}")
    volume = os.environ.get("TEST_FILES")
    if volume:
        spark.sql(f"CREATE VOLUME {TEST_SCHEMA}.{volume.rsplit('/', 1)[1]}")
    yield volume or str(tmp_path_factory.mktemp("files"))
    spark.sql(f"DROP SCHEMA {TEST_SCHEMA} CASCADE")


@pytest.fixture
def month(spark, files, monkeypatch):
    spark.sql(f"DROP TABLE IF EXISTS {TEST_SCHEMA}.trips_bronze")
    return Month(spark, files, monkeypatch)


def test_every_version_of_a_file_lands_once(month):
    for _ in range(2):  # a repeated run adds nothing
        month.load(yellow=[FEB, JAN], fhv=[FEB])  # the January trip too: the pipeline marks it
        assert month.bronze() == {("yellow", 2, 1), ("fhv", 1, 1)}
    month.load(yellow=[FEB, FEB, FEB])  # TLC revised the file
    assert month.bronze() == {("yellow", 5, 2), ("fhv", 1, 1)}
    month.load(yellow=[FEB, JAN])  # and went back to the first version, which is now the newest
    assert month.bronze() == {("yellow", 7, 3), ("fhv", 1, 1)}
    month.load(code="new commit", fhv=[FEB])  # a reload with new code
    assert month.bronze() == {("yellow", 7, 3), ("fhv", 2, 2)}


@pytest.mark.parametrize("bad", ["no_rows", "no_zone_column"])
def test_bad_file_is_not_loaded_and_does_not_stop_the_others(month, bad):
    month.without = ("PUlocationID",) if bad == "no_zone_column" else ()
    with pytest.raises(RuntimeError, match="2024-02: ..fhv"):
        month.load(fhv=[FEB] if bad == "no_zone_column" else [], yellow=[FEB, FEB])
    assert month.bronze() == {("yellow", 2, 1)}


def test_file_without_a_column_that_tlc_added_later_is_loaded(month):
    month.without = ("cbd_congestion_fee",)
    month.load(yellow=[FEB])
    assert month.rows("SELECT cbd_congestion_fee, total_amount FROM trips_bronze") == {(None, 1.0)}


def test_column_added_later_is_added_to_the_existing_table(month, monkeypatch):
    month.load(yellow=[FEB])
    monkeypatch.setitem(load_month.CANONICAL_COLUMNS, "note", "string")
    month.load(fhv=[FEB])
    assert "note" in month.spark.table(f"{TEST_SCHEMA}.trips_bronze").columns
    assert month.bronze() == {("yellow", 1, 1), ("fhv", 1, 1)}  # existing rows are kept


def test_rows_hold_what_is_needed_to_check_and_repeat_the_load(month):
    month.load(yellow=[FEB, FEB])
    [(rows, path, digest, code)] = month.rows("SELECT source_rows, source_file, source_sha256, code_version "
                                              "FROM trips_bronze")
    assert (rows, code) == (2, "commit")
    with open(path, "rb") as f:
        assert hashlib.sha256(f.read()).hexdigest() == digest


def test_publish_writes_the_dashboard_files_only_when_every_check_passes(spark, files):
    def gold(**tables):
        for name, rows in tables.items():
            spark.sql(f"CREATE OR REPLACE TABLE {TEST_SCHEMA}.{name} USING delta AS SELECT * FROM VALUES {rows}")

    def published():
        contents = []
        for name in ("borough_hour.csv", "zone_month.csv"):
            with open(f"{folder}/{name}") as f:
                contents.append(f.read().splitlines())
        return contents

    folder = f"{files}/dashboard"
    dq = "('2024-02', 'yellow', 2, CAST(NULL AS STRING)), ('2024-02', 'fhv', 1, {}) " \
         "AS t(year_month, taxi_type, good_rows, failed_rules)"
    boroughs = "('2024-02', 'Unknown', 10, 'fhv', {}), ('2024-02', 'Newark Airport', 10, 'yellow', 2) " \
               "AS t(year_month, borough, hour_of_day, taxi_type, trips)"
    gold(dq_month=dq.format("NULL"), borough_hour=boroughs.format(1),
         zone_month="('2024-02', 1, 'yellow', 2, 0), ('2024-02', NULL, 'fhv', 1, 1) "
                    "AS t(year_month, pickup_location_id, taxi_type, trips, shared_trips)")
    publish.publish(spark, TEST_SCHEMA, folder)
    expected = [["year_month,borough,hour_of_day,taxi_type,trips",
                 "2024-02,Newark Airport,10,yellow,2", "2024-02,Unknown,10,fhv,1"],
                ["year_month,pickup_location_id,taxi_type,trips,shared_trips",
                 "2024-02,,fhv,1,1", "2024-02,1,yellow,2,0"]]
    assert published() == expected

    gold(borough_hour=boroughs.format(5))
    with pytest.raises(RuntimeError, match="2024-02 fhv Gold differs from dq_month$"):
        publish.publish(spark, TEST_SCHEMA, folder)
    gold(borough_hour=boroughs.format(1), dq_month=dq.format("'few_rejects'"))
    with pytest.raises(RuntimeError, match="2024-02 fhv few_rejects$"):
        publish.publish(spark, TEST_SCHEMA, folder)
    assert published() == expected
