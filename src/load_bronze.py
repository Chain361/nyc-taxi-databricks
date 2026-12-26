"""Fill trips_bronze from the raw files that load_months has already loaded; nothing is downloaded.

trips_bronze only ever grows. Every version of a file gets its own landed_at, and the pipeline in src/pipeline
keeps the newest one per month and type. A run takes one year, so that a backfill can be spread over several days.
"""
from __future__ import annotations

import argparse
from collections import Counter
from datetime import UTC, datetime

import pyarrow.parquet as pq
from pyspark.sql import Row, SparkSession
from pyspark.sql import functions as F

from bronze_to_silver import to_canonical
from lake import get_spark
from load_month import sha256
from taxi_types import OPTIONAL_COLUMNS, missing_columns


def waiting(spark: SparkSession, schema: str) -> list[Row]:
    """Files that today's tables were built from and trips_bronze does not hold, oldest month first."""
    files = spark.table(f"{schema}.dq_reports").where("status = 'PASS' AND in_gold").select(
        "year_month", "taxi_type", "source_file", "source_sha256")
    if spark.catalog.tableExists(f"{schema}.trips_bronze"):
        keys = ["year_month", "taxi_type", "source_sha256"]
        files = files.join(spark.table(f"{schema}.trips_bronze").select(*keys).distinct(), keys, "left_anti")
    return sorted(files.collect(), key=lambda f: (f.year_month, f.taxi_type))


def land(spark: SparkSession, schema: str, file: Row, code_version: str) -> None:
    path = file.source_file
    if sha256(path) != file.source_sha256:
        raise ValueError(f"{path} is not the file that was loaded: its checksum differs")
    raw, rows = spark.read.parquet(path), pq.read_metadata(path).num_rows
    missing = set(missing_columns(file.taxi_type, raw.columns)) - set(OPTIONAL_COLUMNS)
    if missing or not rows:
        raise ValueError(f"{path}: {rows} rows, missing columns {sorted(missing)}")
    facts = {"year_month": file.year_month, "source_rows": rows, "source_sha256": file.source_sha256,
             "code_version": code_version, "landed_at": datetime.now(UTC)}
    (to_canonical(raw, file.taxi_type, path).drop("ingested_at")
     .withColumns({name: F.lit(value) for name, value in facts.items()})
     .write.mode("append").saveAsTable(f"{schema}.trips_bronze"))
    print(f"[LANDED] {file.year_month} {file.taxi_type}: {rows} rows")


def fill(spark: SparkSession, schema: str, year: str, code_version: str) -> None:
    files, failed = waiting(spark, schema), []
    year = year or (files[0].year_month[:4] if files else "")
    for file in files:
        if file.year_month[:4] != year:
            continue
        try:
            land(spark, schema, file, code_version)
        except Exception as e:  # one bad file must not stop the others; the task still fails below
            print(f"[FAILED] {file.year_month} {file.taxi_type}: {e}")
            failed.append(f"{file.year_month} {file.taxi_type}")
    left = Counter(f.year_month[:4] for f in files if f.year_month[:4] != year)
    print(f"[DONE] year {year or '-'}; files waiting for a next run: {dict(left) or 'none'}")
    if failed:
        raise RuntimeError(f"not loaded: {failed}")


def main() -> None:
    parser = argparse.ArgumentParser()
    for name in ("catalog", "schema", "code-version"):
        parser.add_argument(f"--{name}", required=True)
    parser.add_argument("--year", default="", help="default: the oldest year with a file that is not in trips_bronze")
    args = parser.parse_args()
    if args.year and not (len(args.year) == 4 and args.year.isdigit()):
        raise ValueError(f"year must look like 2019; got {args.year}")
    fill(get_spark(), f"{args.catalog}.{args.schema}", args.year, args.code_version)


if __name__ == "__main__":
    main()
