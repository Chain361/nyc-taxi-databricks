"""Load TLC files into trips_bronze, where rows are only ever added. The pipeline in src/pipeline does the rest.

Every attempt gets its own landed_at, and the pipeline keeps the newest one per month and type: a retry is safe.
"""
from __future__ import annotations

import argparse
from datetime import UTC, datetime

import pyarrow.parquet as pq
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from bronze_to_silver import to_canonical
from lake import VOLUME, get_spark
from load_month import fetch, sha256
from taxi_types import OPTIONAL_COLUMNS, TAXI_TYPES, bronze_prefix, missing_columns, month_bounds, tlc_url


def land(spark: SparkSession, schema: str, files: str, year_month: str, taxi_type: str, code_version: str) -> None:
    path = fetch(tlc_url(taxi_type, year_month), f"{files}/{bronze_prefix(taxi_type, year_month)}".rstrip("/"))
    raw, rows = spark.read.parquet(path), pq.read_metadata(path).num_rows
    missing = set(missing_columns(taxi_type, raw.columns)) - set(OPTIONAL_COLUMNS)
    if missing or not rows:
        raise ValueError(f"{path} not loaded: {rows} rows, missing columns {sorted(missing)}")
    facts = {"year_month": year_month, "source_rows": rows, "source_sha256": sha256(path),
             "code_version": code_version, "landed_at": datetime.now(UTC)}
    (to_canonical(raw, taxi_type, path).drop("ingested_at")
     .withColumns({name: F.lit(value) for name, value in facts.items()})
     .write.mode("append").saveAsTable(f"{schema}.trips_bronze"))
    print(f"[LANDED] {year_month} {taxi_type}: {rows} rows")


def main() -> None:
    parser = argparse.ArgumentParser()
    for name in ("catalog", "schema", "months", "taxi-types", "code-version"):
        parser.add_argument(f"--{name}", required=True)
    args = parser.parse_args()
    months = [month_bounds(m)[0].strftime("%Y-%m") for m in args.months.split(",")]
    taxi_types = args.taxi_types.split(",")
    if not set(taxi_types) <= set(TAXI_TYPES):
        raise ValueError(f"taxi types must be among {TAXI_TYPES}; got {taxi_types}")
    failed = []
    for year_month in months:
        for taxi_type in taxi_types:
            try:
                land(get_spark(), f"{args.catalog}.{args.schema}", f"/Volumes/{args.catalog}/{args.schema}/{VOLUME}",
                     year_month, taxi_type, args.code_version)
            except Exception as e:  # one bad file must not stop the others; the task still fails below
                print(f"[FAILED] {year_month} {taxi_type}: {e}")
                failed.append(f"{year_month} {taxi_type}")
    if failed:
        raise RuntimeError(f"not loaded: {failed}")


if __name__ == "__main__":
    main()
