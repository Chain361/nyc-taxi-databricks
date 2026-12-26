"""Load one month: TLC file -> volume -> trips_bronze. The pipeline in src/pipeline does the rest.

trips_bronze only ever grows. Every version of a file gets its own landed_at, and the pipeline keeps the newest one per
month and type.
"""
from __future__ import annotations

import argparse
import hashlib
import os
import re
import urllib.request
from datetime import UTC, datetime

import pyarrow.parquet as pq
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from lake import VOLUME, get_spark
from taxi_types import (
    CANONICAL_COLUMNS,
    DROPOFF_PLACEHOLDER,
    OPTIONAL_COLUMNS,
    SHARED_FLAG,
    TAXI_TYPES,
    bronze_prefix,
    missing_columns,
    month_bounds,
    resolve_columns,
    tlc_url,
)


def fetch(url: str, folder: str) -> str:
    """Download url into folder and return the path. The name holds TLC's version of the file (its ETag), so a file that
    TLC revises is stored next to the old one, never over it."""
    with urllib.request.urlopen(url, timeout=60) as response:
        version = re.sub(r"[^0-9A-Za-z-]", "", response.headers.get("ETag") or "")
        if not version:
            raise OSError(f"{url} has no ETag: its versions cannot be told apart")
        path = f"{folder}/{url.rsplit('/', 1)[1].removesuffix('.parquet')}.{version}.parquet"
        if os.path.exists(path):
            print(f"[SKIP] {path}")
            return path
        os.makedirs(folder, exist_ok=True)
        # Written under another name first: a file with its final name is always complete.
        part, actual = f"{path}.part", 0
        with open(part, "wb") as out:
            while chunk := response.read(8 * 1024 * 1024):
                out.write(chunk)
                actual += len(chunk)
        length = response.headers.get("Content-Length")
        if length and actual != int(length):
            os.remove(part)
            raise OSError(f"Truncated download {url}: {actual} of {length} bytes")
        os.rename(part, path)
    print(f"[OK] {url} -> {path} ({actual} bytes)")
    return path


def sha256(path: str) -> str:
    with open(path, "rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def to_canonical(raw: DataFrame, taxi_type: str, source_file: str) -> DataFrame:
    """Select/cast to the canonical columns; unmapped columns and placeholder dropoffs become null."""
    print(f"[COLUMNS] {taxi_type} {source_file}: {raw.columns}")
    resolved = resolve_columns(taxi_type, raw.columns)
    columns = [
        (F.col(src) if src else F.lit(None)).cast(spark_type).alias(canon)
        for canon, spark_type in CANONICAL_COLUMNS.items()
        for src in [resolved[canon]]
    ]
    return raw.select(
        F.lit(taxi_type).alias("taxi_type"),
        *columns,
        shared_expr(taxi_type, raw.columns).alias("is_shared"),
        F.lit(source_file).alias("source_file"),
    ).withColumn("dropoff_datetime", F.when(F.col("dropoff_datetime") != F.lit(DROPOFF_PLACEHOLDER),
                                            F.col("dropoff_datetime")))


def shared_expr(taxi_type: str, file_columns: list[str]) -> Column:
    by_lower = {c.lower(): c for c in file_columns}
    column, values = SHARED_FLAG.get(taxi_type, (None, ()))
    src = by_lower.get(column.lower()) if column else None
    if src is None:
        return F.lit(False)
    return F.coalesce(F.upper(F.trim(F.col(src).cast("string"))).isin(*values), F.lit(False))


def land(spark: SparkSession, table: str, path: str, year_month: str, taxi_type: str, code_version: str) -> None:
    """Append the file to trips_bronze, unless its newest version there is this file, read by this code."""
    digest = sha256(path)
    if spark.catalog.tableExists(table):
        newest = spark.sql(f"""SELECT source_sha256, code_version FROM {table}
                               WHERE year_month = '{year_month}' AND taxi_type = '{taxi_type}'
                               ORDER BY landed_at DESC LIMIT 1""").first()
        if newest == (digest, code_version):
            print(f"[SKIP] {year_month} {taxi_type}: already in {table}")
            return
    raw, rows = spark.read.parquet(path), pq.read_metadata(path).num_rows
    missing = set(missing_columns(taxi_type, raw.columns)) - set(OPTIONAL_COLUMNS)
    if missing or not rows:
        raise ValueError(f"{path}: {rows} rows, missing columns {sorted(missing)}")
    facts = {"year_month": year_month, "source_rows": rows, "source_sha256": digest, "code_version": code_version,
             "landed_at": datetime.now(UTC)}
    (to_canonical(raw, taxi_type, path).withColumns({name: F.lit(value) for name, value in facts.items()})
     # mergeSchema: a column added later becomes null in the old rows.
     .write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(table))
    print(f"[LANDED] {year_month} {taxi_type}: {rows} rows")


def load(spark: SparkSession, schema: str, files: str, year_month: str, taxi_types: list[str],
         code_version: str) -> None:
    failed = []
    for taxi_type in taxi_types:
        try:
            path = fetch(tlc_url(taxi_type, year_month), f"{files}/{bronze_prefix(taxi_type, year_month)}".rstrip("/"))
            land(spark, f"{schema}.trips_bronze", path, year_month, taxi_type, code_version)
        except Exception as e:  # one bad file must not stop the others; the task still fails below
            print(f"[FAILED] {year_month} {taxi_type}: {e}")
            failed.append(taxi_type)
    if failed:
        raise RuntimeError(f"not loaded for {year_month}: {failed}")


def main() -> None:
    parser = argparse.ArgumentParser()
    for name in ("catalog", "schema", "year-month", "taxi-types", "code-version"):
        parser.add_argument(f"--{name}", required=True)
    args = parser.parse_args()
    year_month = month_bounds(args.year_month)[0].strftime("%Y-%m")
    taxi_types = args.taxi_types.split(",")
    if not set(taxi_types) <= set(TAXI_TYPES):
        raise ValueError(f"taxi types must be among {TAXI_TYPES}; got {taxi_types}")
    load(get_spark(), f"{args.catalog}.{args.schema}", f"/Volumes/{args.catalog}/{args.schema}/{VOLUME}", year_month,
         taxi_types, args.code_version)


if __name__ == "__main__":
    main()
