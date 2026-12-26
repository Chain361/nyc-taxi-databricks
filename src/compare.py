"""Fail unless the declarative pipeline gives the same result as today's tables. Goes away with those tables.

Compares every month and type of the years that trips_bronze holds: rows read, rows kept, rows per reject rule, and the
trips of every hour and zone.
"""
from __future__ import annotations

import argparse

from pyspark.sql import Row, SparkSession

from lake import get_spark
from taxi_types import REJECT_RULES

COUNTS = {"read_rows": "o.read_rows", "good_rows": "o.written_rows",
          **{rule: f"coalesce(o.rejects['{rule}'], 0)" for rule in REJECT_RULES}}
QUERY = f"""
WITH hours AS (
    SELECT year_month, taxi_type, COUNT(*) AS different FROM (
        SELECT year_month, taxi_type FROM (
            SELECT year_month, taxi_type, pickup_hour, pickup_location_id, trips, shared_trips
            FROM {{schema}}.fact_trips_hourly
            UNION ALL
            SELECT year_month, taxi_type, pickup_hour, pickup_location_id, -trips, -shared_trips
            FROM {{schema}}.trips_hourly)
        GROUP BY year_month, taxi_type, pickup_hour, pickup_location_id
        HAVING SUM(trips) <> 0 OR SUM(shared_trips) <> 0)
    GROUP BY year_month, taxi_type)
SELECT o.year_month, o.taxi_type, o.written_rows,
       CASE WHEN n.status IS NULL THEN 'missing'
            WHEN n.status <> 'PASS' THEN concat('FAIL: ', n.failed_rules)
            WHEN {" OR ".join(f"n.{new} <> {old}" for new, old in COUNTS.items())} THEN 'row counts differ'
            WHEN h.different > 0 THEN concat(h.different, ' hours and zones differ') END AS problem
FROM {{schema}}.dq_reports o
LEFT JOIN {{schema}}.dq_month n ON n.year_month = o.year_month AND n.taxi_type = o.taxi_type
LEFT JOIN hours h ON h.year_month = o.year_month AND h.taxi_type = o.taxi_type
WHERE o.status = 'PASS' AND o.in_gold
  AND left(o.year_month, 4) IN (SELECT left(year_month, 4) FROM {{schema}}.dq_month)
ORDER BY o.year_month, o.taxi_type"""


def compare(spark: SparkSession, schema: str) -> list[Row]:
    """One row per month and type; `problem` is null when both sides agree."""
    return spark.sql(QUERY.format(schema=schema)).collect()


def main() -> None:
    parser = argparse.ArgumentParser()
    for name in ("catalog", "schema"):
        parser.add_argument(f"--{name}", required=True)
    args = parser.parse_args()
    rows = compare(get_spark(), f"{args.catalog}.{args.schema}")
    problems = [f"{r.year_month} {r.taxi_type}: {r.problem}" for r in rows if r.problem]
    print(f"[COMPARE] years {sorted({r.year_month[:4] for r in rows})}: {len(rows)} months and types, "
          f"{sum(r.written_rows for r in rows):,} trips, {len(problems)} different")
    if problems or not rows:
        raise RuntimeError("not equal to today's tables: " + ("; ".join(problems) or "nothing to compare"))


if __name__ == "__main__":
    main()
