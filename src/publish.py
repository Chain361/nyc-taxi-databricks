"""Last task of the job: write the dashboard's summary files from Gold, also when there was nothing to load.

The public dashboard (app/streamlit_app.py) reads them: only trip totals belong here.
"""
from __future__ import annotations

import argparse
import json
import os
from datetime import UTC, datetime

from pyspark.sql import SparkSession

from lake import VOLUME, get_spark

QUERIES = {
    "borough_hour.csv": """
        SELECT year_month, borough, hour_of_day, taxi_type, trips
        FROM {schema}.borough_hour ORDER BY 1, 2, 3, 4""",
    "zone_month.csv": """
        SELECT year_month, pickup_location_id, taxi_type, trips, shared_trips
        FROM {schema}.zone_month ORDER BY 1, 2, 3""",
}
# Months that failed a rule, or where a Gold table does not hold exactly the good rows that dq_month counted.
PROBLEMS = """
    SELECT year_month, taxi_type, coalesce(MAX(failed_rules), 'Gold differs from dq_month') AS problem
    FROM (SELECT year_month, taxi_type, failed_rules, good_rows, 0 AS boroughs, 0 AS zones FROM {schema}.dq_month
          UNION ALL SELECT year_month, taxi_type, NULL, 0, trips, 0 FROM {schema}.borough_hour
          UNION ALL SELECT year_month, taxi_type, NULL, 0, 0, trips FROM {schema}.zone_month)
    GROUP BY year_month, taxi_type
    HAVING MAX(failed_rules) IS NOT NULL OR SUM(good_rows) <> SUM(boroughs) OR SUM(good_rows) <> SUM(zones)
    ORDER BY year_month, taxi_type"""


def publish(spark: SparkSession, schema: str, folder: str) -> None:
    # Every check and query first: if one fails, the files stay as they were.
    problems = [" ".join(row) for row in spark.sql(PROBLEMS.format(schema=schema)).collect()]
    if problems:
        raise RuntimeError(f"not published, the dashboard keeps its old files: {'; '.join(problems)}")
    csvs = {name: spark.sql(query.format(schema=schema)).collect() for name, query in QUERIES.items()}
    os.makedirs(folder, exist_ok=True)
    for name, rows in csvs.items():
        with open(f"{folder}/{name}", "w", encoding="utf-8") as f:
            f.write(",".join(rows[0].__fields__) + "\n")
            f.writelines(",".join("" if v is None else str(v) for v in row) + "\n" for row in rows)
    with open(f"{folder}/updated.json", "w", encoding="utf-8") as f:
        json.dump({"updated_at": datetime.now(UTC).isoformat(timespec="seconds")}, f)
    print(f"[PUBLISH] {({name: len(rows) for name, rows in csvs.items()})} -> {folder}")


def main() -> None:
    parser = argparse.ArgumentParser()
    for name in ("catalog", "schema"):
        parser.add_argument(f"--{name}", required=True)
    args = parser.parse_args()
    publish(get_spark(), f"{args.catalog}.{args.schema}",
            f"/Volumes/{args.catalog}/{args.schema}/{VOLUME}/dashboard")


if __name__ == "__main__":
    main()
