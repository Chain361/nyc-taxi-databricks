"""Quality rules of the declarative pipeline, as SQL that is true for good data.

src/pipeline/trips.py uses each rule twice: as an expectation (Databricks counts the violations) and to write down which
rules a row or a month breaks. The row rules mean the same as reject_conditions in bronze_to_silver.py; tests run both.
"""
from __future__ import annotations

_FIRST_DAY = "CAST(concat(year_month, '-01') AS TIMESTAMP)"
# TLC times are New York local time without an offset. On the first Sunday of November 01:00-02:00 happens twice, so a
# valid trip can end "before" it starts when both times are in that hour.
_FIRST_SUNDAY = "CAST(next_day(date_sub(CAST(concat(year_month, '-01') AS DATE), 1), 'SUN') AS TIMESTAMP)"
_REPEATED_HOUR = f"""(year_month LIKE '%-11' AND dropoff_datetime >= {_FIRST_SUNDAY} + INTERVAL 1 HOUR
    AND pickup_datetime < {_FIRST_SUNDAY} + INTERVAL 2 HOURS)"""

ROW_RULES = {
    "out_of_month": f"""coalesce(pickup_datetime >= {_FIRST_DAY}
        AND pickup_datetime < {_FIRST_DAY} + INTERVAL 1 MONTH, false)""",
    "dropoff_before_pickup": f"coalesce(dropoff_datetime > pickup_datetime OR {_REPEATED_HOUR}, true)",
    # Not fare_amount: real Flex Fare trips can have a negative fare with a positive total. fhv has no amounts.
    "negative_amount": "coalesce(if(taxi_type = 'hvfhv', base_passenger_fare, total_amount) >= 0, true)",
    "negative_distance": "coalesce(trip_distance >= 0, true)",
}

MONTH_RULES = {
    "no_rows_lost": "read_rows = source_rows",
    "few_rejects": "good_rows >= 0.9 * read_rows",
    "not_empty": "good_rows > 0",
    "zones_present": "taxi_type = 'fhv' OR empty_zones = 0",  # most fhv zones are empty at the source
}


def broken(rules: dict[str, str]) -> str:
    """SQL for the names of the broken rules, separated by commas; null when there are none."""
    names = ", ".join(f"CASE WHEN NOT ({rule}) THEN '{name}' END" for name, rule in rules.items())
    return f"nullif(concat_ws(', ', {names}), '')"
