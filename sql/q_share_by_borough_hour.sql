-- Each service type's share of trips per month, pickup borough and hour of day, from :from_month to :to_month.
-- share_pct adds up to 100 within one month, borough and hour. A type with no trips there has no row.
-- Trips without a pickup zone (most fhv trips) are kept under borough 'Unknown'; 'N/A' is outside New York City.
-- pickup_hour is New York local time although it is stored as UTC: do not convert the time zone.
WITH hourly AS (
  SELECT f.year_month, COALESCE(z.borough, 'Unknown') AS pickup_borough, hour(f.pickup_hour) AS hour_of_day,
         f.taxi_type, SUM(f.trips) AS trips
  FROM workspace.nyc_taxi_prod.fact_trips_hourly f
  LEFT JOIN workspace.nyc_taxi_prod.dim_zone z ON z.location_id = f.pickup_location_id
  WHERE f.year_month BETWEEN :from_month AND :to_month
  GROUP BY ALL
)
SELECT year_month, pickup_borough, hour_of_day, taxi_type, trips,
       ROUND(100.0 * trips / SUM(trips) OVER (PARTITION BY year_month, pickup_borough, hour_of_day), 2) AS share_pct
FROM hourly
ORDER BY year_month, pickup_borough, hour_of_day, trips DESC
