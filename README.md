# NYC Taxi Pipeline on Databricks

> **How does each TLC service type's share of monthly trips vary by pickup borough and hour of day, and how has that changed over time?**

The New York City Taxi and Limousine Commission (TLC) publishes trip records every month for four service types:

| Type     | What it is                             |
| -------- | -------------------------------------- |
| `yellow` | Yellow taxis                           |
| `green`  | Green taxis                            |
| `fhv`    | For-hire cars, such as car services    |
| `hvfhv`  | Large ride apps, such as Uber and Lyft |

This pipeline loads those files into Delta tables on Databricks, checks their quality, and counts trips by hour, service type and pickup zone. A Streamlit dashboard shows the result.

**Loaded so far:** January 2019 to October 2026 (`fhv` to September 2026), 2,210,824,089 valid trips.

**Stack:** Databricks (Lakeflow Jobs, Lakeflow declarative pipelines, Delta Lake, Unity Catalog, serverless Spark), Declarative Automation Bundles, GitHub Actions, Streamlit

## What the Data Shows

Share of trips by pickup borough, June 2019 and June 2024:

| Borough       | Ride apps 2019 | Ride apps 2024 | Yellow 2019 | Yellow 2024 |
| ------------- | -------------: | -------------: | ----------: | ----------: |
| Manhattan     |          57.8% |          70.6% |       40.6% |       28.3% |
| Queens        |          82.8% |          91.1% |       11.0% |        6.9% |
| Brooklyn      |          95.3% |          97.1% |        1.5% |        1.0% |
| Bronx         |          96.2% |          98.8% |        0.6% |        0.4% |
| Staten Island |          96.0% |          85.2% |        0.1% |        0.0% |

- **Yellow taxis still matter mainly in Manhattan**, and their share there fell from 41% to 28%.
- **They lost most in the early morning.** Between 06:00 and 07:00 their Manhattan share fell from 40% to 18%. Between 17:00 and 18:00 it fell from 41% to 33%.
- **Green taxis almost disappeared**, from 1.7% of all trips to 0.2%.

`fhv` is undercounted in every borough, see [Limitations](#data-quality-and-limitations).

## Architecture

```mermaid
flowchart LR
  TLC[TLC trip files] --> B
  subgraph DBX[Databricks job]
    B[trips_bronze<br/>every version] --> C
    subgraph DP[Declarative pipeline]
      C[trips_checked<br/>bad rows marked] --> D[dq_month<br/>PASS or FAIL]
      C --> H[trips_hourly<br/>months that passed]
      D --> H
      H --> G[borough_hour<br/>zone_month]
    end
    G --> P[Summary CSV files]
  end
  P --> APP[Streamlit dashboard]
```

Python downloads each file and gives it one fixed set of columns. The [declarative pipeline](src/pipeline/trips.py) describes the tables after that, and Databricks builds and refreshes them.

- **Loads only what is missing.** Each run looks for months and types that TLC has published but that have no PASS yet.
- **Safe to run again.** A newer version of a month replaces the old one as a whole, so a rerun never counts trips twice.
- **Failures are visible.** A failed step is retried twice, and a run that fails sends an email.
- **Totals are checked.** If a month fails a check, or Gold does not equal the good rows that were counted, nothing is published and the dashboard keeps its last good numbers.
- **Loads can be repeated.** Every version of a raw file is kept, and each row records its file, checksum and code version.
- **The dashboard follows the pipeline.** It reads the summary files straight from Databricks and checks for new ones every 3 minutes. Its login can only read files. When Databricks is down, it shows a message instead of charts.

## Data Model

| Table               | One row is                                             |
| ------------------- | ------------------------------------------------------ |
| `trips_bronze`      | One trip from a raw file; every version of a file is kept |
| `trips_checked`     | One trip from the newest version, with the rules it breaks |
| `dq_month`          | The quality result for one month and service type      |
| `trips_hourly`      | Trip counts for one hour, service type and pickup zone |
| `borough_hour`      | The same counts by month, borough and hour of day      |
| `zone_month`        | The same counts by month and pickup zone               |
| `dim_zone`          | One taxi zone, with its name and borough               |

The views `trips_valid` and `trips_quarantine` split `trips_checked` into good and rejected rows.

- **For totals, use the counts, not `trips_valid`.** The view also shows good rows of a month that failed.
- **Never delete rows from `trips_bronze`.** The pipeline reads it as a stream and would stop.
- **Use a left join to `dim_zone`.** Some trips have no pickup zone, and an inner join drops them.
- **Do not convert time zones.** Times are New York local time, even though they are stored as UTC.

This query answers the question directly:

```sql
SELECT *, ROUND(100 * trips / SUM(trips) OVER (PARTITION BY year_month, borough, hour_of_day), 2) AS share_pct
FROM workspace.nyc_taxi_prod.borough_hour
ORDER BY year_month, borough, hour_of_day, trips DESC
```

## Data Quality and Limitations

Every month and type gets a result in `dq_month`. A row is rejected when the pickup is outside the file's month, the dropoff is not after the pickup, or the amount (total for taxis, base fare for `hvfhv`) or distance is negative. Rejected rows stay in `trips_checked` with the reason. A month fails, and stays out of the counts, if more than 10% of its rows are rejected, rows are missing, it has no good rows, or a `yellow`, `green` or `hvfhv` trip has no pickup zone. A file without a required column is not loaded at all. The rules are in [`rules.py`](src/rules.py).

- **`fhv` is weak by borough.** About 80% of its trips have no pickup zone. They are counted under `Unknown`, so its share in every named borough is too low.
- **February 2019 is a break in the data.** Before then, Uber and Lyft trips are inside `fhv`, so the dashboard starts that month.
- **A trip is not defined the same way everywhere.** For taxis it is a metered ride. For `fhv` and `hvfhv` it is a booking.

## Deployment

| Target | Schema                | Deployed by                                       |
| ------ | --------------------- | ------------------------------------------------- |
| `dev`  | `dev_<user>_nyc_taxi` | You, with the Databricks CLI                      |
| `prod` | `nyc_taxi_prod`       | GitHub Actions, after a merge into `main` passes the tests |

[`databricks.yml`](databricks.yml) defines the job, pipeline, schema and volume. Production is deployed with a service account whose secrets are in the GitHub environment `prod`: `DATABRICKS_HOST`, `DATABRICKS_CLIENT_ID`, `DATABRICKS_CLIENT_SECRET` and `ALERT_EMAIL`.

## Setup

### Run the tests

You need Python 3.13. No Databricks account is needed.

```bash
python -m venv .venv
source .venv/bin/activate        # Windows (Git Bash): source .venv/Scripts/activate
pip install -r requirements.txt
ruff check . && python -m pytest tests
```

The Spark tests are skipped here. They need Java 17 and a separate Python 3.12 environment with [`requirements-spark.txt`](requirements-spark.txt). CI runs them on every pull request.

### Run the pipeline

You need the [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install) 1.32.0 and a workspace. Free Edition is enough.

```bash
databricks auth login --host <workspace URL> --profile <name>
databricks bundle deploy --profile <name>
databricks bundle run taxi_pipeline --profile <name> --params months=2024-05
```

| Parameters                             | What it loads                                  |
| -------------------------------------- | ---------------------------------------------- |
| `start_month=2024-01,end_month=2024-06` | Whatever is missing in that range              |
| none                                   | Whatever is missing in the last 12 months      |
| `months=2024-05`                       | That month again, if its file or the code has changed |

Add `taxi_types=green` to limit the types. In production the job also runs by itself on the 5th of each month at 06:00 UTC.

### Open the dashboard

The dashboard signs in as a service principal whose OAuth secret has only the scope `files`, with access level Read. Put its details in `.streamlit/secrets.toml`, which Git ignores, or in the app's settings on Streamlit Community Cloud:

```toml
DATABRICKS_HOST = "https://<workspace URL>"
DATABRICKS_CLIENT_ID = "<client ID>"
DATABRICKS_CLIENT_SECRET = "<secret>"
```

```bash
streamlit run app/streamlit_app.py
```

Set the secret's lifetime when you create it, and renew it before it expires. Databricks also deletes a secret that has not been used for 90 days.

## Project Structure

```
app/              Streamlit dashboard
samples/          Zone shapes for the dashboard map
src/              The job's tasks: plan, load_month, zones, pipeline, publish
tests/            Unit tests and Spark tests
databricks.yml    Job, pipeline, schema, volume and the dev and prod targets
```

## Background

The first version ran on AWS (Glue, Step Functions, Athena and Iceberg) in a temporary student lab account. When that account closed, the infrastructure and data went with it. This version rebuilds the data from TLC's public files, and adds repeatable loads and automatic deployment. The AWS code is in [nyc-taxi-pipeline](https://github.com/Chain361/nyc-taxi-pipeline).

## Data Sources

- [TLC trip records and zone lookup](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page). The field definitions are in the `data_dictionary_*.pdf` files.
- [NYC Open Data taxi zones](https://data.cityofnewyork.us/d/8meu-9t5y), used for the map
