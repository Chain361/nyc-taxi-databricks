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

**Stack:** Databricks (Lakeflow Jobs, Delta Lake, Unity Catalog, serverless Spark), Declarative Automation Bundles, GitHub Actions, Streamlit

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
    B[Bronze<br/>raw files in a volume] --> S[Silver<br/>trips_clean]
    S --> G[Gold<br/>fact_trips_hourly]
    G --> P[Summary CSV files]
  end
  P --> APP[Streamlit dashboard]
```

- **Loads only what is missing.** Each run looks for months and types that TLC has published but the pipeline has not finished loading.
- **Safe to run again.** Each month is replaced as a whole, so a rerun never counts trips twice.
- **Failures are visible.** A failed step is retried twice, and a run that fails sends an email.
- **Totals are checked.** The trips in Gold must equal the rows written to Silver, or the run fails.
- **Loads can be repeated.** Every version of a raw file is kept, and each load records its file, checksum and code version.
- **The dashboard follows the pipeline.** It reads the summary files straight from Databricks and checks for new ones every 3 minutes. Its login can only read files. When Databricks is down, it shows a message instead of charts.

## Data Model

| Table               | One row is                                             |
| ------------------- | ------------------------------------------------------ |
| `trips_clean`       | One valid trip                                         |
| `fact_trips_hourly` | Trip counts for one hour, service type and pickup zone |
| `fact_zone_month`   | The same counts by month (a view)                      |
| `dim_zone`          | One taxi zone, with its name and borough               |
| `dq_reports`        | The quality result for one month and service type      |

- **Use a left join to `dim_zone`.** Some trips have no pickup zone, and an inner join drops them.
- **Do not convert time zones.** Times are New York local time, even though they are stored as UTC.

[`q_share_by_borough_hour.sql`](sql/q_share_by_borough_hour.sql) answers the question directly from these tables.

## Data Quality and Limitations

Every month and type gets a report in `dq_reports`. Rows are dropped when the pickup is outside the file's month, the dropoff is not after the pickup, or the amount (total for taxis, base fare for `hvfhv`) or distance is negative. A type is not loaded for that month if more than 10% of its rows are dropped, rows are missing, or a required column is missing. The rules are in [`taxi_types.py`](src/taxi_types.py) and [`bronze_to_silver.py`](src/bronze_to_silver.py).

- **`fhv` is weak by borough.** About 80% of its trips have no pickup zone. They are counted under `Unknown`, so its share in every named borough is too low.
- **February 2019 is a break in the data.** Before then, Uber and Lyft trips are inside `fhv`, so the dashboard starts that month.
- **A trip is not defined the same way everywhere.** For taxis it is a metered ride. For `fhv` and `hvfhv` it is a booking.

## Deployment

| Target | Schema                | Deployed by                                       |
| ------ | --------------------- | ------------------------------------------------- |
| `dev`  | `dev_<user>_nyc_taxi` | You, with the Databricks CLI                      |
| `prod` | `nyc_taxi_prod`       | GitHub Actions, after a merge into `main` passes the tests |

[`databricks.yml`](databricks.yml) defines the job, schema and volume. Production is deployed with a service account whose secrets are in the GitHub environment `prod`: `DATABRICKS_HOST`, `DATABRICKS_CLIENT_ID`, `DATABRICKS_CLIENT_SECRET` and `ALERT_EMAIL`.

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
| `months=2024-05`                       | That month again, even if it is already loaded |

Add `taxi_types=green` to limit the types. In production the job also runs by itself on the 5th of each month at 06:00 UTC.

### Fill the new pipeline

A [declarative pipeline](src/pipeline/trips.py) is being built beside the tables above and will replace them. The dashboard does not use it yet.

```mermaid
flowchart LR
  R[Raw files<br/>already loaded] --> B[trips_bronze<br/>every version]
  B --> C[trips_checked<br/>bad rows marked]
  C --> D[dq_month<br/>PASS or FAIL]
  C --> H[trips_hourly<br/>months that passed]
  D --> H
  H --> G[borough_hour<br/>zone_month]
```

Each run of the job `nyc-taxi-new-pipeline` adds the oldest year that is still missing, downloads nothing, and fails unless the result equals the tables above:

```bash
databricks bundle run new_pipeline --profile <name>
```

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
sql/              Queries for the Databricks SQL editor
src/              The job's tasks: plan, load_month, zones, publish
tests/            Unit tests and Spark tests
databricks.yml    Job, schema, volume and the dev and prod targets
```

## Background

The first version ran on AWS (Glue, Step Functions, Athena and Iceberg) in a temporary student lab account. When that account closed, the infrastructure and data went with it. This version rebuilds the data from TLC's public files, and adds repeatable loads and automatic deployment. The AWS code is in [nyc-taxi-pipeline](https://github.com/Chain361/nyc-taxi-pipeline).

## Data Sources

- [TLC trip records and zone lookup](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page). The field definitions are in the `data_dictionary_*.pdf` files.
- [NYC Open Data taxi zones](https://data.cityofnewyork.us/d/8meu-9t5y), used for the map
